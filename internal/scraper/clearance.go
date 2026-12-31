package scraper

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/mxschmitt/playwright-go"
)

const clearanceCookie = "cf_clearance"

// newContext opens the browser context of a job, with the site's proxy and
// User-Agent, and returns the config the job must go on with. With
// UseFlareSolverr, the returned config carries the solution's User-Agent and
// cookies, which preparePage injects before navigating; when FlareSolverr
// fails, the job goes on with the site's own.
func (s *Scraper) newContext(ctx context.Context, targetURL string, config models.WebsiteConfig, timings *PhaseTimings) (playwright.BrowserContext, models.WebsiteConfig, error) {
	// Failures are logged here because the covers and images handlers report a
	// failed job as completed and log its error only at Debug.
	proxy, err := parseProxyURL(config.ProxyURL)
	if err != nil {
		obs.From(ctx).Error("job stopped", "target_url", targetURL, "error", err)
		return nil, config, err
	}

	if config.UseFlareSolverr {
		start := time.Now()
		solution, err := s.flareSolverr.Solve(ctx, targetURL, proxy)
		solveMs := time.Since(start).Milliseconds()
		if timings != nil {
			timings.SolveMs = solveMs
		}
		if ctx.Err() != nil {
			return nil, config, ctx.Err()
		}
		if err == nil {
			obs.From(ctx).Info("flaresolverr solution obtained", "target_url", targetURL, "cookies", len(solution.Cookies), "duration_ms", solveMs)
			config = withSolution(config, solution)
		} else {
			obs.From(ctx).Warn("flaresolverr failed, continuing without it", "target_url", targetURL, "duration_ms", solveMs, "error", err)
		}
	}

	opts := defaultContextOptions()
	if ua := userAgent(config.Headers); ua != "" {
		opts.UserAgent = playwright.String(ua)
	}
	if proxy != nil {
		opts.Proxy = playwrightProxy(proxy)
	}
	bCtx, err := s.pool.NewContextWithOpts(ctx, opts)
	if err != nil && ctx.Err() == nil {
		obs.From(ctx).Error("job stopped", "target_url", targetURL, "error", err)
	}
	return bCtx, config, err
}

// userAgent returns the User-Agent among the site's headers, whose names come
// in any case.
func userAgent(headers map[string]string) string {
	for k, v := range headers {
		if strings.EqualFold(k, "User-Agent") {
			return v
		}
	}
	return ""
}

// overrideUserAgent sets the User-Agent through a CDP session of its own.
// Browserless drives every page with an internal puppeteer that replaces the
// context's User-Agent with the headless browser's; the latest session wins.
func overrideUserAgent(bCtx playwright.BrowserContext, page playwright.Page, userAgent string) error {
	session, err := bCtx.NewCDPSession(page)
	if err != nil {
		return fmt.Errorf("could not open cdp session: %w", err)
	}
	if _, err := session.Send("Emulation.setUserAgentOverride", map[string]any{"userAgent": userAgent}); err != nil {
		return fmt.Errorf("could not override user agent: %w", err)
	}
	return nil
}

// withSolution returns a copy of config carrying the solution. The User-Agent
// goes into the headers because they override the context's own, and because
// the plain HTTP image download reads it from there.
func withSolution(config models.WebsiteConfig, solution flaresolverr.Solution) models.WebsiteConfig {
	headers := map[string]string{"User-Agent": solution.UserAgent}
	for k, v := range config.Headers {
		if !strings.EqualFold(k, "User-Agent") {
			headers[k] = v
		}
	}
	config.Headers = headers

	// FlareSolverr visits the site anonymously, so a configured cookie (a login
	// session) wins over its namesake. A configured clearance does not: it
	// belongs to another User-Agent.
	var cookies []models.Cookie
	configured := map[string]bool{}
	for _, c := range config.Cookies {
		if c.Name != clearanceCookie {
			cookies = append(cookies, c)
			configured[c.Name] = true
		}
	}
	for _, c := range solution.Cookies {
		if !configured[c.Name] {
			cookies = append(cookies, c)
		}
	}
	config.Cookies = cookies
	return config
}
