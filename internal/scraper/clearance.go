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

// newContext opens the browser context of a job and returns the config the job
// must go on with. With UseFlareSolverr, the context gets the User-Agent of the
// solution and the site's proxy, and the returned config carries the solution's
// User-Agent and cookies, which preparePage injects before navigating. Without
// the flag, or when FlareSolverr fails, the context is built from siteOpts (nil
// means the pool's default context). The returned config has UseFlareSolverr set
// only when FlareSolverr answered.
func (s *Scraper) newContext(ctx context.Context, targetURL string, config models.WebsiteConfig, siteOpts *playwright.BrowserNewContextOptions, timings *PhaseTimings) (playwright.BrowserContext, models.WebsiteConfig, error) {
	if config.UseFlareSolverr {
		start := time.Now()
		solution, err := s.flareSolverr.Solve(ctx, targetURL, config.ProxyURL)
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
			siteOpts = &playwright.BrowserNewContextOptions{
				UserAgent: playwright.String(solution.UserAgent),
				Viewport:  &playwright.Size{Width: 1920, Height: 1080},
			}
			if config.ProxyURL != "" {
				siteOpts.Proxy = &playwright.Proxy{Server: config.ProxyURL}
			}
		} else {
			obs.From(ctx).Warn("flaresolverr failed, continuing without it", "target_url", targetURL, "duration_ms", solveMs, "error", err)
			config.UseFlareSolverr = false
		}
	}

	var bCtx playwright.BrowserContext
	var err error
	if siteOpts != nil {
		bCtx, err = s.pool.NewContextWithOpts(ctx, *siteOpts)
	} else {
		bCtx, err = s.pool.Acquire(ctx)
	}
	return bCtx, config, err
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
