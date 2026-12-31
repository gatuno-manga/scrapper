package scraper

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/mxschmitt/playwright-go"
)

const clearanceCookie = flaresolverr.ClearanceCookie

// errClearanceRefused means that the page may be missing what Cloudflare
// refused to serve, even if it shows something.
var errClearanceRefused = errors.New("cloudflare refused the cached clearance while the page was in use")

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

	var job *clearanceJob
	if config.UseFlareSolverr {
		start := time.Now()
		retry := ctx.Value(clearanceRetryKey{}) != nil
		solve := s.solve
		if retry {
			solve = s.solveAnew
		}
		held, reused, err := solve(ctx, targetURL, proxy)
		if timings != nil {
			timings.SolveMs += time.Since(start).Milliseconds()
		}
		if ctx.Err() != nil {
			return nil, config, ctx.Err()
		}
		if err != nil && retry {
			return nil, config, fmt.Errorf("%w, and there is no new one: %w", errClearanceRefused, err)
		}
		if err == nil {
			job = &clearanceJob{targetURL: targetURL, proxy: proxy, site: config, held: held, reused: reused}
			config = withSolution(config, held.solution)
			job.headers = config.Headers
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
	if err == nil && job != nil {
		s.watchClearance(ctx, bCtx, job)
	}
	return bCtx, config, err
}

// solve returns the clearance for targetURL and whether an earlier job had
// already obtained it.
func (s *Scraper) solve(ctx context.Context, targetURL string, proxy *url.URL) (*clearance, bool, error) {
	start := time.Now()
	held, reused, err := s.clearances.get(ctx, newClearanceKey(targetURL, proxy), func(ctx context.Context) (flaresolverr.Solution, error) {
		return s.flareSolverr.Solve(ctx, targetURL, proxy)
	})
	switch {
	case ctx.Err() != nil:
		return nil, false, ctx.Err()
	case err != nil:
		obs.From(ctx).Warn("flaresolverr failed, continuing without it", "target_url", targetURL, "duration_ms", time.Since(start).Milliseconds(), "error", err)
	case reused:
		obs.From(ctx).Info("flaresolverr solution reused", "target_url", targetURL, "cookies", len(held.solution.Cookies))
	default:
		obs.From(ctx).Info("flaresolverr solution obtained", "target_url", targetURL, "cookies", len(held.solution.Cookies), "duration_ms", time.Since(start).Milliseconds())
	}
	return held, reused, err
}

// solveAnew is solve for a job whose clearance was refused. It takes none that
// was already in the cache: what ended the refused one may have ended that too,
// and the job would pass off what it can still see as the whole page.
func (s *Scraper) solveAnew(ctx context.Context, targetURL string, proxy *url.URL) (*clearance, bool, error) {
	held, reused, err := s.solve(ctx, targetURL, proxy)
	if err == nil && reused {
		s.clearances.drop(newClearanceKey(targetURL, proxy), held)
		held, reused, err = s.solve(ctx, targetURL, proxy)
	}
	return held, reused, err
}

func newClearanceKey(targetURL string, proxy *url.URL) clearanceKey {
	key := clearanceKey{host: strings.ToLower(extractDomain(targetURL))}
	if proxy != nil {
		key.proxy = proxy.String()
	}
	return key
}

// clearanceJob is the use a job makes of a clearance.
type clearanceJob struct {
	targetURL string
	proxy     *url.URL
	site      models.WebsiteConfig // as configured, without the solution
	headers   map[string]string    // the ones in the config the job goes on with

	mu         sync.Mutex
	held       *clearance
	reused     bool // held came from the cache, and was not renewed since
	challenged bool
}

func (s *Scraper) watchClearance(ctx context.Context, bCtx playwright.BrowserContext, job *clearanceJob) {
	s.clearances.jobs.Store(bCtx, job)
	bCtx.OnClose(func(playwright.BrowserContext) { s.clearances.jobs.Delete(bCtx) })
	bCtx.OnResponse(func(r playwright.Response) {
		s.checkClearance(ctx, bCtx, r.URL(), r.Status(), r.Headers())
	})
}

// checkClearance drops the clearance of the job when a response shows that
// Cloudflare no longer accepts it, so that the next job solves again.
func (s *Scraper) checkClearance(ctx context.Context, bCtx playwright.BrowserContext, responseURL string, status int, headers map[string]string) {
	if (status != http.StatusForbidden && status != http.StatusServiceUnavailable) || headers["cf-mitigated"] != "challenge" {
		return
	}
	value, ok := s.clearances.jobs.Load(bCtx)
	if !ok {
		return
	}
	job := value.(*clearanceJob)
	job.mu.Lock()
	defer job.mu.Unlock()
	if job.challenged || !clearanceCovers(job.held.solution, responseURL) {
		return
	}
	job.challenged = true
	s.clearances.drop(newClearanceKey(job.targetURL, job.proxy), job.held)
	obs.From(ctx).Warn("cloudflare challenged despite the clearance, dropping it", "target_url", job.targetURL, "url", responseURL, "status", status)
}

// clearanceCovers tells a challenge that refuses the clearance from one of a
// third party, which never received it. A solution without clearance means the
// site was not challenging, so any challenge outdates it.
func clearanceCovers(solution flaresolverr.Solution, responseURL string) bool {
	for _, c := range solution.Cookies {
		if c.Name == clearanceCookie {
			u, err := url.Parse(responseURL)
			domain := strings.TrimPrefix(c.Domain, ".")
			return err == nil && (u.Hostname() == domain || strings.HasSuffix(u.Hostname(), "."+domain))
		}
	}
	return true
}

// clearanceRefused reports whether the site challenged a clearance that the job
// got from the cache and could not renew. One solved for the job itself does not
// count: some sites always challenge a part of the page.
func (s *Scraper) clearanceRefused(bCtx playwright.BrowserContext) bool {
	value, ok := s.clearances.jobs.Load(bCtx)
	if !ok {
		return false
	}
	job := value.(*clearanceJob)
	job.mu.Lock()
	defer job.mu.Unlock()
	return job.challenged && job.reused
}

type clearanceRetryKey struct{}

// withClearanceRetry is for the second run of a job that ended with
// errClearanceRefused. Without a new clearance it fails, because the site is
// known to refuse the job.
func withClearanceRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, clearanceRetryKey{}, true)
}

// renewClearance puts a new clearance in the page's context when the site
// challenged the one the job got from the cache, and reports whether the caller
// should repeat what was challenged. It does so once per job, and never for a
// clearance solved for the job itself: solving again would not help.
func (s *Scraper) renewClearance(ctx context.Context, page playwright.Page) bool {
	bCtx := page.Context()
	value, ok := s.clearances.jobs.Load(bCtx)
	if !ok {
		return false
	}
	job := value.(*clearanceJob)
	job.mu.Lock()
	renew := job.challenged && job.reused
	job.mu.Unlock()
	if !renew {
		return false
	}

	held, reused, err := s.solveAnew(ctx, job.targetURL, job.proxy)
	if err != nil {
		return false
	}
	job.mu.Lock()
	job.held, job.reused, job.challenged = held, reused, false
	job.mu.Unlock()

	config := withSolution(job.site, held.solution)
	// The image downloads read the User-Agent from the job's own config.
	job.headers["User-Agent"] = held.solution.UserAgent
	applySiteIdentity(ctx, page, bCtx, config, job.targetURL)
	return true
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
