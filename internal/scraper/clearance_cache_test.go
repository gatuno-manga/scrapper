package scraper

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
)

var siteKey = clearanceKey{host: "site.test"}

// countingSolve takes a second and answers with a User-Agent that tells the
// solves apart.
func countingSolve(calls *atomic.Int32, answer flaresolverr.Solution, err error) func(context.Context) (flaresolverr.Solution, error) {
	return func(ctx context.Context) (flaresolverr.Solution, error) {
		n := calls.Add(1)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return flaresolverr.Solution{}, ctx.Err()
		}
		answer.UserAgent = fmt.Sprintf("agent-%d", n)
		return answer, err
	}
}

func TestClearanceCache_CancelledJobDoesNotFailTheOnesSharingItsSolve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache clearanceCache
		var calls atomic.Int32
		solve := countingSolve(&calls, flaresolverr.Solution{}, nil)

		first, cancel := context.WithCancel(t.Context())
		firstErr := make(chan error, 1)
		go func() {
			_, _, err := cache.get(first, siteKey, solve)
			firstErr <- err
		}()
		synctest.Wait()

		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				got, _, err := cache.get(t.Context(), siteKey, solve)
				if err != nil || got.solution.UserAgent != "agent-1" {
					t.Errorf("got %+v, %v; want the solve already running", got, err)
				}
			})
		}
		synctest.Wait()
		cancel()

		if err := <-firstErr; !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled job got err = %v, want context.Canceled", err)
		}
		wg.Wait()
		if n := calls.Load(); n != 1 {
			t.Errorf("%d solves, want 1", n)
		}
	})
}

func TestClearanceCache_ReusesUntilTheClearanceIsAboutToExpire(t *testing.T) {
	for name, tc := range map[string]struct {
		cookieLife time.Duration // zero when the cookie has no expiry
		reusedAt   time.Duration
		solvedAt   time.Duration
	}{
		"no expiry":     {0, 19 * time.Minute, 21 * time.Minute},
		"cookie's year": {365 * 24 * time.Hour, 19 * time.Minute, 21 * time.Minute},
		"short expiry":  {10 * time.Minute, 8 * time.Minute, 9*time.Minute + 30*time.Second},
		"expired":       {-time.Hour, -1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cache clearanceCache
				var calls atomic.Int32
				var answer flaresolverr.Solution
				if tc.cookieLife != 0 {
					answer.ClearanceExpiry = time.Now().Add(tc.cookieLife)
				}
				solve := countingSolve(&calls, answer, nil)
				start := time.Now()
				cache.get(t.Context(), siteKey, solve)

				if tc.reusedAt >= 0 {
					time.Sleep(tc.reusedAt - time.Since(start))
					if _, reused, _ := cache.get(t.Context(), siteKey, solve); !reused {
						t.Errorf("solved again after %s", tc.reusedAt)
					}
				}
				time.Sleep(tc.solvedAt - time.Since(start))
				if _, reused, _ := cache.get(t.Context(), siteKey, solve); reused {
					t.Errorf("still reused after %s", tc.solvedAt)
				}
			})
		})
	}
}

// Cloudflare refuses a clearance that arrives from another IP.
func TestClearanceCache_IsNotSharedAcrossSitesOrProxies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache clearanceCache
		var calls atomic.Int32
		solve := countingSolve(&calls, flaresolverr.Solution{}, nil)
		proxy := &url.URL{Scheme: "http", Host: "proxy:8888"}

		for _, tc := range []struct {
			target     string
			proxy      *url.URL
			wantReused bool
		}{
			{"https://site.test/c1", nil, false},
			{"https://SITE.test/c2", nil, true},
			{"https://site.test/c1", proxy, false},
			{"https://other.test/c1", nil, false},
		} {
			_, reused, err := cache.get(t.Context(), newClearanceKey(tc.target, tc.proxy), solve)
			if err != nil || reused != tc.wantReused {
				t.Errorf("%s through %v: reused = %v (err %v), want %v", tc.target, tc.proxy, reused, err, tc.wantReused)
			}
		}

		time.Sleep(time.Hour)
		cache.get(t.Context(), siteKey, solve)
		if n := len(cache.entries); n != 1 {
			t.Errorf("%d entries kept, want only the live one", n)
		}
	})
}

func TestClearanceCache_FailureIsNotKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache clearanceCache
		var calls atomic.Int32
		down := errors.New("flaresolverr is down")

		if _, _, err := cache.get(t.Context(), siteKey, countingSolve(&calls, flaresolverr.Solution{}, down)); !errors.Is(err, down) {
			t.Fatalf("err = %v, want %v", err, down)
		}
		if _, reused, err := cache.get(t.Context(), siteKey, countingSolve(&calls, flaresolverr.Solution{}, nil)); err != nil || reused {
			t.Errorf("reused = %v, err = %v; want a new solve", reused, err)
		}
	})
}

// A job that notices late must not throw away what another one has renewed.
func TestClearanceCache_DropKeepsANewerClearance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache clearanceCache
		var calls atomic.Int32
		solve := countingSolve(&calls, flaresolverr.Solution{}, nil)

		old, _, _ := cache.get(t.Context(), siteKey, solve)
		cache.drop(siteKey, old)
		cache.get(t.Context(), siteKey, solve)
		cache.drop(siteKey, old)

		if _, reused, _ := cache.get(t.Context(), siteKey, solve); !reused {
			t.Error("the newer clearance was dropped")
		}
	})
}

// protectedSite challenges, like Cloudflare, whatever does not come with the
// last clearance and its User-Agent. It is also the FlareSolverr that issues
// them, at /v1, each with another User-Agent.
type protectedSite struct {
	*httptest.Server
	refuseAll       bool   // challenges even the last clearance
	refusedPath     string // challenged whatever the clearance
	clearanceDomain string // empty when the solver finds no challenge

	mu     sync.Mutex
	solves int
	valid  int
	last   http.Header // of the last request it accepted
}

func newProtectedSite(t *testing.T) *protectedSite {
	p := &protectedSite{clearanceDomain: "127.0.0.1"}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if r.URL.Path == "/v1" {
			p.solves++
			p.valid = p.solves
			cookies := ""
			if p.clearanceDomain != "" {
				cookies = fmt.Sprintf(`{"name":"cf_clearance","value":"token-%d","domain":%[2]q,"path":"/"},{"name":"session","value":"anonymous","domain":%[2]q,"path":"/"}`, p.solves, p.clearanceDomain)
			}
			fmt.Fprintf(w, `{"status":"ok","solution":{"userAgent":"agent-%d","cookies":[%s]}}`, p.solves, cookies)
			return
		}
		accepted := r.UserAgent() == fmt.Sprintf("agent-%d", p.valid)
		if p.clearanceDomain != "" {
			c, err := r.Cookie("cf_clearance")
			accepted = accepted && err == nil && c.Value == fmt.Sprintf("token-%d", p.valid)
		}
		if p.refuseAll || !accepted || r.URL.Path == p.refusedPath {
			w.Header().Set("Cf-Mitigated", "challenge")
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, "<title>Just a moment...</title>")
			return
		}
		p.last = r.Header
		switch {
		case strings.HasSuffix(r.URL.Path, ".jpg"):
			w.Header().Set("Content-Type", "image/jpeg")
			fmt.Fprint(w, "image")
		case r.URL.Path == "/api":
			fmt.Fprintf(w, `["%s/page.jpg"]`, p.URL)
		default:
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, `<title>Site</title><img src="/page.jpg">`)
		}
	}))
	t.Cleanup(p.Close)
	return p
}

func (p *protectedSite) revoke() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.valid = -1
}

func (p *protectedSite) solveCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.solves
}

// holdClearance leaves the site's clearance in the cache, as an earlier job.
func holdClearance(t *testing.T, engine *Scraper, siteURL string) {
	t.Helper()
	if _, _, err := engine.solve(t.Context(), siteURL, nil); err != nil {
		t.Fatalf("solve failed: %v", err)
	}
}

var chapterScriptPath = scrapePath{"chapter script", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
	config.ChapterExtractScript = `async () => (await fetch('/api')).json()`
	_, _, results, cleanup, err := s.ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: siteURL}, config, nil)
	if err != nil {
		return err
	}
	return drain(results, cleanup)
}}

// Without the renewal, a clearance revoked early would fail every job of the
// site until it left the cache.
func TestClearance_RevokedOneIsRenewedByTheJobThatNotices(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	for _, path := range append([]scrapePath{chapterScriptPath}, scrapePaths...) {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			site := newProtectedSite(t)
			engine := newTestEngine(pool, site.URL)
			holdClearance(t, engine, site.URL)
			site.revoke()
			ctx, log := jobContext(t)

			if err := path.run(ctx, engine, site.URL, models.WebsiteConfig{UseFlareSolverr: true}); err != nil {
				t.Errorf("job failed: %v; log:\n%s", err, log)
			}

			if n := site.solveCount(); n != 2 {
				t.Errorf("%d solves, want 2; log:\n%s", n, log)
			}
			if _, reused, _ := engine.solve(ctx, site.URL, nil); !reused {
				t.Error("the renewed clearance was not kept for the next job")
			}
			if strings.Contains(log.String(), "token-") {
				t.Errorf("the clearance leaked to the log:\n%s", log)
			}
		})
	}
}

// The job would go on as an anonymous visitor.
func TestClearance_RenewalKeepsTheSiteIdentity(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	site := newProtectedSite(t)
	engine := newTestEngine(pool, site.URL)
	holdClearance(t, engine, site.URL)
	site.revoke()
	ctx, _ := jobContext(t)

	bCtx, config, err := engine.newContext(ctx, site.URL, models.WebsiteConfig{
		UseFlareSolverr:      true,
		Headers:              map[string]string{"X-Site": "configured"},
		Cookies:              []models.Cookie{{Name: "session", Value: "logged-in", Domain: "127.0.0.1"}},
		ChapterExtractScript: `async () => (await fetch('/api')).json()`,
	}, nil)
	if err != nil {
		t.Fatalf("newContext failed: %v", err)
	}
	defer pool.Release(bCtx)
	page, err := bCtx.NewPage()
	if err != nil {
		t.Fatalf("NewPage failed: %v", err)
	}
	if _, err := engine.runChapterScript(ctx, page, bCtx, config, site.URL); err != nil {
		t.Fatalf("chapter script failed: %v", err)
	}

	site.mu.Lock()
	defer site.mu.Unlock()
	if got := site.last.Get("X-Site"); got != "configured" {
		t.Errorf("X-Site = %q, want configured", got)
	}
	if got := site.last.Get("Cookie"); !strings.Contains(got, "session=logged-in") || strings.Contains(got, "anonymous") {
		t.Errorf("Cookie = %q, want the configured session", got)
	}
}

// Sites are flagged for challenging now and then; when they start to, a
// solution from before that is worthless.
func TestClearance_SolutionOfUnchallengedSiteIsRenewedWhenItChallenges(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	site := newProtectedSite(t)
	site.clearanceDomain = ""
	engine := newTestEngine(pool, site.URL)
	holdClearance(t, engine, site.URL)
	site.mu.Lock()
	site.clearanceDomain = "127.0.0.1"
	site.mu.Unlock()
	ctx, log := jobContext(t)

	if err := chapterScriptPath.run(ctx, engine, site.URL, models.WebsiteConfig{UseFlareSolverr: true}); err != nil {
		t.Errorf("job failed: %v; log:\n%s", err, log)
	}
	if n := site.solveCount(); n != 2 {
		t.Errorf("%d solves, want 2", n)
	}
}

// Solving again and again would hold the job, and open one Chrome each time.
func TestClearance_UselessOneCostsOneSolvePerJob(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	site := newProtectedSite(t)
	site.refuseAll = true
	engine := newTestEngine(pool, site.URL)
	holdClearance(t, engine, site.URL)

	for job := 1; job <= 2; job++ {
		ctx, _ := jobContext(t)
		if err := chapterScriptPath.run(ctx, engine, site.URL, models.WebsiteConfig{UseFlareSolverr: true}); err == nil {
			t.Fatal("the site never accepts the clearance, but the job succeeded")
		}
		if n := site.solveCount() - 1; n != job {
			t.Errorf("%d solves after %d jobs", n, job)
		}
	}
}

// Some sites challenge one request of the page whatever the clearance is, and
// their chapters are complete without it. Other jobs keep the cache filled, so
// the second run of the job gets its clearance from there too.
func TestClearance_PartThatIsAlwaysChallengedDoesNotFailTheJob(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	for _, path := range []scrapePath{
		{"chapter", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
			config.Selector = "img"
			_, urls, results, cleanup, err := s.ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: siteURL}, config, nil)
			if err != nil {
				return err
			}
			if err := drain(results, cleanup); err != nil || len(urls) != 2 {
				return fmt.Errorf("got %d of 2 pages, download error %v", len(urls), err)
			}
			return nil
		}},
		{"book", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
			_, err := s.ScrapeUpdateBook(ctx, models.ScrapingUpdateBookRequest{TargetURL: siteURL, Script: "async () => { await fetch('/part'); return {title: 'x', chapters: []}; }"}, config)
			return err
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			var solves atomic.Int64
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1":
					fmt.Fprintf(w, `{"status":"ok","solution":{"userAgent":"agent","cookies":[{"name":"cf_clearance","value":"token-%d","domain":"127.0.0.1","path":"/"}]}}`, solves.Add(1))
				case r.URL.Path == "/part":
					w.Header().Set("Cf-Mitigated", "challenge")
					w.WriteHeader(http.StatusForbidden)
				case strings.HasSuffix(r.URL.Path, ".jpg"):
					w.Header().Set("Content-Type", "image/jpeg")
					fmt.Fprint(w, "image")
				default:
					w.Header().Set("Content-Type", "text/html")
					fmt.Fprint(w, `<img src="/1.jpg"><img src="/2.jpg"><div style="height:3000px"></div>
						<script>addEventListener('scroll', () => fetch('/part'), {once: true})</script>`)
				}
			}))
			defer ts.Close()
			engine := newTestEngine(pool, ts.URL)
			holdClearance(t, engine, ts.URL)
			otherJobs, stop := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Go(func() {
				for otherJobs.Err() == nil {
					engine.solve(otherJobs, ts.URL, nil)
					time.Sleep(time.Millisecond)
				}
			})
			defer wg.Wait()
			defer stop()

			ctx, _ := jobContext(t)
			if err := path.run(ctx, engine, ts.URL, models.WebsiteConfig{UseFlareSolverr: true}); err != nil {
				t.Errorf("the job failed: %v", err)
			}
			if solves.Load() < 2 {
				t.Error("the cached clearance was not refused, so there was no second run")
			}
		})
	}
}

func TestClearance_ChallengedImageDropsOnlyTheClearanceItRefused(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	for name, tc := range map[string]struct {
		clearanceDomain string
		wantReused      bool
	}{
		"image under the clearance": {"127.0.0.1", false},
		"image of a third party":    {".site.test", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			site := newProtectedSite(t)
			site.clearanceDomain = tc.clearanceDomain
			site.refusedPath = "/page.jpg"
			engine := newTestEngine(pool, site.URL)
			ctx, _ := jobContext(t)

			bCtx, config, err := engine.newContext(ctx, site.URL, models.WebsiteConfig{UseFlareSolverr: true}, nil)
			if err != nil {
				t.Fatalf("newContext failed: %v", err)
			}
			defer pool.Release(bCtx)
			page, err := bCtx.NewPage()
			if err != nil {
				t.Fatalf("NewPage failed: %v", err)
			}
			if err := drain(engine.ScrapeBatchImages(ctx, page, config, []string{site.URL + "/page.jpg"}, nil), func() {}); err == nil {
				t.Fatal("the challenged image was downloaded")
			}

			if _, reused, _ := engine.solve(ctx, site.URL, nil); reused != tc.wantReused {
				t.Errorf("clearance reused = %v, want %v", reused, tc.wantReused)
			}
		})
	}
}

// The pool lives as long as the process, and so does this map.
func TestClearance_ClosedContextIsForgotten(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, newProtectedSite(t).URL)
	ctx, _ := jobContext(t)
	bCtx, _, err := engine.newContext(ctx, "https://site.test", models.WebsiteConfig{UseFlareSolverr: true}, nil)
	if err != nil {
		t.Fatalf("newContext failed: %v", err)
	}
	if _, ok := engine.clearances.jobs.Load(bCtx); !ok {
		t.Fatal("the job is not watched")
	}

	pool.Release(bCtx)

	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, ok := engine.clearances.jobs.Load(bCtx); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the closed context is still held")
		}
	}
}

// The document loads, but Cloudflare refuses the request for the other pages.
// What is on the page looks like a complete chapter, and would replace the good
// pages that the API has.
func TestClearance_RefusedAfterTheNavigationIsNotACompleteChapter(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	const script = `async () => { const r = await fetch('/more'); return ['1.jpg', '2.jpg', ...(r.ok ? await r.json() : [])].map(p => new URL(p, location.href).href); }`

	for _, tc := range []struct {
		name        string
		config      models.WebsiteConfig
		solverFails bool
	}{
		{"selector", models.WebsiteConfig{Selector: "img"}, false},
		{"selector, solver down", models.WebsiteConfig{Selector: "img"}, true},
		{"chapter script", models.WebsiteConfig{ChapterExtractScript: script}, false},
		{"chapter script, solver down", models.WebsiteConfig{ChapterExtractScript: script}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var solves atomic.Int64
			var revoked atomic.Bool
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cookie, _ := r.Cookie("cf_clearance")
				switch {
				case r.URL.Path == "/v1":
					n := solves.Add(1)
					if n > 1 && tc.solverFails {
						fmt.Fprint(w, `{"status":"error"}`)
						return
					}
					fmt.Fprintf(w, `{"status":"ok","solution":{"userAgent":"agent","cookies":[{"name":"cf_clearance","value":"token-%d","domain":"127.0.0.1","path":"/"}]}}`, n)
				case strings.HasSuffix(r.URL.Path, ".jpg"):
					w.Header().Set("Content-Type", "image/jpeg")
					fmt.Fprint(w, "image")
				case r.URL.Path == "/more":
					if cookie == nil || revoked.Load() && cookie.Value == "token-1" {
						w.Header().Set("Cf-Mitigated", "challenge")
						w.WriteHeader(http.StatusForbidden)
						return
					}
					fmt.Fprint(w, `["/3.jpg","/4.jpg"]`)
				default:
					w.Header().Set("Content-Type", "text/html")
					fmt.Fprint(w, `<img src="/1.jpg"><img src="/2.jpg"><script>
						fetch('/more').then(r => r.ok ? r.json() : []).then(urls => {
							for (const url of urls) document.body.append(Object.assign(new Image(), { src: url }));
						});
					</script>`)
				}
			}))
			defer ts.Close()
			engine := newTestEngine(pool, ts.URL)
			holdClearance(t, engine, ts.URL)
			revoked.Store(true)

			config := tc.config
			config.UseFlareSolverr = true
			ctx, _ := jobContext(t)
			_, urls, results, cleanup, err := engine.ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: ts.URL}, config, nil)
			if tc.solverFails {
				if err == nil {
					drain(results, cleanup)
					t.Fatalf("got %d of 4 pages as a chapter", len(urls))
				}
				return
			}
			if err != nil {
				t.Fatalf("ScrapeChapter: %v", err)
			}
			if err := drain(results, cleanup); err != nil || len(urls) != 4 {
				t.Errorf("got %d of 4 pages, download error %v", len(urls), err)
			}
			if n := solves.Load(); n != 2 {
				t.Errorf("solves = %d, want 2", n)
			}
		})
	}
}

// protectedAPI is a site whose API refuses the clearances before the oldest
// valid one. The document has a limit of its own, and loads by default.
type protectedAPI struct {
	*httptest.Server
	solves, oldestValid, oldestForDocument atomic.Int64
	onRequest                              func(path string)
}

func newProtectedAPI(t *testing.T) *protectedAPI {
	site := &protectedAPI{}
	site.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var clearance int64
		if cookie, err := r.Cookie("cf_clearance"); err == nil {
			fmt.Sscanf(cookie.Value, "token-%d", &clearance)
		}
		if site.onRequest != nil {
			site.onRequest(r.URL.Path)
		}
		refused := r.URL.Path == "/more" && clearance < site.oldestValid.Load() ||
			r.URL.Path == "/" && clearance < site.oldestForDocument.Load()
		switch {
		case refused:
			w.Header().Set("Cf-Mitigated", "challenge")
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, "<title>Just a moment...</title>")
		case r.URL.Path == "/v1":
			fmt.Fprintf(w, `{"status":"ok","solution":{"userAgent":"agent","cookies":[{"name":"cf_clearance","value":"token-%d","domain":"127.0.0.1","path":"/"}]}}`, site.solves.Add(1))
		case strings.HasSuffix(r.URL.Path, ".jpg"):
			w.Header().Set("Content-Type", "image/jpeg")
			fmt.Fprint(w, "image")
		case r.URL.Path == "/more":
			fmt.Fprint(w, `["/3.jpg","/4.jpg"]`)
		default:
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, `<img src="/1.jpg"><img src="/2.jpg"><div style="height:3000px"></div><script>
				addEventListener('scroll', async () => {
					const r = await fetch('/more');
					for (const src of r.ok ? await r.json() : []) document.body.append(Object.assign(new Image(), { src }));
				}, {once: true});
			</script>`)
		}
	}))
	t.Cleanup(site.Close)
	return site
}

// While the job runs, another one caches a clearance that the site then refuses
// as well. Taking it as good would publish half of the chapter.
func TestClearance_RefusedJobDoesNotTrustAnOlderClearance(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	const script = `async () => { const r = await fetch('/more'); return ['/1.jpg', '/2.jpg', ...(r.ok ? await r.json() : [])].map(p => new URL(p, location.href).href); }`

	for _, tc := range []struct {
		name        string
		config      models.WebsiteConfig
		refusedPath string // where the job meets the first refusal
	}{
		{"second run", models.WebsiteConfig{Selector: "img"}, "/more"},
		{"renewal after the navigation", models.WebsiteConfig{Selector: "img"}, "/"},
		{"renewal after the chapter script", models.WebsiteConfig{ChapterExtractScript: script}, "/more"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			site := newProtectedAPI(t)
			engine := newTestEngine(pool, site.URL)
			holdClearance(t, engine, site.URL)
			site.oldestValid.Store(3)
			if tc.refusedPath == "/" {
				site.oldestForDocument.Store(2)
			}
			var once sync.Once
			site.onRequest = func(path string) {
				if path != tc.refusedPath {
					return
				}
				once.Do(func() {
					held, _, _ := engine.solve(context.Background(), site.URL, nil)
					engine.clearances.drop(newClearanceKey(site.URL, nil), held)
					engine.solve(context.Background(), site.URL, nil)
				})
			}

			ctx, _ := jobContext(t)
			tc.config.UseFlareSolverr = true
			_, urls, results, cleanup, err := engine.ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: site.URL}, tc.config, nil)
			if err != nil {
				t.Fatalf("ScrapeChapter: %v", err)
			}
			if err := drain(results, cleanup); err != nil || len(urls) != 4 {
				t.Errorf("got %d of 4 pages, download error %v", len(urls), err)
			}
			if n := site.solves.Load(); n != 3 {
				t.Errorf("solves = %d, want 3: the first one, the other job's, and one for this job", n)
			}
		})
	}
}

func TestClearance_BookScriptThatThrowsOnTheChallengeRunsAgain(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	site := newProtectedAPI(t)
	engine := newTestEngine(pool, site.URL)
	holdClearance(t, engine, site.URL)
	site.oldestValid.Store(2)

	ctx, _ := jobContext(t)
	_, err := engine.ScrapeNewBook(ctx, models.ScrapingNewBookRequest{
		TargetURL: site.URL,
		Script:    `async () => { await (await fetch('/more')).json(); return {title: 'x', chapters: []}; }`,
	}, models.WebsiteConfig{UseFlareSolverr: true})
	if err != nil {
		t.Errorf("ScrapeNewBook: %v", err)
	}
}
