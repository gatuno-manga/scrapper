package scraper

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/ratelimit"
)

const (
	solverUA      = "solver-agent"
	defaultUAPart = "Chrome/120.0.0.0"
)

// fakeSolver answers like FlareSolverr with a clearance for domain, or with
// HTTP 500 when domain is empty, and records the requests it receives.
type fakeSolver struct {
	*httptest.Server
	mu       sync.Mutex
	requests []map[string]any
}

func newFakeSolver(t *testing.T, domain string) *fakeSolver {
	f := &fakeSolver{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.requests = append(f.requests, body)
		f.mu.Unlock()
		if domain == "" {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"status":"error","message":"Error solving the challenge."}`)
			return
		}
		fmt.Fprintf(w, `{"status":"ok","solution":{"userAgent":%q,"cookies":[{"name":"cf_clearance","value":"token","domain":%q,"path":"/","httpOnly":true,"sameSite":"Lax"}]}}`, solverUA, domain)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeSolver) received() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

type visit struct{ path, userAgent, clearance string }

// fakeSite serves a page with one image and records every request. As an HTTP
// server it also answers absolute-URI requests, so it doubles as a proxy.
type fakeSite struct {
	*httptest.Server
	proxyAuth  string // Proxy-Authorization it demands, when set
	forbidOnce string // path that answers 403 to its first request
	mu         sync.Mutex
	visits     []visit
}

func newFakeSite(t *testing.T) *fakeSite {
	f := &fakeSite{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asProxy := r.Method == http.MethodConnect || r.URL.IsAbs()
		if asProxy && f.proxyAuth != "" && r.Header.Get("Proxy-Authorization") != f.proxyAuth {
			w.Header().Set("Proxy-Authenticate", `Basic realm="proxy"`)
			w.WriteHeader(http.StatusProxyAuthRequired)
			return
		}
		if r.Method == http.MethodConnect {
			f.tunnelToItself(w)
			return
		}
		v := visit{path: r.URL.Path, userAgent: r.UserAgent()}
		if c, err := r.Cookie("cf_clearance"); err == nil {
			v.clearance = c.Value
		}
		f.mu.Lock()
		f.visits = append(f.visits, v)
		forbidden := r.URL.Path == f.forbidOnce
		if forbidden {
			f.forbidOnce = ""
		}
		f.mu.Unlock()
		if forbidden {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if strings.HasSuffix(r.URL.Path, ".jpg") {
			w.Header().Set("Content-Type", "image/jpeg")
			fmt.Fprint(w, "image")
			return
		}
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, `<html><head><title>Site</title></head><body><img src="/page.jpg"></body></html>`)
	}))
	t.Cleanup(f.Close)
	return f
}

// tunnelToItself answers the CONNECT that Playwright's API requests send to a
// proxy even for plain HTTP targets.
func (f *fakeSite) tunnelToItself(w http.ResponseWriter) {
	upstream, err := net.Dial("tcp", f.Listener.Addr().String())
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	client, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return
	}
	defer client.Close()
	fmt.Fprint(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
	go io.Copy(upstream, client)
	io.Copy(client, upstream)
}

func (f *fakeSite) firstVisit(t *testing.T) visit {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.visits) == 0 {
		t.Fatal("the site was never visited")
	}
	return f.visits[0]
}

type scrapePath struct {
	name string
	run  func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error
}

func drain(results <-chan ImageResult, cleanup func()) error {
	defer cleanup()
	for r := range results {
		if r.Error != nil {
			return r.Error
		}
	}
	return nil
}

var scrapePaths = []scrapePath{
	{"chapter", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
		config.Selector = "img"
		_, _, results, cleanup, err := s.ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: siteURL}, config, nil)
		if err != nil {
			return err
		}
		return drain(results, cleanup)
	}},
	{"book", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
		_, err := s.ScrapeUpdateBook(ctx, models.ScrapingUpdateBookRequest{TargetURL: siteURL, Script: "({title: document.title, chapters: []})"}, config)
		return err
	}},
	{"covers", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
		return drain(s.ScrapeCovers(ctx, models.ScrapingCoversRequest{TargetURL: siteURL}, config))
	}},
	{"images", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
		return drain(s.ScrapeImages(ctx, models.ScrapingImagesRequest{ImageURLs: []string{siteURL + "/page.jpg"}}, config))
	}},
	{"test script", func(ctx context.Context, s *Scraper, siteURL string, config models.WebsiteConfig) error {
		_, err := s.ExecuteTestScript(ctx, models.ScrapingTestRequest{TargetURL: siteURL, Script: "document.title", UseFlareSolverr: config.UseFlareSolverr})
		return err
	}},
}

func newBrowserPoolOrSkip(t *testing.T) *BrowserPool {
	t.Helper()
	pool, err := NewBrowserPool("", len(scrapePaths))
	if err != nil {
		t.Skipf("browser pool not available: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	return pool
}

func newTestEngine(pool *BrowserPool, solverURL string) *Scraper {
	return NewScraper(pool, 1024*1024, ratelimit.NewMemoryRateLimiter(), ratelimit.NewMemorySemaphore(2), flaresolverr.NewClient(solverURL))
}

// syncBuffer lets the test read the job's log while browser events write to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func jobContext(t *testing.T) (context.Context, *syncBuffer) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	log := &syncBuffer{}
	return obs.With(ctx, slog.New(slog.NewTextHandler(log, nil))), log
}

// The first request is what matters: Cloudflare judges the navigation itself,
// so a clearance that arrives later does not avoid the challenge.
func TestFlareSolverr_FirstNavigationOfEveryPath(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)

	for _, tc := range []struct {
		name          string
		enabled       bool
		solverDomain  string
		wantUA        string
		wantClearance string
		wantCalls     int
		wantWarn      bool
	}{
		{name: "solved", enabled: true, solverDomain: "127.0.0.1", wantUA: solverUA, wantClearance: "token", wantCalls: 1},
		{name: "solver fails", enabled: true, wantUA: defaultUAPart, wantCalls: 1, wantWarn: true},
		{name: "disabled", solverDomain: "127.0.0.1", wantUA: defaultUAPart},
	} {
		for _, path := range scrapePaths {
			t.Run(tc.name+"/"+path.name, func(t *testing.T) {
				t.Parallel()
				site := newFakeSite(t)
				solver := newFakeSolver(t, tc.solverDomain)
				ctx, log := jobContext(t)

				err := path.run(ctx, newTestEngine(pool, solver.URL), site.URL, models.WebsiteConfig{UseFlareSolverr: tc.enabled})
				if err != nil {
					t.Fatalf("job failed: %v", err)
				}

				got := site.firstVisit(t)
				if !strings.Contains(got.userAgent, tc.wantUA) {
					t.Errorf("User-Agent = %q, want %q", got.userAgent, tc.wantUA)
				}
				if got.clearance != tc.wantClearance {
					t.Errorf("clearance = %q, want %q", got.clearance, tc.wantClearance)
				}
				if calls := len(solver.received()); calls != tc.wantCalls {
					t.Errorf("FlareSolverr received %d requests, want %d", calls, tc.wantCalls)
				}
				warned := strings.Contains(log.String(), `level=WARN msg="flaresolverr failed`)
				if warned != tc.wantWarn {
					t.Errorf("fallback warning logged = %v, want %v; log:\n%s", warned, tc.wantWarn, log)
				}
			})
		}
	}
}

// Without the proxy the job goes out through the server's own IP: a site that
// needs the proxy refuses it, and a clearance obtained through it is worthless.
func TestSiteProxy_EveryPathGoesThroughIt(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)

	for name, tc := range map[string]struct {
		flagged     bool
		credentials bool
		solved      bool
	}{
		"solved":                {flagged: true, solved: true},
		"flagged, credentials":  {flagged: true, credentials: true},
		"disabled, credentials": {credentials: true},
	} {
		for _, path := range scrapePaths {
			if path.name == "test script" {
				continue // ScrapingTestRequest has no proxy
			}
			t.Run(name+"/"+path.name, func(t *testing.T) {
				t.Parallel()
				proxy := newFakeSite(t)
				config := models.WebsiteConfig{UseFlareSolverr: tc.flagged, ProxyURL: proxy.URL}
				if tc.credentials {
					proxy.proxyAuth = "Basic " + base64.StdEncoding.EncodeToString([]byte("user:p@ss"))
					config.ProxyURL = strings.Replace(proxy.URL, "://", "://user:p%40ss@", 1)
				}
				solver := newFakeSolver(t, "site.test")
				ctx, _ := jobContext(t)

				err := path.run(ctx, newTestEngine(pool, solver.URL), "http://site.test", config)
				if err != nil {
					t.Fatalf("job failed: %v", err)
				}

				got := proxy.firstVisit(t)
				if !tc.solved {
					if !strings.Contains(got.userAgent, defaultUAPart) {
						t.Errorf("User-Agent = %q, want %q", got.userAgent, defaultUAPart)
					}
					if n := len(solver.received()); n != 0 {
						t.Errorf("FlareSolverr got %d requests, want none", n)
					}
					return
				}
				if got.clearance != "token" {
					t.Errorf("clearance through the proxy = %q, want token", got.clearance)
				}
				wantProxy := map[string]any{"url": proxy.URL}
				if got := solver.received()[0]["proxy"]; !reflect.DeepEqual(got, wantProxy) {
					t.Errorf("FlareSolverr got proxy %v, want %v", got, wantProxy)
				}
			})
		}
	}
}

func TestSiteProxy_PlainImageDownloadGoesThroughIt(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	proxy := newFakeSite(t)
	proxy.proxyAuth = "Basic " + base64.StdEncoding.EncodeToString([]byte("user:p@ss"))
	proxy.forbidOnce = "/cover.jpg" // makes the browser's download fail
	ctx, log := jobContext(t)
	config := models.WebsiteConfig{ProxyURL: strings.Replace(proxy.URL, "://", "://user:p%40ss@", 1)}
	req := models.ScrapingCoversRequest{TargetURL: "http://site.test", Covers: []models.CoverInfo{{URL: "http://site.test/cover.jpg"}}}

	if err := drain(newTestEngine(pool, "").ScrapeCovers(ctx, req, config)); err != nil {
		t.Fatalf("download failed: %v", err)
	}

	if !strings.Contains(log.String(), "browser api request non-200") {
		t.Fatalf("the plain download was never tried; log:\n%s", log)
	}
}

func TestSiteProxy_InvalidURLStopsTheJob(t *testing.T) {
	config := models.WebsiteConfig{ProxyURL: "http://user:secret@proxy:port"}
	ctx, log := jobContext(t)

	_, _, err := newTestEngine(nil, "").newContext(ctx, "https://example.com", config, nil)
	if err == nil || !strings.Contains(err.Error(), "invalid proxyUrl") {
		t.Fatalf("err = %v, want an invalid proxyUrl", err)
	}
	if !strings.Contains(log.String(), "level=ERROR") {
		t.Error("the operator gets no error about the invalid proxyUrl")
	}
	if strings.Contains(err.Error()+log.String(), "secret") {
		t.Errorf("the proxy password leaked: %v; log:\n%s", err, log)
	}
}

// The URL is valid, but Chromium cannot authenticate to a SOCKS proxy.
func TestSiteProxy_UnsupportedProxyIsReported(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	config := models.WebsiteConfig{ProxyURL: "socks5://user:secret@127.0.0.1:1080"}
	ctx, log := jobContext(t)

	_, _, err := newTestEngine(pool, "").newContext(ctx, "https://example.com", config, nil)
	if err == nil {
		t.Fatal("the proxy was accepted")
	}
	if !strings.Contains(log.String(), "level=ERROR") {
		t.Error("the operator gets no error about the unsupported proxy")
	}
	if strings.Contains(err.Error()+log.String(), "secret") {
		t.Errorf("the proxy password leaked: %v; log:\n%s", err, log)
	}
}

func TestParseProxyURL_KeepsOnlyAProxyAddress(t *testing.T) {
	for raw, want := range map[string]string{
		"proxy.example.com:3128":               "http://proxy.example.com:3128",
		"http://proxy.example.com:3128/":       "http://proxy.example.com:3128",
		"http://user:pass@proxy.example.com/x": "http://user:pass@proxy.example.com",
	} {
		got, err := parseProxyURL(raw)
		if err != nil || got.String() != want {
			t.Errorf("parseProxyURL(%q) = %v, %v; want %s", raw, got, err, want)
		}
	}
}

func TestExecuteTestScript_HonoursCloudflareBypass(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	site := newFakeSite(t)
	ctx, log := jobContext(t)

	req := models.ScrapingTestRequest{TargetURL: site.URL, Script: "document.title", CloudflareBypass: true}
	if _, err := newTestEngine(pool, "").ExecuteTestScript(ctx, req); err != nil {
		t.Fatalf("job failed: %v", err)
	}

	if !strings.Contains(log.String(), "cloudflare bypass enabled") {
		t.Errorf("the bypass wait did not run; log:\n%s", log)
	}
}

// Losing the site's options here would send the job out through the server's
// own IP without any warning.
func TestFlareSolverr_UnsolvedChapterKeepsTheSiteOptions(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	chapter := scrapePaths[0]

	for name, enabled := range map[string]bool{"solver fails": true, "disabled": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			proxy := newFakeSite(t)
			ctx, _ := jobContext(t)
			config := models.WebsiteConfig{
				UseFlareSolverr: enabled,
				ProxyURL:        proxy.URL,
				Headers:         map[string]string{"User-Agent": "site-agent"},
			}

			err := chapter.run(ctx, newTestEngine(pool, newFakeSolver(t, "").URL), "http://site.test", config)
			if err != nil {
				t.Fatalf("job failed: %v", err)
			}

			if got := proxy.firstVisit(t).userAgent; got != "site-agent" {
				t.Errorf("User-Agent through the proxy = %q, want site-agent", got)
			}
		})
	}
}

// Browserless drives every page with its own puppeteer, which overrides the
// User-Agent of the Playwright context with the one of the headless browser.
func TestUserAgent_WinsOverAnotherCDPClient(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)

	for name, tc := range map[string]struct {
		config models.WebsiteConfig
		want   string
	}{
		"solved":     {models.WebsiteConfig{UseFlareSolverr: true}, solverUA},
		"configured": {models.WebsiteConfig{Headers: map[string]string{"user-agent": "site-agent"}}, "site-agent"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			site := newFakeSite(t)
			ctx, _ := jobContext(t)
			engine := newTestEngine(pool, newFakeSolver(t, "127.0.0.1").URL)

			bCtx, config, err := engine.newContext(ctx, site.URL, tc.config, nil)
			if err != nil {
				t.Fatalf("newContext failed: %v", err)
			}
			defer pool.Release(bCtx)
			page, err := bCtx.NewPage()
			if err != nil {
				t.Fatalf("NewPage failed: %v", err)
			}
			other, err := bCtx.NewCDPSession(page)
			if err != nil {
				t.Fatalf("NewCDPSession failed: %v", err)
			}
			if _, err := other.Send("Network.setUserAgentOverride", map[string]any{"userAgent": "HeadlessChrome"}); err != nil {
				t.Fatalf("override failed: %v", err)
			}

			if err := engine.preparePage(ctx, page, bCtx, config, site.URL, nil, nil); err != nil {
				t.Fatalf("preparePage failed: %v", err)
			}

			if got := site.firstVisit(t).userAgent; got != tc.want {
				t.Errorf("User-Agent sent = %q, want %q", got, tc.want)
			}
			if got, _ := page.Evaluate("navigator.userAgent"); got != tc.want {
				t.Errorf("navigator.userAgent = %v, want %q", got, tc.want)
			}
		})
	}
}

// Playwright rejects a whole list of cookies when one is invalid, and the
// site's cookies reach the scraper unvalidated.
func TestFlareSolverr_InvalidSiteCookieKeepsTheClearance(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)

	for name, invalid := range map[string]models.Cookie{
		"no domain":        {Name: "adult", Value: "1"},
		"unknown SameSite": {Name: "adult", Value: "1", Domain: "127.0.0.1", SameSite: "lax"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			site := newFakeSite(t)
			ctx, log := jobContext(t)
			config := models.WebsiteConfig{UseFlareSolverr: true, Cookies: []models.Cookie{invalid}}

			err := drain(newTestEngine(pool, newFakeSolver(t, "127.0.0.1").URL).ScrapeCovers(ctx, models.ScrapingCoversRequest{TargetURL: site.URL}, config))
			if err != nil {
				t.Fatalf("job failed: %v", err)
			}

			if got := site.firstVisit(t).clearance; got != "token" {
				t.Errorf("clearance = %q, want token", got)
			}
			if !strings.Contains(log.String(), "cookie=adult") {
				t.Errorf("the rejected cookie was not named in the log:\n%s", log)
			}
		})
	}
}

// The wait for FlareSolverr can reach 90s; without its own phase, a slow
// chapter would show a duration that no phase explains.
func TestFlareSolverr_SolveTimeIsRecorded(t *testing.T) {
	const delay = 50 * time.Millisecond
	solver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer solver.Close()
	pool := newBrowserPoolOrSkip(t)
	ctx, _ := jobContext(t)

	timings := &PhaseTimings{}
	bCtx, _, err := newTestEngine(pool, solver.URL).newContext(ctx, "https://example.com", models.WebsiteConfig{UseFlareSolverr: true}, timings)
	if err != nil {
		t.Fatalf("newContext failed: %v", err)
	}
	pool.Release(bCtx)

	if timings.SolveMs < delay.Milliseconds() {
		t.Errorf("SolveMs = %d, want at least %d", timings.SolveMs, delay.Milliseconds())
	}
}

// Both image downloads (browser API request, then plain HTTP) build their own
// headers, and the site's configured User-Agent must not reach either of them.
func TestFlareSolverr_ImageDownloadsKeepTheSolvedUserAgent(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	solver := newFakeSolver(t, "127.0.0.1")

	var mu sync.Mutex
	var visits []visit
	site := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cover.jpg" {
			w.Header().Set("Content-Type", "text/html")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		v := visit{path: r.URL.Path, userAgent: r.UserAgent()}
		if c, err := r.Cookie("cf_clearance"); err == nil {
			v.clearance = c.Value
		}
		visits = append(visits, v)
		if len(visits) == 1 {
			w.WriteHeader(http.StatusForbidden) // forces the plain HTTP fallback
			return
		}
		fmt.Fprint(w, "cover")
	}))
	defer site.Close()

	ctx, _ := jobContext(t)
	config := models.WebsiteConfig{UseFlareSolverr: true, Headers: map[string]string{"user-agent": "site-agent"}}
	req := models.ScrapingCoversRequest{TargetURL: site.URL, Covers: []models.CoverInfo{{URL: site.URL + "/cover.jpg"}}}
	if err := drain(newTestEngine(pool, solver.URL).ScrapeCovers(ctx, req, config)); err != nil {
		t.Fatalf("cover download failed: %v", err)
	}

	want := visit{path: "/cover.jpg", userAgent: solverUA, clearance: "token"}
	if !reflect.DeepEqual(visits, []visit{want, want}) {
		t.Errorf("downloads = %+v, want two of %+v", visits, want)
	}
}

func TestWithSolution_MergesIntoSiteConfig(t *testing.T) {
	siteHeaders := map[string]string{"user-agent": "site-agent", "Referer": "https://example.com"}
	config := models.WebsiteConfig{
		Headers: siteHeaders,
		Cookies: []models.Cookie{{Name: "session", Value: "logged-in"}, {Name: "cf_clearance", Value: "stale"}},
	}

	got := withSolution(config, flaresolverr.Solution{
		UserAgent: solverUA,
		Cookies:   []models.Cookie{{Name: "session", Value: "anonymous"}, {Name: "cf_clearance", Value: "fresh"}},
	})

	wantHeaders := map[string]string{"User-Agent": solverUA, "Referer": "https://example.com"}
	if !reflect.DeepEqual(got.Headers, wantHeaders) {
		t.Errorf("headers = %v, want %v", got.Headers, wantHeaders)
	}
	wantCookies := []models.Cookie{{Name: "session", Value: "logged-in"}, {Name: "cf_clearance", Value: "fresh"}}
	if !reflect.DeepEqual(got.Cookies, wantCookies) {
		t.Errorf("cookies = %v, want %v", got.Cookies, wantCookies)
	}
	if siteHeaders["user-agent"] != "site-agent" {
		t.Error("the caller's headers were modified")
	}
}

// A shutdown is not a FlareSolverr failure: the job must stop instead of going
// on to open a browser.
func TestFlareSolverr_CancelledJobDoesNotFallBack(t *testing.T) {
	solver := newFakeSolver(t, "127.0.0.1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := newTestEngine(nil, solver.URL).newContext(ctx, "https://example.com", models.WebsiteConfig{UseFlareSolverr: true}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}
