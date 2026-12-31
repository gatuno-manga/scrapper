package scraper

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/mxschmitt/playwright-go"
)

const testPageURL = "https://site.example/chapter/1"

// fakeBrowser stands in for the page, its context and the APIRequest of the
// context, so that these tests need no Chromium.
type fakeBrowser struct {
	playwright.Page
	cookies []playwright.Cookie
	status  int // of the images; 200 when zero

	mu       sync.Mutex
	requests []string
	disposed int
}

type fakeContext struct {
	playwright.BrowserContext
	browser *fakeBrowser
}

type fakeRequest struct {
	playwright.APIRequestContext
	browser *fakeBrowser
}

type fakeResponse struct {
	playwright.APIResponse
	browser *fakeBrowser
}

func (b *fakeBrowser) URL() string                        { return testPageURL }
func (b *fakeBrowser) Context() playwright.BrowserContext { return fakeContext{browser: b} }

func (c fakeContext) Cookies(...string) ([]playwright.Cookie, error) { return c.browser.cookies, nil }
func (c fakeContext) Request() playwright.APIRequestContext {
	return fakeRequest{browser: c.browser}
}

func (r fakeRequest) Get(imageURL string, _ ...playwright.APIRequestContextGetOptions) (playwright.APIResponse, error) {
	r.browser.mu.Lock()
	defer r.browser.mu.Unlock()
	r.browser.requests = append(r.browser.requests, imageURL)
	return fakeResponse{browser: r.browser}, nil
}

func (r fakeResponse) Status() int                { return cmp.Or(r.browser.status, http.StatusOK) }
func (r fakeResponse) Body() ([]byte, error)      { return []byte("from browser"), nil }
func (r fakeResponse) URL() string                { return testPageURL }
func (r fakeResponse) Headers() map[string]string { return nil }
func (r fakeResponse) Dispose() error {
	r.browser.mu.Lock()
	defer r.browser.mu.Unlock()
	r.browser.disposed++
	return nil
}

func directConfig() models.WebsiteConfig {
	return models.WebsiteConfig{
		UseDirectImageDownload: true,
		RateLimitPerSecond:     1000,
		RateLimitBurst:         1000,
		DownloadJitterMs:       new(int),
	}
}

func newDownloadEngine() *Scraper {
	return NewScraper(nil, 0, ratelimit.NewMemoryRateLimiter(), nil, nil)
}

func downloadAll(t *testing.T, engine *Scraper, browser *fakeBrowser, config models.WebsiteConfig, urls []string) []string {
	t.Helper()
	images := make([]string, len(urls))
	for r := range engine.ScrapeBatchImages(context.Background(), browser, config, urls, nil) {
		if r.Error != nil {
			t.Errorf("image %d: %v", r.Index, r.Error)
		}
		images[r.Index] = string(r.Data)
	}
	return images
}

func testImageURLs(base string, count int) []string {
	urls := make([]string, count)
	for i := range urls {
		urls[i] = fmt.Sprintf("%s/%d.png", base, i)
	}
	return urls
}

func TestScrapeBatchImages_DirectDownloadLooksLikeTheBrowser(t *testing.T) {
	var got *http.Request
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		fmt.Fprint(w, "from site")
	}))
	defer ts.Close()

	browser := &fakeBrowser{cookies: []playwright.Cookie{
		{Name: "cdn", Value: "1", Domain: "127.0.0.1", Path: "/"},
		{Name: "login", Value: "secret", Domain: ".site.example", Path: "/"},
	}}
	config := directConfig()
	config.Headers = map[string]string{"user-agent": "Site UA", "Accept-Encoding": "br"}

	if images := downloadAll(t, newDownloadEngine(), browser, config, testImageURLs(ts.URL, 1)); images[0] != "from site" {
		t.Fatalf("image = %q, want the one from the site", images[0])
	}
	if len(browser.requests) != 0 {
		t.Errorf("the browser made %d requests, want none", len(browser.requests))
	}
	// The login of the site must not leak to the CDN.
	if cookies := got.Header.Get("Cookie"); cookies != "cdn=1" {
		t.Errorf("cookies = %q, want only the one of the host", cookies)
	}
	if ua := got.UserAgent(); ua != "Site UA" {
		t.Errorf("User-Agent = %q, want the one of the site config", ua)
	}
	if referer := got.Referer(); referer != testPageURL {
		t.Errorf("Referer = %q, want the page", referer)
	}
	// net/http cannot decompress Brotli.
	if encoding := got.Header.Get("Accept-Encoding"); encoding != "gzip" {
		t.Errorf("Accept-Encoding = %q, want gzip", encoding)
	}
}

func TestNewCookieJar_SendsCookiesToSubdomainsOnlyWhenTheyAllowIt(t *testing.T) {
	jar := newCookieJar([]playwright.Cookie{
		{Name: "shared", Value: "1", Domain: ".site.example", Path: "/"},
		{Name: "own", Value: "1", Domain: "site.example", Path: "/"},
	})
	for host, want := range map[string][]string{
		"site.example":     {"own", "shared"},
		"img.site.example": {"shared"},
		"other.example":    nil,
	} {
		var got []string
		for _, c := range jar.Cookies(&url.URL{Scheme: "https", Host: host, Path: "/1.png"}) {
			got = append(got, c.Name)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("cookies for %s = %v, want %v", host, got, want)
		}
	}
}

func TestScrapeBatchImages_RefusedDirectDownloadGoesToTheBrowser(t *testing.T) {
	tests := []struct {
		name   string
		answer http.HandlerFunc
	}{
		{"forbidden", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusForbidden) }},
		{"challenge page with status 200", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<!DOCTYPE html><title>Just a moment") }},
		{"dropped connection", func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var asked atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				tt.answer(w, r)
			}))
			defer ts.Close()

			browser := &fakeBrowser{}
			start := time.Now()
			for i, image := range downloadAll(t, newDownloadEngine(), browser, directConfig(), testImageURLs(ts.URL, 30)) {
				if image != "from browser" {
					t.Errorf("image %d = %q, want the one from the browser", i, image)
				}
			}
			// The first backoff of the retries is of 1s.
			if elapsed := time.Since(start); elapsed > 900*time.Millisecond {
				t.Errorf("took %v, want no retry before the browser", elapsed)
			}
			// Insisting on a site that refuses could get the server's IP blocked.
			if n := asked.Load(); n > 5 {
				t.Errorf("the site refused %d requests, want at most one per worker", n)
			}
			if browser.disposed != 30 {
				t.Errorf("%d of 30 responses disposed", browser.disposed)
			}
		})
	}
}

func TestScrapeBatchImages_BrowserFirst(t *testing.T) {
	tests := []struct {
		name   string
		change func(*models.WebsiteConfig)
	}{
		{"by default", func(c *models.WebsiteConfig) { c.UseDirectImageDownload = false }},
		{"with useFlareSolverr", func(c *models.WebsiteConfig) { c.UseFlareSolverr = true }},
		{"with cloudflareBypass", func(c *models.WebsiteConfig) { c.CloudflareBypass = true }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("the site got a direct request")
			}))
			defer ts.Close()
			config := directConfig()
			tt.change(&config)

			images := downloadAll(t, newDownloadEngine(), &fakeBrowser{}, config, testImageURLs(ts.URL, 1))
			if images[0] != "from browser" {
				t.Errorf("image = %q, want the one from the browser", images[0])
			}
		})
	}
}

func TestScrapeBatchImages_RetriesWhenTheBrowserFails(t *testing.T) {
	var asked atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprint(w, "from site")
	}))
	defer ts.Close()

	config := directConfig()
	config.UseDirectImageDownload = false
	browser := &fakeBrowser{status: http.StatusForbidden}
	if images := downloadAll(t, newDownloadEngine(), browser, config, testImageURLs(ts.URL, 1)); images[0] != "from site" {
		t.Errorf("image = %q, want the one from the site", images[0])
	}
}

// Each chapter opening its connections again pays for the TLS handshakes.
func TestScrapeBatchImages_ChaptersShareConnectionsPerProxy(t *testing.T) {
	var mu sync.Mutex
	opened := map[string]int{}
	newServer := func(name string) *httptest.Server {
		ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(20 * time.Millisecond)
			fmt.Fprint(w, name)
		}))
		ts.Config.ConnState = func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				mu.Lock()
				defer mu.Unlock()
				opened[name]++
			}
		}
		ts.Start()
		t.Cleanup(ts.Close)
		return ts
	}
	site, proxyA, proxyB := newServer("site"), newServer("proxy A"), newServer("proxy B")

	engine := newDownloadEngine()
	for range 3 {
		for proxyURL, want := range map[string]string{"": "site", proxyA.URL: "proxy A", proxyB.URL: "proxy B"} {
			config := directConfig()
			config.ProxyURL = proxyURL
			base := site.URL
			if proxyURL != "" {
				base = "http://cdn.example"
			}
			for i, image := range downloadAll(t, engine, &fakeBrowser{}, config, testImageURLs(base, 10)) {
				if image != want {
					t.Errorf("image %d came through %q, want %q", i, image, want)
				}
			}
		}
	}

	mu.Lock()
	defer mu.Unlock()
	for name, n := range opened {
		if n > 5 {
			t.Errorf("%s: %d connections in 3 chapters, want at most one per worker", name, n)
		}
	}
}

func TestDownloadJitter(t *testing.T) {
	const samples = 2000
	millis := func(n int) *int { return &n }
	tests := []struct {
		name     string
		config   *int
		min, max time.Duration
	}{
		{"absent", nil, 200 * time.Millisecond, 700 * time.Millisecond},
		{"negative", millis(-1), 200 * time.Millisecond, 700 * time.Millisecond},
		{"zero", millis(0), 0, 0},
		{"set", millis(50), 0, 50 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range samples {
				if got := downloadJitter(models.WebsiteConfig{DownloadJitterMs: tt.config}); got < tt.min || got > tt.max {
					t.Fatalf("got %v, want between %v and %v", got, tt.min, tt.max)
				}
			}
		})
	}
}

// On shutdown, the downloads must not go on after the job is canceled.
func TestScrapeBatchImages_CanceledJobStops(t *testing.T) {
	config := directConfig()
	config.DownloadJitterMs = nil
	ctx, cancel := context.WithCancel(context.Background())
	results := newDownloadEngine().ScrapeBatchImages(ctx, &fakeBrowser{}, config, testImageURLs("http://127.0.0.1:0", 5), nil)
	cancel()

	start := time.Now()
	for r := range results {
		if !errors.Is(r.Error, context.Canceled) {
			t.Errorf("image %d: got %v, want context canceled", r.Index, r.Error)
		}
	}
	if elapsed := time.Since(start); elapsed > 150*time.Millisecond {
		t.Errorf("took %v to stop", elapsed)
	}
}

// HTTP/2 connections are pooled by host, so with a single transport the site
// with a proxy would go out through the connection of the other one, showing the
// server's own IP.
func TestScrapeBatchImages_ProxyIsUsedOverHTTP2(t *testing.T) {
	cdn := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Proto)
	}))
	cdn.EnableHTTP2 = true
	cdn.StartTLS()
	defer cdn.Close()
	var tunnels atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tunnels.Add(1)
		client, _, _ := w.(http.Hijacker).Hijack()
		defer client.Close()
		site, err := net.Dial("tcp", cdn.Listener.Addr().String())
		if err != nil {
			return
		}
		defer site.Close()
		fmt.Fprint(client, "HTTP/1.1 200 OK\r\n\r\n")
		go io.Copy(client, site)
		io.Copy(site, client)
	}))
	defer proxy.Close()

	engine := newDownloadEngine()
	for _, proxyURL := range []string{"", proxy.URL} {
		engine.imageTransports.get(proxyURL).TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		config := directConfig()
		config.ProxyURL = proxyURL
		if got := downloadAll(t, engine, &fakeBrowser{}, config, []string{cdn.URL + "/1.jpg"}); got[0] != "HTTP/2.0" {
			t.Fatalf("downloaded over %q, which does not test the shared connections", got[0])
		}
	}
	if n := tunnels.Load(); n != 1 {
		t.Errorf("tunnels = %d, want 1: the site with a proxy did not use it", n)
	}
}
