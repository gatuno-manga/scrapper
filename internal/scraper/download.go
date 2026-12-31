package scraper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/mxschmitt/playwright-go"
)

const httpImageAttempts = 3

// maxImageTransports only matters if a proxy URL keeps changing.
const maxImageTransports = 32

// imageTransports keeps one transport per proxy for all jobs, so that a chapter
// reuses the connections of the one before it. They cannot share a transport:
// it pools HTTP/2 connections by host alone, and would send the requests of a
// site with a proxy through the connection of one without it.
type imageTransports struct {
	mu      sync.Mutex
	byProxy map[string]*http.Transport
}

func (t *imageTransports) get(proxyURL string) *http.Transport {
	t.mu.Lock()
	defer t.mu.Unlock()
	if transport, ok := t.byProxy[proxyURL]; ok {
		return transport
	}
	if t.byProxy == nil || len(t.byProxy) >= maxImageTransports {
		for _, transport := range t.byProxy {
			transport.CloseIdleConnections()
		}
		t.byProxy = make(map[string]*http.Transport)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 20
	if proxyURL != "" {
		transport.Proxy = func(*http.Request) (*url.URL, error) { return parseProxyURL(proxyURL) }
	}
	t.byProxy[proxyURL] = transport
	return transport
}

func rateLimit(config models.WebsiteConfig) ratelimit.Limit {
	return ratelimit.Limit{PerSecond: config.RateLimitPerSecond, Burst: config.RateLimitBurst}
}

// downloadJitter spreads out the requests, so that they look less like a bot's.
func downloadJitter(config models.WebsiteConfig) time.Duration {
	if limit := config.DownloadJitterMs; limit != nil && *limit >= 0 {
		return time.Duration(rand.Intn(*limit+1)) * time.Millisecond
	}
	return time.Duration(200+rand.Intn(500)) * time.Millisecond
}

func waitOrDone(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

type badStatus int

func (s badStatus) Error() string { return fmt.Sprintf("bad status: %d", int(s)) }

// imageDownloader downloads the images of one batch.
type imageDownloader struct {
	scraper *Scraper

	page   playwright.Page
	config models.WebsiteConfig
	client *http.Client

	// directClient sends each cookie of the browser only where it belongs.
	directClient *http.Client
	direct       atomic.Bool
}

func (s *Scraper) newImageDownloader(page playwright.Page, config models.WebsiteConfig) *imageDownloader {
	d := &imageDownloader{
		scraper: s,

		page:   page,
		config: config,
		client: &http.Client{Timeout: 30 * time.Second, Transport: s.imageTransports.get(config.ProxyURL)},
	}
	// A clearance is tied to the browser that got it.
	if page != nil && config.UseDirectImageDownload && !config.UseFlareSolverr && !config.CloudflareBypass {
		cookies, _ := page.Context().Cookies()
		d.directClient = &http.Client{Timeout: d.client.Timeout, Transport: d.client.Transport, Jar: newCookieJar(cookies)}
		d.direct.Store(true)
	}
	return d
}

func newCookieJar(cookies []playwright.Cookie) http.CookieJar {
	jar, _ := cookiejar.New(nil)
	for _, c := range cookies {
		cookie := &http.Cookie{Name: c.Name, Value: c.Value, Path: c.Path, Secure: c.Secure}
		// Without the leading dot, the cookie is for that host alone.
		host, withSubdomains := strings.CutPrefix(c.Domain, ".")
		if withSubdomains {
			cookie.Domain = host
		}
		jar.SetCookies(&url.URL{Scheme: "https", Host: host, Path: "/"}, []*http.Cookie{cookie})
	}
	return jar
}

func (d *imageDownloader) download(ctx context.Context, imageURL string) ([]byte, error) {
	if d.direct.Load() {
		data, err := d.fromSite(ctx, imageURL)
		if err == nil {
			return data, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// A site that refuses one image would be asked twice for each of the others.
		d.direct.Store(false)
		obs.From(ctx).Warn("direct download failed, using the browser for the rest of the batch", "url", imageURL, "error", err)
	}

	if d.page != nil {
		data, err := d.fromBrowser(ctx, imageURL)
		if err == nil {
			return data, nil
		}
		var status badStatus
		if errors.As(err, &status) {
			obs.From(ctx).Warn("browser api request non-200", "status", int(status), "url", imageURL)
		} else {
			obs.From(ctx).Warn("browser api request failed, falling back to http client", "url", imageURL, "error", err)
		}
	}

	return d.fromSiteWithRetries(ctx, imageURL)
}

// fromBrowser bypasses CORS and keeps the cookies of the browser context. The
// request itself is made by Playwright's driver, not by the browser.
func (d *imageDownloader) fromBrowser(ctx context.Context, imageURL string) ([]byte, error) {
	headers := make(map[string]string)
	for k, v := range d.config.Headers {
		headers[k] = v
	}

	// Crucial for bypassing hotlink protections
	if _, ok := headers["Referer"]; !ok {
		headers["Referer"] = d.page.URL()
	}

	resp, err := d.page.Context().Request().Get(imageURL, playwright.APIRequestContextGetOptions{
		Headers: headers,
	})
	if err != nil {
		return nil, err
	}
	// Otherwise the driver keeps the body in memory until the context closes.
	defer resp.Dispose()

	if resp.Status() != http.StatusOK {
		d.scraper.checkClearance(ctx, d.page.Context(), resp.URL(), resp.Status(), resp.Headers())
		return nil, badStatus(resp.Status())
	}
	return resp.Body()
}

func (d *imageDownloader) fromSite(ctx context.Context, imageURL string) ([]byte, error) {
	req, err := d.newRequest(ctx, imageURL)
	if err != nil {
		return nil, err
	}
	data, err := fetchImage(d.directClient, req)
	if err == nil && strings.HasPrefix(http.DetectContentType(data), "text/html") {
		return nil, errors.New("got a web page instead of an image")
	}
	return data, err
}

func (d *imageDownloader) fromSiteWithRetries(ctx context.Context, imageURL string) ([]byte, error) {
	req, err := d.newRequest(ctx, imageURL)
	if err != nil {
		return nil, err
	}
	if d.page != nil {
		cookies, _ := d.page.Context().Cookies()
		for _, c := range cookies {
			req.AddCookie(&http.Cookie{Name: c.Name, Value: c.Value})
		}
	}

	for attempt := 1; ; attempt++ {
		data, err := fetchImage(d.client, req)
		backoff := time.Duration(attempt) * time.Second
		var status badStatus
		if errors.As(err, &status) {
			if status != http.StatusForbidden && status != http.StatusTooManyRequests {
				return nil, err
			}
			backoff *= 2
		}
		if err == nil || attempt == httpImageAttempts {
			return data, err
		}
		if waitOrDone(ctx, backoff) != nil {
			return nil, err
		}
	}
}

func (d *imageDownloader) newRequest(ctx context.Context, imageURL string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, imageURL, nil)
	if err != nil {
		return nil, err
	}

	// Mimic browser headers more closely
	for k, v := range d.config.Headers {
		req.Header.Set(k, v)
	}
	// net/http only decompresses the encoding that it asked for.
	req.Header.Del("Accept-Encoding")
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", *defaultContextOptions().UserAgent)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8")
	}
	if req.Header.Get("Referer") == "" && d.page != nil {
		req.Header.Set("Referer", d.page.URL())
	}
	req.Header.Set("Sec-Fetch-Dest", "image")
	req.Header.Set("Sec-Fetch-Mode", "no-cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	return req, nil
}

func fetchImage(client *http.Client, req *http.Request) ([]byte, error) {
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, badStatus(resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}
