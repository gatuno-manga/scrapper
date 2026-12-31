package scraper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/mxschmitt/playwright-go"
)

type Scraper struct {
	pool         *BrowserPool
	cacheMaxSize int64
	limiter      ratelimit.RateLimiter
	semaphore    ratelimit.Semaphore
	flareSolverr *flaresolverr.Client
	clearances   clearanceCache

	imageTransports imageTransports

	pageWorkLimit      time.Duration
	chapterScriptLimit time.Duration
}

func NewScraper(pool *BrowserPool, cacheMaxSize int64, limiter ratelimit.RateLimiter, semaphore ratelimit.Semaphore, flareSolverr *flaresolverr.Client) *Scraper {
	return &Scraper{
		pool:         pool,
		cacheMaxSize: cacheMaxSize,
		limiter:      limiter,
		semaphore:    semaphore,
		flareSolverr: flareSolverr,

		pageWorkLimit:      5 * time.Minute,
		chapterScriptLimit: time.Minute,
	}
}

// limitPageWork closes the context if the returned timer is not stopped in time.
// Evaluate has no timeout, so a script that never yields, or that waits for
// something that never comes, would otherwise block the job forever.
func (s *Scraper) limitPageWork(ctx context.Context, bCtx playwright.BrowserContext, targetURL string) *time.Timer {
	return closeAfter(ctx, bCtx, targetURL, s.pageWorkLimit)
}

func closeAfter(ctx context.Context, bCtx playwright.BrowserContext, targetURL string, limit time.Duration) *time.Timer {
	return time.AfterFunc(limit, func() {
		obs.From(ctx).Error("page took too long, closing it", "target_url", targetURL, "limit", limit)
		bCtx.Close()
	})
}

func extractDomain(targetUrl string) string {
	u, err := url.Parse(targetUrl)
	if err == nil && u.Host != "" {
		return u.Host
	}
	return "global"
}

// DomainOf returns the domain whose slots a job for targetURL takes.
func DomainOf(targetURL string) string {
	return extractDomain(targetURL)
}

// TryReserveDomain takes a slot of the domain of targetURL, or returns false if
// it has none free. Pass the slot to ScrapeChapter with WithDomainSlot.
func (s *Scraper) TryReserveDomain(ctx context.Context, targetURL string, limit int) (release func(), ok bool, err error) {
	return s.semaphore.TryAcquire(ctx, DomainOf(targetURL), limit)
}

type domainSlotKey struct{}

// WithDomainSlot makes ScrapeChapter use, and release, a slot its caller already
// has, instead of waiting for one.
func WithDomainSlot(ctx context.Context, release func()) context.Context {
	return context.WithValue(ctx, domainSlotKey{}, release)
}

type ImageResult struct {
	Index int
	Data  []byte
	Error error
}

func (s *Scraper) ScrapeChapter(ctx context.Context, req models.ScrapingChapterRequest, config models.WebsiteConfig, timings *PhaseTimings) (string, []string, <-chan ImageResult, func(), error) {
	domain := extractDomain(req.TargetURL)
	semWaitStart := time.Now()
	releaseSem, reserved := ctx.Value(domainSlotKey{}).(func())
	var err error
	if !reserved {
		releaseSem, err = s.semaphore.Acquire(ctx, domain, config.ConcurrencyLimit)
	}
	if timings != nil {
		timings.SemWaitMs = time.Since(semWaitStart).Milliseconds()
	}
	if err != nil {
		return "", nil, nil, func() {}, err
	}

	title, imageUrls, results, cleanup, err := s.scrapeChapterPage(ctx, req, config, timings, releaseSem)
	if errors.Is(err, errClearanceRefused) {
		title, imageUrls, results, cleanup, err = s.scrapeChapterPage(withClearanceRetry(ctx), req, config, timings, releaseSem)
	}
	if err != nil {
		releaseSem()
		return "", nil, nil, func() {}, err
	}
	return title, imageUrls, results, cleanup, nil
}

// scrapeChapterPage does the part of ScrapeChapter that needs a browser. It
// leaves the domain slot to the caller when it fails, and otherwise releases it
// with the returned cleanup.
func (s *Scraper) scrapeChapterPage(ctx context.Context, req models.ScrapingChapterRequest, config models.WebsiteConfig, timings *PhaseTimings, releaseSem func()) (string, []string, <-chan ImageResult, func(), error) {
	bCtx, config, err := s.newContext(ctx, req.TargetURL, config, timings)
	if err != nil {
		return "", nil, nil, nil, err
	}

	page, err := bCtx.NewPage()
	if err != nil {
		s.pool.Release(bCtx)
		return "", nil, nil, nil, err
	}

	pageWork := s.limitPageWork(ctx, bCtx, req.TargetURL)
	// Playwright's calls ignore ctx, and a canceled job has little time left to
	// give its slots back.
	stopWatching := context.AfterFunc(ctx, func() { bCtx.Close() })

	closePage := sync.OnceFunc(func() {
		stopWatching()
		pageWork.Stop()
		page.Close()
		s.pool.Release(bCtx)
	})
	cleanup := sync.OnceFunc(func() {
		closePage()
		releaseSem()
	})

	if config.ChapterExtractScript != "" {
		extractStart := time.Now()
		imageUrls, err := s.runChapterScript(ctx, page, bCtx, config, req.TargetURL)
		if timings != nil {
			timings.ExtractMs = time.Since(extractStart).Milliseconds()
		}
		if err != nil {
			closePage()
			return "", nil, nil, nil, err
		}
		if s.clearanceRefused(bCtx) {
			closePage()
			return "", nil, nil, nil, errClearanceRefused
		}
		pageWork.Stop()
		return "", imageUrls, cleanupWhenDone(s.ScrapeBatchImages(ctx, page, config, imageUrls, nil), cleanup), cleanup, nil
	}

	interceptedImages := &sync.Map{}
	prepareStart := time.Now()
	activity, err := s.loadPage(ctx, page, bCtx, config, req.TargetURL, interceptedImages, timings, true)
	if timings != nil {
		// PrepareMs excludes NavMs (recorded inside preparePage) so the two
		// phases sum to the actual wall time spent in preparePage, matching
		// the nav|prepare split in the wide completion event.
		timings.PrepareMs = time.Since(prepareStart).Milliseconds() - timings.NavMs
	}
	if err != nil {
		closePage()
		return "", nil, nil, nil, err
	}

	if config.UseScreenshotMode {
		if err := applyViewport(page); err != nil {
			closePage()
			return "", nil, nil, nil, err
		}
		// Drawing on a canvas changes nothing in the DOM, and a page captured
		// too early is blank.
		activity.untraceable.Store(true)
	}

	titleSelector := config.ChapterTitleSelector
	var scrapedTitle string
	if titleSelector != "" {
		titleElement := page.Locator(titleSelector).First()
		scrapedTitle, _ = titleElement.TextContent()
	}
	if scrapedTitle == "" {
		scrapedTitle, _ = page.Title()
	}

	obs.From(ctx).Info("starting count-based scroll for lazy-loaded images")
	// Aggressive Scroll (Count-based)
	imagesSelector := config.Selector
	if req.ChapterSpecificSelector != "" {
		imagesSelector = req.ChapterSpecificSelector
	}

	if imagesSelector == "" {
		closePage()
		return "", nil, nil, nil, fmt.Errorf("images selector is empty (not found in website config or chapter request)")
	}

	scrollStart := time.Now()
	err = activity.scrollToEnd(ctx, page.Locator(imagesSelector))
	if timings != nil {
		timings.ScrollMs = time.Since(scrollStart).Milliseconds()
	}
	if err != nil {
		obs.From(ctx).Warn("scroll failed", "error", err)
	}

	// Execute PosScript
	if config.PosScript != "" {
		page.Evaluate(config.PosScript)
	}

	imageLocators := page.Locator(imagesSelector)
	count, err := imageLocators.Count()
	if err != nil {
		closePage()
		return "", nil, nil, nil, err
	}
	obs.From(ctx).Info("found images via selectors", "count", count)
	if s.clearanceRefused(bCtx) {
		closePage()
		return "", nil, nil, nil, errClearanceRefused
	}

	if config.UseScreenshotMode {
		// The chapter handler indexes the URLs by ImageResult.Index, so there
		// is one per element even though none of them has a URL.
		// A chapter has any number of elements, so the limit is for each of them.
		restartLimit := func() { pageWork.Reset(s.pageWorkLimit) }
		return scrapedTitle, make([]string, count), cleanupWhenDone(captureElements(ctx, imageLocators, count, restartLimit), cleanup), cleanup, nil
	}

	extractStart := time.Now()
	// In one call, so that the page cannot change or freeze halfway.
	srcs, err := imageLocators.EvaluateAll(`nodes => nodes.map(node => {
			const attrs = ['data-src', 'data-lazy-src', 'data-aload', 'data-original'];
			let targetUrl = '';
			for (let attr of attrs) {
				const val = node.getAttribute(attr);
				if (val && !val.startsWith('data:')) {
					targetUrl = val;
					break;
				}
			}
			if (!targetUrl && node.currentSrc && !node.currentSrc.startsWith('data:')) {
				targetUrl = node.currentSrc;
			}
			if (!targetUrl && node.src && !node.src.startsWith('data:')) {
				targetUrl = node.src;
			}
			
			if (targetUrl) {
				try {
					return new URL(targetUrl, window.location.href).href;
				} catch (e) {
					return targetUrl;
				}
			}
			return '';
		})`)
	if err != nil {
		closePage()
		return "", nil, nil, nil, err
	}
	srcList, _ := srcs.([]interface{})
	imageUrls := make([]string, 0, len(srcList))
	for _, srcI := range srcList {
		src, _ := srcI.(string)
		if src != "" {
			imageUrls = append(imageUrls, src)
		}
	}

	if timings != nil {
		timings.ExtractMs = time.Since(extractStart).Milliseconds()
	}

	// The downloads need the context, but nothing from the page.
	pageWork.Stop()
	results := s.ScrapeBatchImages(ctx, page, config, imageUrls, interceptedImages)
	return scrapedTitle, imageUrls, cleanupWhenDone(results, cleanup), cleanup, nil
}

// cleanupWhenDone frees the browser context and the domain slot when the last
// image is ready, while the caller may still have uploads to do. cleanup has to
// be idempotent, since the caller calls it too: a second Release would free the
// context of another job.
func cleanupWhenDone(results <-chan ImageResult, cleanup func()) <-chan ImageResult {
	out := make(chan ImageResult, cap(results))
	go func() {
		for r := range results {
			out <- r
		}
		close(out)
		cleanup()
	}()
	return out
}

func (s *Scraper) ScrapeBatchImages(ctx context.Context, page playwright.Page, config models.WebsiteConfig, imageUrls []string, interceptedImages *sync.Map) <-chan ImageResult {
	results := make(chan ImageResult, len(imageUrls))

	go func() {
		defer close(results)

		numWorkers := 5
		if len(imageUrls) < numWorkers {
			numWorkers = len(imageUrls)
		}
		if numWorkers <= 0 {
			return
		}

		type job struct {
			index int
			url   string
		}
		jobs := make(chan job, len(imageUrls))
		for i, url := range imageUrls {
			jobs <- job{index: i, url: url}
		}
		close(jobs)

		var wg sync.WaitGroup
		downloader := s.newImageDownloader(page, config)

		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range jobs {
					// 1. Check Network Interception Map
					if interceptedImages != nil {
						if data, ok := interceptedImages.Load(j.url); ok {
							results <- ImageResult{Index: j.index, Data: data.([]byte)}
							continue
						}
					}

					// 2. Rate Limit per domain & Jitter
					u, _ := url.Parse(j.url)
					domain := "global"
					if u != nil && u.Host != "" {
						domain = u.Host
					}

					if err := s.limiter.Wait(ctx, domain, rateLimit(config)); err != nil {
						results <- ImageResult{Index: j.index, Error: err}
						continue
					}

					if err := waitOrDone(ctx, downloadJitter(config)); err != nil {
						results <- ImageResult{Index: j.index, Error: err}
						continue
					}

					data, err := downloader.download(ctx, j.url)
					results <- ImageResult{Index: j.index, Data: data, Error: err}
				}
			}()
		}

		wg.Wait()
	}()

	return results
}

// bookScrapeInput bundles the parameters required by scrapeBookPage.
type bookScrapeInput struct {
	JobID         string
	BookID        string
	TargetURL     string
	WebsiteConfig models.WebsiteConfig
	Script        string
}

// scrapeBookPage is the shared implementation for ScrapeUpdateBook and ScrapeNewBook.
// It acquires a browser context, navigates to the page, evaluates the extraction
// script and returns a parsed ScrapingBookCompleted result.
func (s *Scraper) scrapeBookPage(ctx context.Context, in bookScrapeInput) (models.ScrapingBookCompleted, error) {
	book, err := s.scrapeBookPageOnce(ctx, in)
	if errors.Is(err, errClearanceRefused) {
		return s.scrapeBookPageOnce(withClearanceRetry(ctx), in)
	}
	return book, err
}

func (s *Scraper) scrapeBookPageOnce(ctx context.Context, in bookScrapeInput) (models.ScrapingBookCompleted, error) {
	domain := extractDomain(in.TargetURL)
	releaseSem, err := s.semaphore.Acquire(ctx, domain, in.WebsiteConfig.ConcurrencyLimit)
	if err != nil {
		return models.ScrapingBookCompleted{}, err
	}
	defer releaseSem()

	bCtx, config, err := s.newContext(ctx, in.TargetURL, in.WebsiteConfig, nil)
	if err != nil {
		return models.ScrapingBookCompleted{}, err
	}
	defer s.pool.Release(bCtx)

	page, err := bCtx.NewPage()
	if err != nil {
		return models.ScrapingBookCompleted{}, err
	}
	defer page.Close()
	defer s.limitPageWork(ctx, bCtx, in.TargetURL).Stop()

	activity, err := s.loadPage(ctx, page, bCtx, config, in.TargetURL, nil, nil, true)
	if err != nil {
		return models.ScrapingBookCompleted{}, err
	}

	// Execute PosScript and allow DOM to settle
	if in.WebsiteConfig.PosScript != "" {
		page.Evaluate(in.WebsiteConfig.PosScript)
		activity.restart()
		activity.settle(ctx, 2*time.Second, extractQuiet)
	}

	// Final wait before extraction
	activity.settle(ctx, 2*time.Second, extractQuiet)

	if in.Script == "" {
		return models.ScrapingBookCompleted{}, fmt.Errorf("extract script is empty")
	}

	res, err := page.Evaluate(in.Script)
	// Before err: a script that gets the challenge instead of its JSON throws.
	if s.clearanceRefused(bCtx) {
		return models.ScrapingBookCompleted{}, errClearanceRefused
	}
	if err != nil {
		obs.From(ctx).Error("script evaluation failed", "target_url", in.TargetURL, "error", err)
		return models.ScrapingBookCompleted{}, err
	}

	data, err := json.Marshal(res)
	if err != nil {
		obs.From(ctx).Error("failed to marshal script result", "target_url", in.TargetURL, "error", err)
		return models.ScrapingBookCompleted{}, err
	}

	var result models.ScrapingBookCompleted
	if err := json.Unmarshal(data, &result); err != nil {
		obs.From(ctx).Error("failed to unmarshal script result", "target_url", in.TargetURL, "error", err, "raw", string(data))
		return models.ScrapingBookCompleted{}, err
	}

	// Fallback for Title
	if result.Title == "" {
		result.Title, _ = page.Title()
	}

	if result.Chapters.Len() == 0 {
		obs.From(ctx).Warn("no chapters extracted", "target_url", in.TargetURL, "page_title", result.Title)
		bodySnippet, _ := page.Evaluate(`document.body.innerText.substring(0, 500)`)
		obs.From(ctx).Debug("page body snippet", "target_url", in.TargetURL, "snippet", bodySnippet)
	}

	result.JobID = in.JobID
	result.BookID = in.BookID
	result.TargetURL = in.TargetURL

	return result, nil
}

func (s *Scraper) ScrapeUpdateBook(ctx context.Context, req models.ScrapingUpdateBookRequest, config models.WebsiteConfig) (models.ScrapingBookCompleted, error) {
	script := req.BookInfoExtractScript
	if script == "" {
		script = req.Script
	}
	if script == "" {
		script = config.BookInfoExtractScript
	}

	result, err := s.scrapeBookPage(ctx, bookScrapeInput{
		JobID:         req.JobID,
		BookID:        req.BookID,
		TargetURL:     req.TargetURL,
		WebsiteConfig: config,
		Script:        script,
	})
	if err != nil {
		return result, err
	}
	obs.From(ctx).Info("book info extracted", "title", result.Title, "chapters", result.Chapters.Len(), "covers", len(result.Covers))
	return result, nil
}

func (s *Scraper) ScrapeNewBook(ctx context.Context, req models.ScrapingNewBookRequest, config models.WebsiteConfig) (models.ScrapingBookCompleted, error) {
	script := req.NewBookExtractScript
	if script == "" {
		script = req.Script
	}
	if script == "" {
		script = config.NewBookExtractScript
	}

	result, err := s.scrapeBookPage(ctx, bookScrapeInput{
		JobID:         req.JobID,
		TargetURL:     req.TargetURL,
		WebsiteConfig: config,
		Script:        script,
	})
	if err != nil {
		return result, err
	}
	obs.From(ctx).Info("new book info extracted", "title", result.Title, "chapters", result.Chapters.Len(), "covers", len(result.Covers))
	return result, nil
}

func (s *Scraper) ScrapeCovers(ctx context.Context, req models.ScrapingCoversRequest, config models.WebsiteConfig) (<-chan ImageResult, func()) {
	domain := extractDomain(req.TargetURL)
	releaseSem, err := s.semaphore.Acquire(ctx, domain, config.ConcurrencyLimit)
	if err != nil {
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	bCtx, config, err := s.newContext(ctx, req.TargetURL, config, nil)
	if err != nil {
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	page, err := bCtx.NewPage()
	if err != nil {
		s.pool.Release(bCtx)
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	interceptedImages := &sync.Map{}
	pageWork := s.limitPageWork(ctx, bCtx, req.TargetURL)
	err = s.preparePage(ctx, page, bCtx, config, req.TargetURL, interceptedImages, nil)
	pageWork.Stop()
	if err != nil {
		page.Close()
		s.pool.Release(bCtx)
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	var imageUrls []string
	for _, c := range req.Covers {
		imageUrls = append(imageUrls, c.URL)
	}

	cleanup := sync.OnceFunc(func() {
		page.Close()
		s.pool.Release(bCtx)
		releaseSem()
	})
	return cleanupWhenDone(s.ScrapeBatchImages(ctx, page, config, imageUrls, interceptedImages), cleanup), cleanup
}

func (s *Scraper) ScrapeImages(ctx context.Context, req models.ScrapingImagesRequest, config models.WebsiteConfig) (<-chan ImageResult, func()) {
	targetURL := ""
	if len(req.ImageURLs) > 0 {
		targetURL = req.ImageURLs[0]
	}
	domain := extractDomain(targetURL)
	releaseSem, err := s.semaphore.Acquire(ctx, domain, config.ConcurrencyLimit)
	if err != nil {
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	bCtx, config, err := s.newContext(ctx, targetURL, config, nil)
	if err != nil {
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	page, err := bCtx.NewPage()
	if err != nil {
		s.pool.Release(bCtx)
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	interceptedImages := &sync.Map{}
	pageWork := s.limitPageWork(ctx, bCtx, targetURL)
	err = s.preparePage(ctx, page, bCtx, config, targetURL, interceptedImages, nil)
	pageWork.Stop()
	if err != nil {
		page.Close()
		s.pool.Release(bCtx)
		releaseSem()
		res := make(chan ImageResult, 1)
		res <- ImageResult{Error: err}
		close(res)
		return res, func() {}
	}

	cleanup := sync.OnceFunc(func() {
		page.Close()
		s.pool.Release(bCtx)
		releaseSem()
	})
	return cleanupWhenDone(s.ScrapeBatchImages(ctx, page, config, req.ImageURLs, interceptedImages), cleanup), cleanup
}

func (s *Scraper) ExecuteTestScript(ctx context.Context, req models.ScrapingTestRequest) (interface{}, error) {
	domain := extractDomain(req.TargetURL)
	releaseSem, err := s.semaphore.Acquire(ctx, domain, 0)
	if err != nil {
		return nil, err
	}
	defer releaseSem()

	bCtx, config, err := s.newContext(ctx, req.TargetURL, models.WebsiteConfig{
		UseFlareSolverr:      req.UseFlareSolverr,
		CloudflareBypass:     req.CloudflareBypass,
		Headers:              req.Headers,
		ChapterExtractScript: req.Script,
	}, nil)
	if err != nil {
		return nil, err
	}
	defer s.pool.Release(bCtx)

	page, err := bCtx.NewPage()
	if err != nil {
		return nil, err
	}
	defer page.Close()
	defer s.limitPageWork(ctx, bCtx, req.TargetURL).Stop()

	if req.Context == models.TestContextPages {
		return s.runChapterScript(ctx, page, bCtx, config, req.TargetURL)
	}

	if err := s.preparePage(ctx, page, bCtx, config, req.TargetURL, nil, nil); err != nil {
		return nil, err
	}

	return page.Evaluate(req.Script)
}

// applySiteIdentity makes the page's requests carry the site's headers,
// User-Agent and cookies.
func applySiteIdentity(ctx context.Context, page playwright.Page, bCtx playwright.BrowserContext, config models.WebsiteConfig, targetURL string) {
	if len(config.Headers) > 0 {
		page.SetExtraHTTPHeaders(config.Headers)
	}

	if ua := userAgent(config.Headers); ua != "" {
		if err := overrideUserAgent(bCtx, page, ua); err != nil {
			obs.From(ctx).Warn("user agent override failed", "target_url", targetURL, "error", err)
		}
	}

	// Inject Cookies with enhanced attributes
	if len(config.Cookies) > 0 {
		for _, c := range config.Cookies {
			path := c.Path
			if path == "" {
				path = "/"
			}
			cookie := playwright.OptionalCookie{
				Name:   c.Name,
				Value:  c.Value,
				Domain: playwright.String(c.Domain),
				Path:   playwright.String(path),
			}
			if c.HttpOnly {
				cookie.HttpOnly = playwright.Bool(true)
			}
			if c.Secure {
				cookie.Secure = playwright.Bool(true)
			}
			if c.SameSite != "" {
				ss := playwright.SameSiteAttribute(c.SameSite)
				cookie.SameSite = &ss
			}
			// One call per cookie: Playwright rejects the whole list when one
			// entry is invalid, and a bad site cookie would drop the clearance.
			if err := bCtx.AddCookies([]playwright.OptionalCookie{cookie}); err != nil {
				obs.From(ctx).Warn("cookie injection failed", "target_url", targetURL, "cookie", c.Name, "error", err)
			}
		}
	}
}

func (s *Scraper) preparePage(ctx context.Context, page playwright.Page, bCtx playwright.BrowserContext, config models.WebsiteConfig, targetURL string, interceptedImages *sync.Map, timings *PhaseTimings) error {
	// Without interception, the images of a covers or images job come from the
	// URLs in its request, whatever the page loads.
	scroll := interceptedImages == nil || config.UseNetworkInterception
	activity, err := s.loadPage(ctx, page, bCtx, config, targetURL, interceptedImages, timings, scroll)
	if err != nil {
		return err
	}
	activity.settle(ctx, 0, extractQuiet)
	return nil
}

func (s *Scraper) loadPage(ctx context.Context, page playwright.Page, bCtx playwright.BrowserContext, config models.WebsiteConfig, targetURL string, interceptedImages *sync.Map, timings *PhaseTimings, scroll bool) (*pageActivity, error) {
	activity := trackActivity(ctx, page)

	// Add console listener with noise filtering
	page.On("console", func(msg playwright.ConsoleMessage) {
		text := msg.Text()
		// Filter noisy/irrelevant logs
		if strings.Contains(text, "Third-party cookie") ||
			strings.Contains(text, "Failed to load resource") ||
			strings.Contains(text, "net::ERR_CONNECTION_RESET") ||
			strings.Contains(text, "status of 404") {
			return
		}
		obs.From(ctx).Debug("browser console", "target_url", targetURL, "text", text)
	})

	// Network Interception
	if config.UseNetworkInterception && interceptedImages != nil {
		page.On("response", func(resp playwright.Response) {
			// Until its body is stored, the image would be downloaded again.
			activity.inFlight.Add(1)
			go func(r playwright.Response) {
				defer activity.inFlight.Add(-1)
				if r.Request().ResourceType() == "image" && r.Status() == 200 {
					body, err := r.Body()
					if err == nil {
						interceptedImages.Store(r.URL(), body)
					}
				}
			}(resp)
		})
	}

	// Advanced Stealth Injection
	page.AddInitScript(playwright.Script{
		Content: playwright.String(`
			// 1. Hide Webdriver
			Object.defineProperty(navigator, 'webdriver', { get: () => undefined });

			// 2. Mock Chrome runtime
			window.chrome = {
				runtime: {},
				loadTimes: function() {},
				csi: function() {},
				app: {}
			};

			// 3. Mock Plugins
			Object.defineProperty(navigator, 'plugins', {
				get: () => [
					{ description: 'Portable Document Format', filename: 'internal-pdf-viewer', name: 'Chrome PDF Viewer' },
					{ description: 'Google Cloud Print', filename: 'internal-cloud-print-viewer', name: 'Google Cloud Print' }
				]
			});

			// 4. Mock Languages
			Object.defineProperty(navigator, 'languages', { get: () => ['en-US', 'en', 'pt-BR', 'pt'] });

			// 5. WebGL Evasion (Masking SwiftShader)
			const getParameter = WebGLRenderingContext.prototype.getParameter;
			WebGLRenderingContext.prototype.getParameter = function(parameter) {
				// UNMASKED_VENDOR_WEBGL
				if (parameter === 37445) return 'Intel Inc.';
				// UNMASKED_RENDERER_WEBGL
				if (parameter === 37446) return 'Intel(R) Iris(R) Xe Graphics';
				return getParameter.apply(this, arguments);
			};
		`),
	})

	applySiteIdentity(ctx, page, bCtx, config, targetURL)

	timeout := 60000.0
	if config.EnableAdaptiveTimeouts && config.TimeoutMultipliers.Medium > 0 {
		timeout *= config.TimeoutMultipliers.Medium
	}

	obs.From(ctx).Info("navigating", "target_url", targetURL)
	navStart := time.Now()
	gotoOptions := playwright.PageGotoOptions{
		WaitUntil: playwright.WaitUntilStateDomcontentloaded,
		Timeout:   playwright.Float(timeout),
	}
	_, err := page.Goto(targetURL, gotoOptions)
	if timings != nil {
		timings.NavMs = time.Since(navStart).Milliseconds()
	}
	if s.renewClearance(ctx, page) {
		_, err = page.Goto(targetURL, gotoOptions)
	}
	if err != nil {
		obs.From(ctx).Error("navigation failed", "target_url", targetURL, "error", err)
		return nil, err
	}
	obs.From(ctx).Info("navigation completed", "target_url", targetURL)

	// Injection of LocalStorage/SessionStorage
	if len(config.LocalStorage) > 0 || len(config.SessionStorage) > 0 {
		obs.From(ctx).Info("injecting storage", "target_url", targetURL)
		storageScript := `(data) => {
			for (const [k, v] of Object.entries(data.local || {})) {
				const val = typeof v === 'string' ? v : JSON.stringify(v);
				localStorage.setItem(k, val);
			}
			for (const [k, v] of Object.entries(data.session || {})) {
				const val = typeof v === 'string' ? v : JSON.stringify(v);
				sessionStorage.setItem(k, val);
			}
		}`
		page.Evaluate(storageScript, map[string]interface{}{
			"local":   config.LocalStorage,
			"session": config.SessionStorage,
		})
		if config.ReloadAfterStorageInjection {
			obs.From(ctx).Info("reloading page after storage injection", "target_url", targetURL)
			page.Reload()
		}
	}

	if config.CloudflareBypass {
		obs.From(ctx).Info("cloudflare bypass enabled, waiting 5s", "target_url", targetURL)
		if err := waitOrDone(ctx, 5*time.Second); err != nil {
			return nil, err
		}
	}

	// Handle age confirmation popup for SPAs if script is provided
	if config.PreScript != "" {
		obs.From(ctx).Info("executing prescript", "target_url", targetURL)
		if _, err := page.Evaluate(config.PreScript); err != nil {
			obs.From(ctx).Warn("prescript execution failed", "target_url", targetURL, "error", err)
		}
		// Wait for DOM to react (critical for SPAs)
		activity.restart()
		activity.settle(ctx, 5*time.Second, settleQuiet)
	} else {
		// Default wait for SPAs
		obs.From(ctx).Info("waiting for spa/js initialization", "target_url", targetURL)
		activity.settle(ctx, 3*time.Second, settleQuiet)
	}

	if !scroll {
		activity.settle(ctx, 2*time.Second, settleQuiet)
		return activity, nil
	}

	// Basic scroll to trigger lazy-loading
	obs.From(ctx).Info("performing initial triggers/scrolls", "target_url", targetURL)
	if _, err := page.Evaluate(`window.scrollTo(0, document.body.scrollHeight/2)`); err != nil {
		obs.From(ctx).Warn("scroll (half) failed", "target_url", targetURL, "error", err)
	}
	activity.settle(ctx, time.Second, settleQuiet)
	if _, err := page.Evaluate(`window.scrollTo(0, document.body.scrollHeight)`); err != nil {
		obs.From(ctx).Warn("scroll (full) failed", "target_url", targetURL, "error", err)
	}
	activity.settle(ctx, time.Second, settleQuiet)

	return activity, nil
}
