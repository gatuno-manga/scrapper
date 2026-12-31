package scraper

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
)

// Long enough for a chapter to reach the extraction of its images.
const testPageWorkLimit = 20 * time.Second

func scrapeChapterOrFail(t *testing.T, engine *Scraper, body string, config models.WebsiteConfig) error {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, body)
	}))
	defer ts.Close()
	config.Selector = ".page"

	failed := make(chan error, 1)
	go func() {
		_, _, _, cleanup, err := engine.ScrapeChapter(context.Background(),
			models.ScrapingChapterRequest{TargetURL: ts.URL}, config, nil)
		cleanup()
		failed <- err
	}()

	select {
	case err := <-failed:
		return err
	case <-time.After(testPageWorkLimit + 20*time.Second):
		t.Fatal("the job is still blocked")
		return nil
	}
}

// Chapters are processed one by one, so a page that never lets the job go on
// would stop the consumer for good.
func TestScraper_StuckPageFailsTheJob(t *testing.T) {
	const images = `<img class="page" src="/1.png"><img class="page" id="second" src="/2.png">`
	tests := []struct {
		name   string
		body   string
		config models.WebsiteConfig
	}{
		{
			name: "site script that waits for an element that never comes",
			body: images,
			config: models.WebsiteConfig{PreScript: `(async () => {
				while (!document.querySelector('.ready')) await new Promise(r => setTimeout(r, 200));
			})()`},
		},
		{
			name: "script that stops yielding while the images are extracted",
			body: images + `<script>
				const attribute = Element.prototype.getAttribute;
				Element.prototype.getAttribute = function (name) {
					if (this.id === 'second' && name === 'data-src') for (;;);
					return attribute.call(this, name);
				};
			</script>`,
		},
	}

	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = testPageWorkLimit

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := scrapeChapterOrFail(t, engine, tt.body, tt.config); err == nil {
				t.Error("got no error, want the job to fail")
			}
		})
	}
}

func TestScraper_FrozenPageDoesNotBlockAnyPath(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = 3 * time.Second

	for _, path := range scrapePaths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/html")
				fmt.Fprint(w, `<script>setTimeout(() => { for (;;); }, 500);</script>`)
			}))
			defer ts.Close()

			// Some paths go on without the page, so an error is not required.
			returned := make(chan struct{})
			go func() {
				path.run(context.Background(), engine, ts.URL, models.WebsiteConfig{})
				close(returned)
			}()

			select {
			case <-returned:
			case <-time.After(30 * time.Second):
				t.Fatal("the job is still blocked")
			}
		})
	}
}

// A chapter with only the pages read before the freeze would be published as
// complete.
func TestScraper_FreezeDuringExtractionLosesNoImage(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = testPageWorkLimit
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, `<img class="page" src="/1.png"><img class="page" src="/2.png"><script>
			const attribute = Element.prototype.getAttribute;
			Element.prototype.getAttribute = function (name) {
				if (name === 'data-src') setTimeout(() => { for (;;); });
				return attribute.call(this, name);
			};
		</script>`)
	}))
	defer ts.Close()

	_, urls, results, cleanup, err := engine.ScrapeChapter(context.Background(),
		models.ScrapingChapterRequest{TargetURL: ts.URL}, models.WebsiteConfig{Selector: ".page"}, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	drain(results, cleanup)

	if len(urls) != 2 {
		t.Errorf("got %v, want both images", urls)
	}
}

// The downloads use the cookies of the browser context, so the limit must not
// close it while they run.
func TestScraper_PageWorkLimitSparesTheDownloads(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = testPageWorkLimit
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "1"})
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, `<img class="page" data-src="/1.png">`)
			return
		}
		if _, err := r.Cookie("session"); err != nil {
			http.Error(w, "no session", http.StatusForbidden)
			return
		}
		time.Sleep(testPageWorkLimit)
		fmt.Fprint(w, "image")
	}))
	defer ts.Close()

	_, _, results, cleanup, err := engine.ScrapeChapter(context.Background(),
		models.ScrapingChapterRequest{TargetURL: ts.URL}, models.WebsiteConfig{Selector: ".page"}, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	defer cleanup()

	for r := range results {
		if r.Error != nil {
			t.Errorf("image %d: %v", r.Index, r.Error)
		}
	}
}

// A long chapter takes more than the limit, but none of its elements does.
func TestScreenshotMode_PageWorkLimitIsPerElement(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = testPageWorkLimit
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, strings.Repeat(`<canvas class="page" width="200" height="1500"></canvas>`, 15))
	}))
	defer ts.Close()

	start := time.Now()
	_, _, results, cleanup, err := engine.ScrapeChapter(context.Background(),
		models.ScrapingChapterRequest{TargetURL: ts.URL},
		models.WebsiteConfig{UseScreenshotMode: true, Selector: ".page"}, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	defer cleanup()

	for r := range results {
		if r.Error != nil {
			t.Errorf("element %d: %v", r.Index, r.Error)
		}
	}
	if elapsed := time.Since(start); elapsed < testPageWorkLimit {
		t.Fatalf("the chapter took %v, too little to reach the limit", elapsed)
	}
}

func TestScreenshotMode_FreezeDuringCaptureEndsTheJob(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.pageWorkLimit = testPageWorkLimit
	const count = 8
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		// The scrolls that precede the captures jump over the third element.
		fmt.Fprint(w, `<style>canvas { display: block; }</style>`+
			strings.Repeat(`<canvas class="page" width="200" height="1500"></canvas>`, count)+
			`<script>
				const seen = new IntersectionObserver(([e]) => { if (e.isIntersecting) for (;;); });
				seen.observe(document.querySelectorAll('.page')[2]);
			</script>`)
	}))
	defer ts.Close()

	_, _, results, cleanup, err := engine.ScrapeChapter(context.Background(),
		models.ScrapingChapterRequest{TargetURL: ts.URL},
		models.WebsiteConfig{UseScreenshotMode: true, Selector: ".page"}, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	defer cleanup()

	blocked := time.After(2 * testPageWorkLimit)
	var captured, failed int
	for captured+failed < count {
		select {
		case r := <-results:
			if r.Error != nil {
				failed++
			} else {
				captured++
			}
		case <-blocked:
			t.Fatal("the job is still blocked")
		}
	}
	if captured == 0 || failed == 0 {
		t.Errorf("got %d captures and %d failures, want a freeze between them", captured, failed)
	}
}
