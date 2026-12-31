package scraper

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
)

var errFullDomain = errors.New("domain is full")

// limitRecorder refuses every slot, so that no job reaches the browser.
type limitRecorder struct {
	ratelimit.Semaphore
	limits []int
}

func (r *limitRecorder) Acquire(_ context.Context, _ string, limit int) (func(), error) {
	r.limits = append(r.limits, limit)
	return nil, errFullDomain
}

func TestScraper_EveryPathUsesTheLimitOfTheSite(t *testing.T) {
	for _, path := range scrapePaths {
		t.Run(path.name, func(t *testing.T) {
			semaphore := &limitRecorder{}
			engine := NewScraper(nil, 0, nil, semaphore, nil)

			err := path.run(context.Background(), engine, "https://site.test", models.WebsiteConfig{ConcurrencyLimit: 3})

			if !errors.Is(err, errFullDomain) {
				t.Fatalf("error = %v, want the one of the semaphore", err)
			}
			want := 3
			if path.name == "test script" { // its request names no site
				want = 0
			}
			if len(semaphore.limits) != 1 || semaphore.limits[0] != want {
				t.Errorf("limits = %v, want [%d]", semaphore.limits, want)
			}
		})
	}
}

func TestBrowserPool_StopWaitingLeavesTheUnstartedJobs(t *testing.T) {
	pool := &BrowserPool{sem: make(chan struct{}, 1), stopWaiting: make(chan struct{})}
	pool.sem <- struct{}{} // held by a running job
	waiting := make(chan error, 1)
	go func() {
		_, err := pool.NewContextWithOpts(context.Background(), defaultContextOptions())
		waiting <- err
	}()
	time.Sleep(20 * time.Millisecond)

	pool.StopWaiting()
	pool.StopWaiting()

	select {
	case err := <-waiting:
		if !errors.Is(err, ErrShuttingDown) {
			t.Errorf("waiting job: %v, want %v", err, ErrShuttingDown)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the job still waits for a browser context")
	}
	<-pool.sem
	if _, err := pool.NewContextWithOpts(context.Background(), defaultContextOptions()); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("job that arrives with a context free: %v, want %v", err, ErrShuttingDown)
	}
}

// Uploads take as long as the downloads. The next job must not wait for them to
// use the browser.
func TestScraper_FreesTheBrowserBeforeTheResultsAreRead(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, `<img src="/1.png"><img src="/2.png">`)
			return
		}
		fmt.Fprint(w, "image")
	}))
	defer ts.Close()
	config := models.WebsiteConfig{Selector: "img", ConcurrencyLimit: 1}
	covers := []models.CoverInfo{{URL: ts.URL + "/1.png"}, {URL: ts.URL + "/2.png"}}

	paths := map[string]func(ctx context.Context, s *Scraper) (<-chan ImageResult, func()){
		"chapter": func(ctx context.Context, s *Scraper) (<-chan ImageResult, func()) {
			release, ok, err := s.TryReserveDomain(ctx, ts.URL, 1)
			if !ok || err != nil {
				t.Fatalf("TryReserveDomain: ok = %t, error = %v", ok, err)
			}
			_, _, results, cleanup, err := s.ScrapeChapter(WithDomainSlot(ctx, release), models.ScrapingChapterRequest{TargetURL: ts.URL}, config, nil)
			if err != nil {
				t.Fatalf("ScrapeChapter: %v", err)
			}
			return results, cleanup
		},
		"covers": func(ctx context.Context, s *Scraper) (<-chan ImageResult, func()) {
			return s.ScrapeCovers(ctx, models.ScrapingCoversRequest{TargetURL: ts.URL, Covers: covers}, config)
		},
		"images": func(ctx context.Context, s *Scraper) (<-chan ImageResult, func()) {
			return s.ScrapeImages(ctx, models.ScrapingImagesRequest{ImageURLs: []string{ts.URL + "/1.png", ts.URL + "/2.png"}}, config)
		},
	}
	for name, start := range paths {
		t.Run(name, func(t *testing.T) {
			pool, err := NewBrowserPool("", 1)
			if err != nil {
				t.Skipf("browser pool not available: %v", err)
			}
			defer pool.Close()
			engine := newTestEngine(pool, "")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			results, cleanup := start(ctx, engine)

			next, err := pool.NewContextWithOpts(ctx, defaultContextOptions())
			if err != nil {
				t.Fatalf("the unread results keep the browser context: %v", err)
			}
			defer pool.Release(next)
			releaseSlot, err := engine.semaphore.Acquire(ctx, DomainOf(ts.URL), 1)
			if err != nil {
				t.Fatalf("the unread results keep the domain slot: %v", err)
			}
			defer releaseSlot()

			// The next job holds both now, and the handler still cleans up.
			cleanup()
			if used := len(pool.sem); used != 1 {
				t.Errorf("contexts in use = %d, want the one of the next job", used)
			}
			if _, ok, _ := engine.TryReserveDomain(ctx, ts.URL, 1); ok {
				t.Error("the cleanup freed the slot of the next job")
			}
			images := 0
			for r := range results {
				if r.Error != nil {
					t.Errorf("image %d: %v", r.Index, r.Error)
				}
				images++
			}
			if images != 2 {
				t.Errorf("images = %d, want 2", images)
			}
		})
	}
}

// The process exits soon after it cancels a job, and a slot that is not released
// by then stays taken in Redis for minutes.
func TestScraper_CanceledChapterReleasesItsSlotAtOnce(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	downloading := make(chan struct{}, 10)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloading <- struct{}{}
		<-release
	}))
	defer ts.Close()
	defer close(release)
	engine := newTestEngine(pool, "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	released := make(chan struct{})
	config := models.WebsiteConfig{ChapterExtractScript: fmt.Sprintf(`() => ['%s/1.jpg']`, ts.URL)}

	_, _, _, cleanup, err := engine.ScrapeChapter(WithDomainSlot(ctx, func() { close(released) }), models.ScrapingChapterRequest{TargetURL: ts.URL}, config, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	defer cleanup()
	<-downloading
	cancel()

	select {
	case <-released:
	case <-time.After(3 * time.Second):
		t.Error("the slot is still taken 3s after the cancellation")
	}
}

func TestScraper_CancellationEndsTheWaitOfCloudflareBypass(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var canceledAt time.Time
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, `<img src="data:,">`)
		time.AfterFunc(500*time.Millisecond, func() {
			canceledAt = time.Now()
			cancel()
		})
	}))
	defer ts.Close()

	_, _, _, _, err := newTestEngine(pool, "").ScrapeChapter(ctx, models.ScrapingChapterRequest{TargetURL: ts.URL}, models.WebsiteConfig{CloudflareBypass: true, Selector: "img"}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
	if d := time.Since(canceledAt); d > 2*time.Second {
		t.Errorf("the chapter ended %v after the cancellation", d)
	}
}
