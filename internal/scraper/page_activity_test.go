package scraper

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
)

// addImages gives the scripts of the test sites a way to append n pages.
const addImages = `<!DOCTYPE html><body><script>
	let added = 0;
	const add = (n) => {
		while (n--) {
			const img = document.createElement('img');
			img.className = 'page';
			img.style = 'display: block; height: 900px';
			img.src = '/' + ++added + '.png';
			document.body.append(img);
		}
	};
	const wait = (ms) => new Promise(r => setTimeout(r, ms));
</script>`

// newSlowSite serves body, images at once, and /slow/<delay> after that delay.
func newSlowSite(t *testing.T, body string) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if delay, err := time.ParseDuration(strings.TrimPrefix(r.URL.Path, "/slow/")); err == nil {
			time.Sleep(delay)
			fmt.Fprint(w, "{}")
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, ".png"):
			w.Header().Set("Content-Type", "image/png")
		case r.URL.Path == "/hydrate.js":
			time.Sleep(1500 * time.Millisecond)
			w.Header().Set("Content-Type", "text/javascript")
			fmt.Fprint(w, `document.querySelector('.page').remove(); add(8);`)
		case r.URL.Path == "/worker.js":
			w.Header().Set("Content-Type", "text/javascript")
			fmt.Fprint(w, `setTimeout(() => postMessage(''), 5000)`)
		case r.URL.Path == "/reader":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, addImages+`<script>add(4)</script>`)
		default:
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, body)
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

// A chapter that ends before its last page shows would replace the good one the
// API already has.
func TestScrapeChapter_WaitsForEveryImage(t *testing.T) {
	const (
		quick    = 9 * time.Second
		anyTime  = time.Minute
		onScroll = `
			let busy = false;
			addEventListener('scroll', async () => {
				if (busy || added >= 12 || scrollY + innerHeight < document.body.scrollHeight - 100) return;
				busy = true;
				await more();
				add(3);
				busy = false;
			});
			add(3);`
	)
	tests := []struct {
		name   string
		body   string
		want   int
		within time.Duration
		atMin  time.Duration
	}{
		{name: "static", body: `<script>add(5)</script>`, want: 5, within: quick},
		{name: "rendered after a fetch", want: 6, within: quick,
			body: `<script>fetch('/slow/1500ms').then(() => add(6))</script>`},
		{name: "rendered after a slow fetch", want: 6, within: anyTime,
			body: `<script>fetch('/slow/7s').then(() => add(6))</script>`},
		{name: "hydrated by a slow script", want: 8, within: quick,
			body: `<img class="page" src="/0.png"><script async src="/hydrate.js"></script>`},
		{name: "batches fetched on scroll", want: 12, within: anyTime,
			body: `<script>const more = () => fetch('/slow/1500ms');` + onScroll + `</script>`},
		{name: "batches rendered by a timer on scroll", want: 12, within: anyTime,
			body: `<script>const more = () => wait(2000);` + onScroll + `</script>`},
		{name: "batches from an observer that cools down", want: 12, within: anyTime,
			body: `<div id="end"></div><script>
				add(3);
				new IntersectionObserver(async ([e], self) => {
					if (!e.isIntersecting || added >= 12) return;
					self.unobserve(e.target);
					await wait(1000);
					await fetch('/slow/1s');
					add(3);
					document.body.append(e.target);
					self.observe(e.target);
				}).observe(document.getElementById('end'));
			</script>`},
		{name: "sources set when images come into view", want: 10, within: quick,
			body: `<script>
				const seen = new IntersectionObserver(entries => entries.forEach(async ({ isIntersecting, target }) => {
					if (!isIntersecting || target.src) return;
					await wait(400);
					target.src = '/' + target.id + '.png';
				}));
				for (let i = 0; i < 30; i++) {
					const img = document.createElement('img');
					img.className = 'page';
					img.id = i;
					img.style = 'display: block; height: 500px';
					document.body.append(img);
					seen.observe(img);
				}
			</script>`},
		{name: "one image after the other", want: 8, within: anyTime,
			body: `<script>
				const next = async () => {
					add(1);
					if (added < 8) { await fetch('/slow/700ms'); next(); }
				};
				next();
			</script>`},
		{name: "rendered late by a timer alone", want: 6, within: anyTime,
			body: `<script>add(1); setTimeout(() => add(5), 5000)</script>`},
		{name: "rendered by a silent countdown", want: 6, within: anyTime,
			body: `<script>
				add(1);
				let left = 5;
				const tick = setInterval(() => { if (!--left) { clearInterval(tick); add(5); } }, 1000);
			</script>`},
		{name: "rendered by a worker", want: 6, within: anyTime,
			body: `<script>add(1); new Worker('/worker.js').onmessage = () => add(5)</script>`},
		{name: "browser functions replaced by the page", want: 6, within: quick,
			body: `<script>
				const late = setTimeout;
				window.MutationObserver = class { observe() {} disconnect() {} };
				window.setTimeout = () => 0;
				window.performance.now = () => 0;
				add(1);
				late(() => add(5), 2000);
			</script>`},
		{name: "redirected by a script", want: 4, within: quick,
			body: `<script>setTimeout(() => { location.href = '/reader' }, 1500)</script>`},
		{name: "polling timers do not hold the page", want: 5, within: quick,
			body: `<script>add(5); (async () => { for (;;) await wait(200) })()</script>`},
		{name: "endless mutations", want: 6, within: 14 * time.Second, atMin: 10 * time.Second,
			body: `<p></p><script>
				add(1);
				setInterval(() => { document.querySelector('p').textContent = Math.random() }, 100);
				setTimeout(() => add(5), 5000);
			</script>`},
		{name: "endless requests", want: 5, within: 14 * time.Second, atMin: 10 * time.Second,
			body: `<script>add(5); setInterval(() => fetch('/slow/1ms'), 300)</script>`},
		{name: "websocket, whose pages could come at any time", want: 1, within: 14 * time.Second, atMin: 10 * time.Second,
			body: `<script>add(1); new WebSocket('ws://' + location.host)</script>`},
		{name: "nothing matches", body: `<img src="/1.png">`, want: 0, within: 15 * time.Second},
		{name: "first match after a long fetch", want: 5, within: anyTime,
			body: `<script>fetch('/slow/20s').then(() => add(5))</script>`},
	}

	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ts := newSlowSite(t, addImages+tt.body)
			timings := &PhaseTimings{}
			_, urls, results, cleanup, err := engine.ScrapeChapter(context.Background(),
				models.ScrapingChapterRequest{TargetURL: ts.URL}, models.WebsiteConfig{Selector: ".page"}, timings)
			if err != nil {
				t.Fatalf("ScrapeChapter: %v", err)
			}
			for range results {
			}
			cleanup()

			took := time.Duration(timings.PrepareMs+timings.ScrollMs) * time.Millisecond
			t.Logf("%d images in %v", len(urls), took)
			if len(urls) != tt.want {
				t.Errorf("got %d images, want %d", len(urls), tt.want)
			}
			if took > tt.within || took < tt.atMin {
				t.Errorf("waited %v, want between %v and %v", took, tt.atMin, tt.within)
			}
		})
	}
}

func TestScrapeBook_WaitsForTheChapterList(t *testing.T) {
	const script = `({title: 'x', chapters: [...document.querySelectorAll('.page')].map((_, i) => ({title: '' + i, url: '/', index: i}))})`
	tests := []struct {
		name   string
		body   string
		config models.WebsiteConfig
		want   int
		within time.Duration
	}{
		{name: "static", body: `<script>add(3)</script>`, want: 3, within: 4 * time.Second},
		{name: "after a fetch", want: 3, within: 5 * time.Second,
			body: `<script>fetch('/slow/2s').then(() => add(3))</script>`},
		{name: "after a timer that outlasts the first wait", want: 3, within: 8 * time.Second,
			body: `<script>setTimeout(() => add(3), 5000)</script>`},
		{name: "after the site's scripts", want: 5, within: 7 * time.Second,
			body: `<script>const open = async (n) => { await wait(800); await fetch('/slow/800ms'); add(n) }</script>`,
			config: models.WebsiteConfig{
				PreScript: `void open(2)`,
				PosScript: `void open(3)`,
			}},
	}

	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ts := newSlowSite(t, addImages+tt.body)
			start := time.Now()
			book, err := engine.ScrapeUpdateBook(context.Background(),
				models.ScrapingUpdateBookRequest{TargetURL: ts.URL, Script: script}, tt.config)
			took := time.Since(start)
			if err != nil {
				t.Fatalf("ScrapeUpdateBook: %v", err)
			}
			t.Logf("%d chapters in %v", book.Chapters.Len(), took)
			if book.Chapters.Len() != tt.want {
				t.Errorf("got %d chapters, want %d", book.Chapters.Len(), tt.want)
			}
			if took > tt.within {
				t.Errorf("took %v, want at most %v", took, tt.within)
			}
		})
	}
}

// Sites that need the interception refuse a second download of the image, so
// the one the page loads while it scrolls has to be used.
func TestScrapeCovers_UsesTheImagesOfThePage(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	var downloads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/cover.png" {
			if downloads.Add(1) > 1 {
				http.Error(w, "only once", http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.(http.Flusher).Flush()
			time.Sleep(700 * time.Millisecond)
			fmt.Fprint(w, "cover")
			return
		}
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, `<!DOCTYPE html><div style="height: 5000px"></div><img><script>
			new IntersectionObserver(([e]) => { if (e.isIntersecting) e.target.src = '/cover.png' })
				.observe(document.querySelector('img'));
		</script>`)
	}))
	defer ts.Close()

	req := models.ScrapingCoversRequest{TargetURL: ts.URL}
	req.Covers = append(req.Covers, models.CoverInfo{URL: ts.URL + "/cover.png"})
	if err := drain(engine.ScrapeCovers(context.Background(), req, models.WebsiteConfig{UseNetworkInterception: true})); err != nil {
		t.Errorf("cover not taken from the page: %v", err)
	}
}

// The downloads of a covers or images job may need a cookie that the page sets
// by script.
func TestScrapeCovers_WaitsForTheCookieOfThePage(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cover.png" {
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, `<script>setTimeout(() => { document.cookie = 'pass=1' }, 2500)</script>`)
			return
		}
		if _, err := r.Cookie("pass"); err != nil {
			t.Error("a cover was requested before the page set its cookie")
			http.Error(w, "no cookie", http.StatusForbidden)
			return
		}
		fmt.Fprint(w, "cover")
	}))
	defer ts.Close()

	req := models.ScrapingCoversRequest{TargetURL: ts.URL}
	req.Covers = append(req.Covers, models.CoverInfo{URL: ts.URL + "/cover.png"})
	if err := drain(engine.ScrapeCovers(context.Background(), req, models.WebsiteConfig{})); err != nil {
		t.Errorf("cover refused: %v", err)
	}
}
