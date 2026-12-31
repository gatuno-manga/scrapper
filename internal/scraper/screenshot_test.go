package scraper

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
)

func TestScraper_ScreenshotMode(t *testing.T) {
	red := color.RGBA{R: 255, A: 255}
	blue := color.RGBA{B: 255, A: 255}

	tests := []struct {
		name   string
		body   string
		want   []color.Color // nil where the capture must fail
		err    string        // part of the message of every failure
		width  int           // of every element, 200 when unset
		height int           // of every element, 1500 when unset
	}{
		{
			name: "captures each element in DOM order",
			// Taller than the 1080px viewport, as chapter pages usually are.
			body: `<canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas>`,
			want: []color.Color{red, blue},
		},
		{
			name: "keeps going when one element cannot be captured",
			body: `<canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#0f0" style="display:none"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas>`,
			want: []color.Color{red, nil, blue},
		},
		{
			// The scrolls that precede the capture jump to the middle and to the
			// bottom, so the second canvas is first seen when it is captured.
			name: "waits for an element drawn when it scrolls into view",
			body: `<canvas class="page" width="200" height="1500" data-color="#f00" data-lazy></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" data-lazy></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#f00" data-lazy></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" data-lazy></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#f00" data-lazy></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" data-lazy></canvas>`,
			want: []color.Color{red, blue, red, blue, red, blue},
		},
		{
			name: "waits for an image and reports a broken one",
			body: `<img class="page" width="200" height="1500" src="/slow.svg">
			       <img class="page" width="200" height="1500" src="/missing.svg">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>`,
			want: []color.Color{blue, nil, red},
		},
		{
			name: "checks the images inside the element, except hidden ones",
			body: `<div class="page"><img width="200" height="1500" src="/slow.svg"><img src="/missing.svg" style="display:none"><img src="/missing.svg" style="visibility:hidden; position:absolute">
			       <img src="/slow-missing.svg" style="display:none"><img src="/slow-missing.svg" style="visibility:hidden; position:absolute">
			       <img src="/blue.svg" loading="lazy" style="display:none"></div>
			       <div class="page"><img width="200" height="1500" src="/missing.svg"></div>
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>`,
			want: []color.Color{blue, nil, red},
		},
		{
			name: "waits for an image that gets its source late",
			body: `<img class="page" width="200" height="1500" data-late-src="/blue.svg">
			       <img class="page" width="200" height="1500">
			       <img class="page" width="200" height="1500" style="background:linear-gradient(#f00, #f00)">`,
			want: []color.Color{blue, nil, red},
		},
		{
			name: "captures the whole element inside a scroll container",
			body: `<div style="height:calc(100vh - 60px); overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas></div>`,
			want: []color.Color{red, blue, red},
		},
		{
			name: "captures the whole element inside a container that hides its overflow",
			body: `<div style="height:calc(100vh - 60px); overflow:hidden">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas></div>`,
			want: []color.Color{red, blue},
		},
		{
			name: "captures the whole element inside a container of part of the viewport",
			body: `<div style="height:80vh; overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas></div>`,
			want: []color.Color{red, blue},
		},
		{
			name: "captures the whole image that gets its size when it loads",
			body: `<div style="height:100vh; overflow:auto">
			       <img class="page" data-late-src="/blue.svg"></div>
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>`,
			want: []color.Color{blue, red},
		},
		{
			name: "loads every lazy tile of an element taller than the viewport",
			body: strings.Repeat(`<div class="page">`+
				strings.Repeat(`<img width="200" height="150" data-lazy-src="/blue.svg">`, 10)+`</div>`, 3),
			want: []color.Color{blue, blue, blue},
		},
		{
			name: "waits for an element wider than the viewport to be redrawn",
			body: `<canvas class="page" width="2400" height="1500" data-color="#f00" data-redraw></canvas>
			       <canvas class="page" width="2400" height="1500" data-color="#00f" data-redraw></canvas>`,
			want:  []color.Color{red, blue},
			width: 2400,
		},
		{
			name: "reports an element that its container always clips",
			body: `<div style="height:900px; overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas></div>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas>`,
			want: []color.Color{nil, blue},
			err:  "clipped by its container",
		},
		{
			name: "reports an element clipped by a container larger than the viewport",
			body: `<div style="height:1200px; overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas></div>
			       <div style="width:2000px; overflow:hidden">
			       <canvas class="page" width="2400" height="1500" data-color="#f00"></canvas></div>`,
			want: []color.Color{nil, nil},
			err:  "clipped by its container",
		},
		{
			name: "keeps the size of elements that grow with the viewport",
			body: `<canvas class="page" width="200" height="1500" data-color="#f00" data-redraw style="height:calc(100vh + 420px)"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" data-redraw style="height:calc(100vh + 420px)"></canvas>`,
			want: []color.Color{red, blue},
		},
		{
			name: "captures elements that grow with the viewport inside a container that does too",
			body: `<div style="height:calc(100vh - 60px); overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00" style="height:calc(100vh + 420px)"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" style="height:calc(100vh + 420px)"></canvas></div>`,
			want: []color.Color{red, blue},
		},
		{
			name: "captures elements that the page replaces when the viewport grows",
			body: `<div data-rebuild>
			       <img class="page" width="200" height="1500" src="/blue.svg">
			       <img class="page" width="200" height="1500" src="/blue.svg"></div>`,
			want: []color.Color{blue, blue},
		},
		{
			name: "waits for elements that the page replaces while it waits",
			body: `<div data-rebuild="700">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas></div>`,
			want: []color.Color{red, blue},
		},
		{
			name: "captures an element with a fractional size and position",
			body: `<canvas class="page" data-color="#f00"
			       style="position:absolute; top:2000.9px; width:200px; height:1499.2px"></canvas>`,
			want:   []color.Color{red},
			height: 1501, // rounded out to whole pixels
		},
		{
			name: "keeps the content in place when part of it grows with the viewport",
			body: `<div class="page"><div style="height:calc(100vh - 1080px)"></div>
			       <canvas width="200" height="1500" data-color="#00f"></canvas></div>`,
			want: []color.Color{blue},
		},
		{
			// Some scripts replace the observer to force lazy images to load.
			name: "gives up on a page whose IntersectionObserver never answers",
			body: `<script>window.IntersectionObserver = class { observe() {} disconnect() {} };</script>
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>`,
			want: []color.Color{nil},
			err:  "could not measure the element",
		},
		{
			name: "gives up on an image whose response never arrives",
			body: `<img class="page" width="200" height="1500" src="/stalled.svg">
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas>`,
			want: []color.Color{nil, blue},
			err:  "image still loading",
		},
		{
			name: "captures an element that the page keeps replacing",
			body: `<div data-rerender><canvas class="page" width="200" height="1500" data-color="#f00"></canvas></div>`,
			want: []color.Color{red},
		},
		{
			name: "waits for a container that follows the viewport late",
			body: `<div data-late-height style="overflow:auto">
			       <canvas class="page" width="200" height="1500" data-color="#f00"></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f"></canvas></div>`,
			want: []color.Color{red, blue},
		},
		{
			name: "loads an element before fixing a minimum height that grows with the viewport",
			body: `<div style="height:calc(100vh - 60px); overflow:auto">
			       <div class="page" style="min-height:calc(100vh + 420px)"><img data-late-src="/blue.svg"></div>
			       <canvas class="page" width="200" height="1500" data-color="#f00" style="height:auto; min-height:calc(100vh + 420px)"></canvas></div>`,
			want: []color.Color{blue, red},
		},
		{
			name: "waits again when loading makes the element outgrow the viewport",
			body: `<div class="page"><canvas width="200" height="1000" data-color="#00f" data-redraw></canvas><img data-late-src="/blue.svg?height=500"></div>`,
			want: []color.Color{blue},
		},
		{
			name: "waits for the fallback of an image that fails to load",
			body: `<img class="page" width="200" height="1500" src="/slow-missing.svg" onerror="this.onerror = null; this.src = '/blue.svg'">`,
			want: []color.Color{blue},
		},
		{
			name: "captures an image that fades in when it loads at full opacity",
			body: `<img class="page" width="200" height="1500" data-late-src="/blue.svg" onload="this.style.opacity = 1" style="opacity:0; transition:opacity 1s">`,
			want: []color.Color{blue},
		},
		{
			name: "waits for an image that shows only when it loads",
			body: `<div class="page" style="height:1500px"><img src="/slow.svg" onload="this.style.display = 'block'" style="display:none"></div>`,
			want: []color.Color{blue},
		},
		{
			name: "waits for an image that loads again from the same source",
			body: `<img class="page" width="200" height="1500" src="/flaky.svg" onerror="this.onerror = null; this.src = this.src">`,
			want: []color.Color{blue},
		},
		{
			name: "ignores a hidden broken SVG image",
			body: `<div class="page"><canvas width="200" height="1500" data-color="#00f"></canvas>
			       <svg style="visibility:hidden; position:absolute"><image width="20" height="20" href="/missing.svg"/></svg></div>`,
			want: []color.Color{blue},
		},
		{
			name: "reports broken images in shadow roots and SVG",
			body: `<div class="page"><template shadowrootmode="open"><img width="200" height="1500" src="/missing.svg"></template></div>
			       <svg class="page" width="200" height="1500"><image width="200" height="1500" href="/missing.svg"/></svg>
			       <svg class="page" width="200" height="1500"><image width="200" height="1500" href="/blue.svg"/></svg>`,
			want: []color.Color{nil, nil, blue},
		},
		{
			name: "waits for an element redrawn when the viewport grows",
			body: `<canvas class="page" width="200" height="1500" data-color="#f00" data-redraw></canvas>
			       <canvas class="page" width="200" height="1500" data-color="#00f" data-redraw></canvas>`,
			want: []color.Color{red, blue},
		},
	}

	pool, err := NewBrowserPool("", len(tests))
	if err != nil {
		t.Skipf("browser pool not available: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	engine := NewScraper(pool, 1024*1024, ratelimit.NewMemoryRateLimiter(), ratelimit.NewMemorySemaphore(len(tests)), nil)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var flakyRequests atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := r.URL.Path
				if path == "/flaky.svg" {
					path = "/slow-missing.svg"
					if flakyRequests.Add(1) > 1 {
						time.Sleep(2 * time.Second)
						path = "/blue.svg"
					}
				}
				switch path {
				case "/":
				case "/slow.svg", "/blue.svg":
					if path == "/slow.svg" {
						// Still loading when the capture reaches it, about 11s in.
						time.Sleep(14 * time.Second)
					}
					w.Header().Set("Content-Type", "image/svg+xml")
					fmt.Fprintf(w, `<svg xmlns="http://www.w3.org/2000/svg" width="200" height="%s"><rect width="200" height="1500" fill="#00f"/></svg>`,
						cmp.Or(r.FormValue("height"), "1500"))
					return
				case "/stalled.svg":
					select {
					case <-r.Context().Done():
					case <-time.After(45 * time.Second):
					}
					return
				case "/slow-missing.svg":
					time.Sleep(14 * time.Second)
					http.NotFound(w, r)
					return
				default:
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "text/html")
				fmt.Fprintf(w, `<html><style>canvas, img, svg { display: block; } div { width: 200px; }</style><body>%s<script>
					const draw = (c) => {
						const g = c.getContext('2d');
						g.fillStyle = c.dataset.color;
						g.fillRect(0, 0, c.width, c.height);
					};
					const seen = new IntersectionObserver((entries) => {
						for (const e of entries) {
							if (!e.isIntersecting) continue;
							if (e.target.dataset.lazySrc) e.target.src = e.target.dataset.lazySrc;
							else setTimeout(draw, 400, e.target);
						}
					});
					for (const c of document.querySelectorAll('canvas')) {
						'lazy' in c.dataset ? seen.observe(c) : draw(c);
						if ('redraw' in c.dataset) addEventListener('resize', () => {
							c.width = c.width;
							setTimeout(draw, 150, c);
						});
					}
					for (const e of document.querySelectorAll('[data-rebuild]')) {
						const html = e.innerHTML;
						const rebuild = () => {
							e.innerHTML = html;
							e.querySelectorAll('canvas').forEach(c => setTimeout(draw, 500, c));
						};
						addEventListener('resize', () => {
							e.dataset.rebuild ? setTimeout(rebuild, e.dataset.rebuild) : rebuild();
						});
					}
					for (const e of document.querySelectorAll('[data-rerender]')) {
						const html = e.innerHTML;
						setInterval(() => {
							e.innerHTML = html;
							e.querySelectorAll('canvas').forEach(draw);
						}, 300);
					}
					for (const e of document.querySelectorAll('[data-late-height]')) {
						const follow = () => { e.style.height = innerHeight - 60 + 'px'; };
						let timer;
						follow();
						addEventListener('resize', () => {
							clearTimeout(timer);
							timer = setTimeout(follow, 150);
						});
					}
					document.querySelectorAll('[data-lazy-src]').forEach(img => seen.observe(img));
					for (const img of document.querySelectorAll('[data-late-src]')) {
						setTimeout(() => { img.src = img.dataset.lateSrc; }, 14000);
					}
				</script></body></html>`, tt.body)
			}))
			defer ts.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			_, urls, results, cleanup, err := engine.ScrapeChapter(ctx,
				models.ScrapingChapterRequest{TargetURL: ts.URL},
				models.WebsiteConfig{UseScreenshotMode: true, Selector: ".page"}, nil)
			if err != nil {
				t.Fatalf("ScrapeChapter: %v", err)
			}
			defer cleanup()

			// The chapter handler reads imageUrls[r.Index] for every result.
			if len(urls) != len(tt.want) {
				t.Fatalf("got %d image URLs, want %d", len(urls), len(tt.want))
			}

			got := map[int]ImageResult{}
			start := time.Now()
			for r := range results {
				got[r.Index] = r
			}
			// Playwright would wait 30s for a single hidden element.
			if elapsed := time.Since(start); elapsed > 20*time.Second {
				t.Errorf("captures took %v, want one failure to cost about 10s", elapsed)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got results for %d elements, want %d", len(got), len(tt.want))
			}

			for i, want := range tt.want {
				if want == nil {
					if got[i].Error == nil {
						t.Errorf("element %d: got no error, want one", i)
					} else if !strings.Contains(got[i].Error.Error(), tt.err) {
						t.Errorf("element %d: got error %q, want %q", i, got[i].Error, tt.err)
					}
					continue
				}
				if got[i].Error != nil {
					t.Errorf("element %d: %v", i, got[i].Error)
					continue
				}
				img, _, err := image.Decode(bytes.NewReader(got[i].Data))
				if err != nil {
					t.Errorf("element %d: decode: %v", i, err)
					continue
				}
				if size, want := img.Bounds().Size(), image.Pt(cmp.Or(tt.width, 200), cmp.Or(tt.height, 1500)); size != want {
					t.Errorf("element %d: got size %v, want %v", i, size, want)
				}
				for _, y := range []int{10, 750, 1490} {
					if c := color.RGBAModel.Convert(img.At(100, y)); c != want {
						t.Errorf("element %d: got color %v at row %d, want %v", i, c, y, want)
					}
				}
			}
		})
	}
}

// Browserless drives every page with its own puppeteer, which shrinks the
// viewport of the Playwright context.
func TestScreenshotMode_ViewportWinsOverAnotherCDPClient(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	bCtx, err := pool.NewContextWithOpts(context.Background(), defaultContextOptions())
	if err != nil {
		t.Fatalf("NewContextWithOpts: %v", err)
	}
	defer pool.Release(bCtx)
	page, err := bCtx.NewPage()
	if err != nil {
		t.Fatalf("NewPage: %v", err)
	}
	other, err := bCtx.NewCDPSession(page)
	if err != nil {
		t.Fatalf("NewCDPSession: %v", err)
	}
	if _, err := other.Send("Emulation.setDeviceMetricsOverride", map[string]any{
		"width": 800, "height": 600, "deviceScaleFactor": 1, "mobile": false,
	}); err != nil {
		t.Fatalf("override: %v", err)
	}
	const size = "innerWidth + 'x' + innerHeight"
	if got, _ := page.Evaluate(size); got != "800x600" {
		t.Fatalf("viewport before = %v, want 800x600", got)
	}

	if err := applyViewport(page); err != nil {
		t.Fatalf("applyViewport: %v", err)
	}

	if got, _ := page.Evaluate(size); got != "1920x1080" {
		t.Errorf("viewport = %v, want 1920x1080", got)
	}
}

func startCanvasCaptures(t *testing.T, ctx context.Context, count int) (<-chan ImageResult, func()) {
	t.Helper()
	pool := newBrowserPoolOrSkip(t)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, strings.Repeat(`<canvas class="page" width="200" height="1500"></canvas>`, count))
	}))
	t.Cleanup(ts.Close)

	_, _, results, cleanup, err := newTestEngine(pool, "").ScrapeChapter(ctx,
		models.ScrapingChapterRequest{TargetURL: ts.URL},
		models.WebsiteConfig{UseScreenshotMode: true, Selector: ".page"}, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	return results, cleanup
}

// A closed page, such as after a lost browser, must not cost every remaining
// element its whole time limit.
func TestScreenshotMode_ClosedPageFailsFast(t *testing.T) {
	results, cleanup := startCanvasCaptures(t, context.Background(), 3)
	cleanup()

	start := time.Now()
	for r := range results {
		if r.Error == nil {
			t.Errorf("element %d: got no error, want one", r.Index)
		}
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("captures took %v after the page closed", elapsed)
	}
}

// A shutdown must not wait for the rest of a long chapter.
func TestScreenshotMode_StopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results, cleanup := startCanvasCaptures(t, ctx, 3)
	defer cleanup()

	if first := <-results; first.Error != nil {
		t.Fatalf("element 0: %v", first.Error)
	}
	cancel()

	var last ImageResult
	for r := range results {
		last = r
	}
	if last.Index != 2 || !errors.Is(last.Error, context.Canceled) {
		t.Errorf("last result: element %d with error %v, want element 2 canceled", last.Index, last.Error)
	}
}
