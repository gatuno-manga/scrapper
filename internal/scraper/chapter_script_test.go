package scraper

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
)

const chapterPath = "/manga/one/chapter/7"

// The API answers the pages out of name order, so sorting them would show.
const chapterScript = `async ({ targetUrl }) => {
	const id = targetUrl.split('/').pop();
	const response = await fetch('%s/chapters/' + id, { credentials: 'include' });
	const { pages } = await response.json();
	return pages;
};`

// recordingServer keeps every request it answers.
type recordingServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []*http.Request
}

func newRecordingServer(t *testing.T, handler http.HandlerFunc) *recordingServer {
	t.Helper()
	s := &recordingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests = append(s.requests, r)
		s.mu.Unlock()
		handler(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *recordingServer) received(prefix string) []*http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matching []*http.Request
	for _, r := range s.requests {
		if strings.HasPrefix(r.URL.Path, prefix) {
			matching = append(matching, r)
		}
	}
	return matching
}

// newChapterAPI serves the API and the images, on another origin than the site
// and without CORS headers.
func newChapterAPI(t *testing.T) *recordingServer {
	var api *recordingServer
	api = newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/chapters/") {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"pages":["%[1]s/img/c.jpg","%[1]s/img/a.jpg","%[1]s/img/b.jpg"]}`, api.URL)
			return
		}
		fmt.Fprint(w, "bytes of "+r.URL.Path)
	})
	return api
}

func newChapterSite(t *testing.T) *recordingServer {
	return newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "<html></html>")
	})
}

func scrapeWithScript(t *testing.T, engine *Scraper, targetURL string, config models.WebsiteConfig) ([]string, map[int]string) {
	t.Helper()
	_, urls, results, cleanup, err := engine.ScrapeChapter(context.Background(),
		models.ScrapingChapterRequest{TargetURL: targetURL}, config, nil)
	if err != nil {
		t.Fatalf("ScrapeChapter: %v", err)
	}
	defer cleanup()
	images := map[int]string{}
	for r := range results {
		if r.Error != nil {
			t.Errorf("image %d: %v", r.Index, r.Error)
		}
		images[r.Index] = string(r.Data)
	}
	return urls, images
}

func TestScraper_ChapterExtractScript(t *testing.T) {
	engine := newTestEngine(newBrowserPoolOrSkip(t), "")

	t.Run("gets the images from the API, in its order, and never opens the page", func(t *testing.T) {
		site, api := newChapterSite(t), newChapterAPI(t)

		urls, images := scrapeWithScript(t, engine, site.URL+chapterPath, models.WebsiteConfig{
			// Neither is needed, nor may either be used.
			Selector:             "",
			PreScript:            "throw new Error('the page was opened')",
			ChapterExtractScript: fmt.Sprintf(chapterScript, api.URL),
		})

		want := []string{api.URL + "/img/c.jpg", api.URL + "/img/a.jpg", api.URL + "/img/b.jpg"}
		if !reflect.DeepEqual(urls, want) {
			t.Errorf("urls = %v, want %v", urls, want)
		}
		wantImages := map[int]string{0: "bytes of /img/c.jpg", 1: "bytes of /img/a.jpg", 2: "bytes of /img/b.jpg"}
		if !reflect.DeepEqual(images, wantImages) {
			t.Errorf("images = %v, want %v", images, wantImages)
		}
		if got := len(site.received("/")); got != 0 {
			t.Errorf("the site received %d requests, want none", got)
		}
		if got := len(api.received("/chapters/7")); got != 1 {
			t.Errorf("the API received %d requests for the chapter, want 1", got)
		}
		for _, r := range api.received("/img/") {
			if got := r.Referer(); got != site.URL+chapterPath {
				t.Errorf("%s: Referer = %q, want the chapter URL", r.URL.Path, got)
			}
		}
	})

	t.Run("lists the images without the waits of a page", func(t *testing.T) {
		site, api := newChapterSite(t), newChapterAPI(t)

		start := time.Now()
		_, _, results, cleanup, err := engine.ScrapeChapter(context.Background(),
			models.ScrapingChapterRequest{TargetURL: site.URL + chapterPath},
			models.WebsiteConfig{ChapterExtractScript: fmt.Sprintf(chapterScript, api.URL)}, nil)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("ScrapeChapter: %v", err)
		}
		drain(results, cleanup)

		if elapsed > 2*time.Second {
			t.Errorf("listing the images took %s, want at most 2s", elapsed)
		}
	})

	t.Run("calls the API as the site, with its headers and cookies", func(t *testing.T) {
		site, api := newChapterSite(t), newChapterAPI(t)

		scrapeWithScript(t, engine, site.URL+chapterPath, models.WebsiteConfig{
			ChapterExtractScript: fmt.Sprintf(chapterScript, api.URL),
			Headers:              map[string]string{"X-Api-Key": "key", "User-Agent": "site-agent", "Referer": "https://reader.example/"},
			Cookies:              []models.Cookie{{Name: "session", Value: "token", Domain: "127.0.0.1"}},
		})

		for _, prefix := range []string{"/chapters/", "/img/"} {
			requests := api.received(prefix)
			if len(requests) == 0 {
				t.Fatalf("no request for %s", prefix)
			}
			for _, r := range requests {
				got := []string{r.Header.Get("X-Api-Key"), r.UserAgent(), r.Referer(), r.Header.Get("Cookie")}
				want := []string{"key", "site-agent", "https://reader.example/", "session=token"}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("%s: key, agent, referer, cookie = %q, want %q", r.URL.Path, got, want)
				}
			}
		}
	})

	// The test must say what a chapter would do with the same script.
	t.Run("a test of the script runs it like a chapter", func(t *testing.T) {
		site, api := newChapterSite(t), newChapterAPI(t)

		got, err := engine.ExecuteTestScript(context.Background(), models.ScrapingTestRequest{
			TargetURL: site.URL + chapterPath,
			Script:    fmt.Sprintf(chapterScript, api.URL),
			Context:   models.TestContextPages,
			Headers:   map[string]string{"X-Api-Key": "key"},
		})
		if err != nil {
			t.Fatalf("ExecuteTestScript: %v", err)
		}

		want := []string{api.URL + "/img/c.jpg", api.URL + "/img/a.jpg", api.URL + "/img/b.jpg"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("result = %v, want %v", got, want)
		}
		if n := len(site.received("/")); n != 0 {
			t.Errorf("the site received %d requests, want none", n)
		}
		if key := api.received("/chapters/")[0].Header.Get("X-Api-Key"); key != "key" {
			t.Errorf("X-Api-Key = %q, want %q", key, "key")
		}
	})
}

// Chapters are processed one by one: a bad script has to fail its chapter, with
// the reason, and leave the browser free for the next one.
func TestScraper_ChapterExtractScriptErrors(t *testing.T) {
	pool := newBrowserPoolOrSkip(t)
	engine := newTestEngine(pool, "")
	engine.chapterScriptLimit = 2 * time.Second

	for name, tc := range map[string]struct{ script, want string }{
		"throws":              {`() => { throw new Error('chapter is locked') }`, "chapter is locked"},
		"not a list":          {`() => ({ pages: [] })`, "must return an array"},
		"returns nothing":     {`() => {}`, "must return an array"},
		"relative URL":        {`() => ['https://cdn.example.com/1.jpg', '/2.jpg']`, "index 1"},
		"item is not a URL":   {`() => [{ url: 'https://cdn.example.com/1.jpg' }]`, "index 0"},
		"other scheme":        {`() => ['data:image/png;base64,AAAA']`, "index 0"},
		"never settles":       {`() => new Promise(() => {})`, "did not finish in 2s"},
		"never stops running": {`() => { for (;;); }`, "did not finish in 2s"},
	} {
		t.Run(name, func(t *testing.T) {
			site := newChapterSite(t)

			failed := make(chan error, 1)
			go func() {
				_, _, _, cleanup, err := engine.ScrapeChapter(context.Background(),
					models.ScrapingChapterRequest{TargetURL: site.URL + chapterPath},
					models.WebsiteConfig{ChapterExtractScript: tc.script}, nil)
				cleanup()
				failed <- err
			}()

			select {
			case err := <-failed:
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("error = %v, want it to contain %q", err, tc.want)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the job is still blocked")
			}
			if used := len(pool.sem); used != 0 {
				t.Errorf("%d browser slots still taken, want 0", used)
			}
		})
	}
}
