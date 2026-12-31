package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/gatuno/scraper/internal/storage"
)

// fakeS3 stores what is uploaded to it. put runs before each object is stored
// and may fail the upload with a status.
type fakeS3 struct {
	put func(body string) int

	mu         sync.Mutex
	objects    map[string]string
	uploaded   []string
	running    int
	maxRunning int
}

func (f *fakeS3) client(t *testing.T) *storage.S3Client {
	t.Helper()
	f.objects = map[string]string{}
	ts := httptest.NewServer(f)
	t.Cleanup(ts.Close)
	s3, err := storage.NewS3Client(strings.TrimPrefix(ts.URL, "http://"), "key", "secret", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	return s3
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		return
	}
	raw, _ := io.ReadAll(r.Body)
	// The client signs the body in chunks: "<size>;chunk-signature=...\r\n<data>\r\n".
	body := strings.Split(string(raw), "\r\n")[1]

	f.mu.Lock()
	f.running++
	f.maxRunning = max(f.maxRunning, f.running)
	f.mu.Unlock()

	status := http.StatusOK
	if f.put != nil {
		status = f.put(body)
	}

	f.mu.Lock()
	f.running--
	if status == http.StatusOK {
		f.objects[strings.TrimPrefix(r.URL.Path, "/")] = body
		f.uploaded = append(f.uploaded, body)
	}
	f.mu.Unlock()
	w.WriteHeader(status)
}

func slowUpload(string) int {
	time.Sleep(50 * time.Millisecond)
	return http.StatusOK
}

// pageScraper downloads pages images, each one with its index as content. The
// last download takes lastDelay.
type pageScraper struct {
	fakeScraper
	pages     int
	lastDelay time.Duration
}

func (s *pageScraper) results() <-chan scraper.ImageResult {
	results := make(chan scraper.ImageResult, s.pages)
	go func() {
		defer close(results)
		for i := range s.pages {
			if i == s.pages-1 {
				time.Sleep(s.lastDelay)
			}
			results <- scraper.ImageResult{Index: i, Data: []byte(page(i))}
		}
	}()
	return results
}

func page(i int) string { return fmt.Sprintf("page-%d", i) }

func (s *pageScraper) ScrapeChapter(context.Context, models.ScrapingChapterRequest, models.WebsiteConfig, *scraper.PhaseTimings) (string, []string, <-chan scraper.ImageResult, func(), error) {
	urls := make([]string, s.pages)
	for i := range urls {
		urls[i] = "https://site/" + page(i)
	}
	return "title", urls, s.results(), func() {}, nil
}

func (s *pageScraper) ScrapeCovers(context.Context, models.ScrapingCoversRequest, models.WebsiteConfig) (<-chan scraper.ImageResult, func()) {
	return s.results(), func() {}
}

func (s *pageScraper) ScrapeImages(context.Context, models.ScrapingImagesRequest, models.WebsiteConfig) (<-chan scraper.ImageResult, func()) {
	return s.results(), func() {}
}

// slowPublisher delays only the image processing requests.
type slowPublisher struct {
	fakePublisher
	delay time.Duration
}

func (p *slowPublisher) Publish(ctx context.Context, topic string, message interface{}) error {
	if topic == testConfig.TopicImageProcessing {
		time.Sleep(p.delay)
	}
	return p.fakePublisher.Publish(ctx, topic, message)
}

func runUploads(t *testing.T, handler imageHandler, engine imageScraper, producer kafka.Publisher, s3 *fakeS3, concurrency int, payload string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := testConfig
	cfg.UploadConcurrency = concurrency
	consumer := &fakeConsumer{messages: []kafka.Message{{Value: []byte(payload)}}, cancel: cancel}
	handler(ctx, consumer, producer, engine, s3.client(t), newUnreachableRedis(t), cfg)
}

// captureLogs returns a function that finds the attributes of a logged event.
func captureLogs(t *testing.T) func(event string) map[string]any {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return func(event string) map[string]any {
		t.Helper()
		for _, line := range strings.Split(buf.String(), "\n") {
			var attrs map[string]any
			if json.Unmarshal([]byte(line), &attrs) == nil && attrs["msg"] == event {
				return attrs
			}
		}
		t.Fatalf("no %s in the logs:\n%s", event, buf.String())
		return nil
	}
}

const chapterPayload = `{"jobId":"job","chapterId":"chapter","websiteConfig":{},"uploadTarget":{"bucket":"processing"}}`

func assertPagesInOrder(t *testing.T, s3 *fakeS3, completed models.ScrapingChapterCompleted, pages int) {
	t.Helper()
	if len(completed.Images) != pages {
		t.Fatalf("completed with %d images, want %d", len(completed.Images), pages)
	}
	for i, image := range completed.Images {
		if want := "https://site/" + page(i); image.OriginalURL != want {
			t.Errorf("image %d = %s, want %s", i, image.OriginalURL, want)
		}
		if got := s3.objects[image.Path]; got != page(i) {
			t.Errorf("the path of image %d holds %q", i, got)
		}
	}
}

func TestHandleChapterRequests_ParallelUpload(t *testing.T) {
	logged := captureLogs(t)
	// The first page is the last of its batch, so completion order is not page order.
	s3 := &fakeS3{put: func(body string) int {
		if body == page(0) {
			time.Sleep(20 * time.Millisecond)
		}
		return slowUpload(body)
	}}
	producer := &fakePublisher{}

	runUploads(t, handleChapterRequests, &pageScraper{pages: 8}, producer, s3, 4, chapterPayload)

	assertPagesInOrder(t, s3, producer.last().message.(models.ScrapingChapterCompleted), 8)
	if s3.maxRunning != 4 {
		t.Errorf("%d simultaneous uploads, want 4", s3.maxRunning)
	}
	if got := logged("chapter.completed")["upload_ms"].(float64); got < 100 || got >= 200 {
		t.Errorf("upload_ms = %v, want two batches of 50 ms and not the 400 ms of a serial upload", got)
	}
}

func TestHandleChapterRequests_ConcurrencyOneUploadsInSeries(t *testing.T) {
	s3 := &fakeS3{put: func(string) int {
		time.Sleep(5 * time.Millisecond)
		return http.StatusOK
	}}
	producer := &fakePublisher{}

	runUploads(t, handleChapterRequests, &pageScraper{pages: 4}, producer, s3, 1, chapterPayload)

	assertPagesInOrder(t, s3, producer.last().message.(models.ScrapingChapterCompleted), 4)
	if s3.maxRunning != 1 {
		t.Errorf("%d simultaneous uploads, want 1", s3.maxRunning)
	}
	if want := []string{page(0), page(1), page(2), page(3)}; !reflect.DeepEqual(s3.uploaded, want) {
		t.Errorf("uploaded %v, want the order of the downloads", s3.uploaded)
	}
}

func TestHandleChapterRequests_OneFailedParallelUploadFailsTheChapter(t *testing.T) {
	logged := captureLogs(t)
	s3 := &fakeS3{put: func(body string) int {
		if body == page(3) {
			return http.StatusForbidden
		}
		return slowUpload(body)
	}}
	producer := &fakePublisher{}

	runUploads(t, handleChapterRequests, &pageScraper{pages: 8}, producer, s3, 4, chapterPayload)

	assertTopics(t, producer, "chapter.pages_extracted", "chapter.failed")
	if got := producer.last().message.(models.ScrapingChapterFailed); got.Error != "IMAGES_INCOMPLETE" {
		t.Errorf("error = %s, want IMAGES_INCOMPLETE", got.Error)
	}
	event := logged("chapter.failed")
	if event["images_failed"] != 1.0 || event["images_ok"] != 7.0 {
		t.Errorf("images_failed = %v and images_ok = %v, want 1 and 7", event["images_failed"], event["images_ok"])
	}
}

// Phases overlap, and a slow one must not show up in the figure of another.
func TestHandleChapterRequests_MeasuresEachPhaseOnItsOwn(t *testing.T) {
	const pages = 8
	tests := []struct {
		name     string
		s3       *fakeS3
		engine   *pageScraper
		producer *slowPublisher
		slow     string
	}{
		{"slow uploads", &fakeS3{put: slowUpload}, &pageScraper{pages: pages}, &slowPublisher{}, "upload_ms"},
		{"slow publishes", &fakeS3{}, &pageScraper{pages: pages}, &slowPublisher{delay: 50 * time.Millisecond}, "publish_ms"},
		{"slow download", &fakeS3{}, &pageScraper{pages: pages, lastDelay: 100 * time.Millisecond}, &slowPublisher{}, "download_ms"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logged := captureLogs(t)

			runUploads(t, handleChapterRequests, tt.engine, tt.producer, tt.s3, 4, chapterPayload)

			event := logged("chapter.completed")
			for _, phase := range []string{"download_ms", "upload_ms", "publish_ms"} {
				got := event[phase].(float64)
				if phase == tt.slow && (got < 100 || got > event["duration_ms"].(float64)) {
					t.Errorf("%s = %v, want at least 100 and at most duration_ms = %v", phase, got, event["duration_ms"])
				}
				if phase != tt.slow && (got < 0 || got >= 80) {
					t.Errorf("%s = %v, but only %s is slow", phase, got, tt.slow)
				}
			}
		})
	}
}

// signalingPublisher holds the image processing request until released.
type signalingPublisher struct {
	fakePublisher
	publishing chan struct{}
	release    chan struct{}
}

func (p *signalingPublisher) Publish(context.Context, string, interface{}) error {
	p.publishing <- struct{}{}
	<-p.release
	return nil
}

// Kafka can take a second to answer, and an image can have several megabytes.
func TestUploadStage_ReleasesTheImageBeforePublishing(t *testing.T) {
	producer := &signalingPublisher{publishing: make(chan struct{}), release: make(chan struct{})}
	s3 := &fakeS3{}
	stage := uploadStage{s3: s3.client(t), producer: producer, cfg: testConfig, target: models.UploadTarget{Bucket: "processing"}, kind: "image"}
	collected := make(chan struct{})
	results := make(chan scraper.ImageResult, 1)
	func() {
		data := make([]byte, 1<<20)
		runtime.AddCleanup(&data[0], func(done chan struct{}) { close(done) }, collected)
		results <- scraper.ImageResult{Data: data}
	}()
	close(results)

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		stage.run(context.Background(), results)
	}()
	<-producer.publishing
	defer func() {
		close(producer.release)
		<-finished
	}()

	deadline := time.After(5 * time.Second)
	for {
		runtime.GC()
		select {
		case <-collected:
			return
		case <-deadline:
			t.Fatal("the image is still in memory while its request is published")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestHandleCoversRequests_ParallelUploadKeepsEachCoverWithItsURL(t *testing.T) {
	s3 := &fakeS3{put: slowUpload}
	producer := &fakePublisher{}
	const payload = `{"jobId":"job","bookId":"book","widths":[100,200],"images":[{"url":"page-0"},{"url":"page-1"},{"url":"page-2"},{"url":"page-3"}],"uploadTarget":{"bucket":"processing"}}`

	runUploads(t, handleCoversRequests, &pageScraper{pages: 4}, producer, s3, 4, payload)

	if s3.maxRunning < 2 {
		t.Error("the uploads ran in series")
	}
	completed := producer.last().message.(models.ScrapingCoversCompleted)
	if len(completed.Results) != 4 {
		t.Fatalf("results = %+v, want 4", completed.Results)
	}
	for _, cover := range completed.Results {
		if got := s3.objects[cover.Path]; got != cover.OriginalURL {
			t.Errorf("the path of %s holds %q", cover.OriginalURL, got)
		}
	}
	requests := 0
	for _, e := range producer.events {
		request, ok := e.message.(models.ImageProcessingRequested)
		if !ok {
			continue
		}
		requests++
		if got := s3.objects[request.RawPath]; got != request.OriginalURL {
			t.Errorf("the processing request of %s has the path of %q", request.OriginalURL, got)
		}
		if !reflect.DeepEqual(request.Widths, []int{100, 200}) {
			t.Errorf("widths = %v", request.Widths)
		}
	}
	if requests != 4 {
		t.Errorf("%d processing requests, want 4", requests)
	}
}

func TestHandleImagesRequests_ParallelUploadKeepsEachImageWithItsURL(t *testing.T) {
	s3 := &fakeS3{put: func(body string) int {
		if body == page(1) {
			return http.StatusForbidden
		}
		return slowUpload(body)
	}}
	producer := &fakePublisher{}
	const payload = `{"jobId":"job","imageUrls":["page-0","page-1","page-2","page-3"],"uploadTarget":{"bucket":"processing"}}`

	runUploads(t, handleImagesRequests, &pageScraper{pages: 4}, producer, s3, 4, payload)

	if s3.maxRunning < 2 {
		t.Error("the uploads ran in series")
	}
	stored := map[string]string{}
	for url, path := range producer.last().message.(models.ScrapingImagesCompleted).URLMap {
		stored[url] = s3.objects[path]
	}
	if want := map[string]string{page(0): page(0), page(2): page(2), page(3): page(3)}; !reflect.DeepEqual(stored, want) {
		t.Errorf("stored = %v, want %v", stored, want)
	}
}
