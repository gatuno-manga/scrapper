package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/gatuno/scraper/internal/storage"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

var testConfig = config.Config{
	TopicChapterRequested:      "chapter.requested",
	TopicChapterPagesExtracted: "chapter.pages_extracted",
	TopicChapterCompleted:      "chapter.completed",
	TopicChapterFailed:         "chapter.failed",
	TopicCoversRequested:       "covers.requested",
	TopicCoversCompleted:       "covers.completed",
	TopicCoversFailed:          "covers.failed",
	TopicImagesRequested:       "images.requested",
	TopicImagesCompleted:       "images.completed",
	TopicImageProcessing:       "image.processing",
	TopicDLQ:                   "dlq",
	UploadConcurrency:          4,
	ChapterWorkers:             4,
	ShutdownGracePeriod:        time.Minute,
}

// fakeConsumer hands out its messages, numbering them as one partition does. It
// then cancels the context, which is what makes a handler return, or without
// cancel waits for the test to do it.
type fakeConsumer struct {
	messages []kafka.Message
	cancel   context.CancelFunc

	mu        sync.Mutex
	fetched   int
	committed int
	offsets   []int64 // of each commit
}

func (c *fakeConsumer) Fetch(ctx context.Context) (kafka.Message, error) {
	c.mu.Lock()
	next := c.fetched
	if next < len(c.messages) {
		c.fetched++
	}
	c.mu.Unlock()
	if next == len(c.messages) {
		if c.cancel != nil {
			c.cancel()
		}
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	msg := c.messages[next]
	if msg.Offset == 0 {
		msg.Offset = int64(next)
	}
	return msg, nil
}

func (c *fakeConsumer) Commit(_ context.Context, msg kafka.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.committed++
	c.offsets = append(c.offsets, msg.Offset)
	return nil
}

func (c *fakeConsumer) Close() error { return nil }

type published struct {
	topic     string
	key       string
	message   interface{}
	partition int
	headers   map[string][]byte
	value     []byte
}

type fakePublisher struct {
	mu     sync.Mutex
	events []published
}

func (p *fakePublisher) Publish(ctx context.Context, topic string, message interface{}) error {
	return p.PublishKeyed(ctx, topic, "", message)
}

func (p *fakePublisher) PublishKeyed(_ context.Context, topic, key string, message interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, published{topic: topic, key: key, message: message})
	return nil
}

func (p *fakePublisher) PublishToPartition(_ context.Context, topic string, partition int, headers map[string][]byte, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, published{topic: topic, partition: partition, headers: headers, value: value})
	return nil
}

func (p *fakePublisher) Close() error { return nil }

// topics leaves out the image processing requests, which are not the outcome
// of a job.
func (p *fakePublisher) topics() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	topics := []string{}
	for _, e := range p.events {
		if e.topic != testConfig.TopicImageProcessing {
			topics = append(topics, e.topic)
		}
	}
	return topics
}

func (p *fakePublisher) last() published { return p.events[len(p.events)-1] }

// fakeScraper returns one result per entry of outcomes: nil is an image, an
// error is a failed download.
type fakeScraper struct {
	outcomes []error

	mu       sync.Mutex
	calls    int
	cleanups int
	config   models.WebsiteConfig
}

func (s *fakeScraper) TryReserveDomain(context.Context, string, int) (func(), bool, error) {
	return func() {}, true, nil
}

func (s *fakeScraper) scrape(config models.WebsiteConfig) (<-chan scraper.ImageResult, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.config = config
	results := make(chan scraper.ImageResult, len(s.outcomes))
	for i, err := range s.outcomes {
		results <- scraper.ImageResult{Index: i, Data: []byte("image"), Error: err}
	}
	close(results)
	return results, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cleanups++
	}
}

func (s *fakeScraper) ScrapeChapter(_ context.Context, _ models.ScrapingChapterRequest, config models.WebsiteConfig, _ *scraper.PhaseTimings) (string, []string, <-chan scraper.ImageResult, func(), error) {
	results, cleanup := s.scrape(config)
	return "title", make([]string, len(s.outcomes)), results, cleanup, nil
}

func (s *fakeScraper) ScrapeCovers(_ context.Context, _ models.ScrapingCoversRequest, config models.WebsiteConfig) (<-chan scraper.ImageResult, func()) {
	return s.scrape(config)
}

func (s *fakeScraper) ScrapeImages(_ context.Context, _ models.ScrapingImagesRequest, config models.WebsiteConfig) (<-chan scraper.ImageResult, func()) {
	return s.scrape(config)
}

func newTestStorage(t *testing.T) *storage.S3Client {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(ts.Close)
	s3, err := storage.NewS3Client(strings.TrimPrefix(ts.URL, "http://"), "key", "secret", "us-east-1", false)
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	return s3
}

func newUnreachableRedis(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

type imageHandler func(context.Context, kafka.MessageConsumer, kafka.Publisher, imageScraper, *storage.S3Client, *redis.Client, config.Config)

func runImageHandler(t *testing.T, handler imageHandler, engine *fakeScraper, payload string) *fakePublisher {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &fakeConsumer{messages: []kafka.Message{{Value: []byte(payload)}}, cancel: cancel}
	producer := &fakePublisher{}

	handler(ctx, consumer, producer, engine, newTestStorage(t), newUnreachableRedis(t), testConfig)

	if consumer.committed != 1 {
		t.Errorf("commits = %d, want 1", consumer.committed)
	}
	if engine.cleanups != engine.calls {
		t.Errorf("cleanups = %d after %d scrapes", engine.cleanups, engine.calls)
	}
	return producer
}

func jobCount(topic, outcome string) string {
	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	prefix := fmt.Sprintf("scraper_jobs_total{outcome=%q,topic=%q} ", outcome, topic)
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if count, ok := strings.CutPrefix(line, prefix); ok {
			return count
		}
	}
	return "0"
}

func assertTopics(t *testing.T, producer *fakePublisher, want ...string) {
	t.Helper()
	if got := producer.topics(); !reflect.DeepEqual(got, want) {
		t.Fatalf("published to %v, want %v", got, want)
	}
}

var errDownload = errors.New("bad status: 404")

func TestChapterOutcome(t *testing.T) {
	tests := []struct {
		name          string
		found, failed int
		wantCode      string
		wantInMessage string
	}{
		{"nothing found", 0, 0, "NO_IMAGES", ""},
		{"one failure", 10, 1, "IMAGES_INCOMPLETE", "1 of 10"},
		{"complete", 10, 0, "", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, message := chapterOutcome(tt.found, tt.failed)

			if code != tt.wantCode {
				t.Errorf("code = %q, want %q", code, tt.wantCode)
			}
			if !strings.Contains(message, tt.wantInMessage) {
				t.Errorf("message = %q, want it to contain %q", message, tt.wantInMessage)
			}
		})
	}
}

// The API replaces the pages of a chapter with the ones of the completion
// event, so completing an incomplete chapter destroys pages it already had.
func TestHandleChapterRequests_OnlyCompletesWithEveryImage(t *testing.T) {
	const payload = `{"jobId":"job","chapterId":"chapter","websiteConfig":{},"uploadTarget":{"bucket":"processing"}}`
	tests := []struct {
		name       string
		outcomes   []error
		wantTopics []string
		wantError  string
		wantMetric string
	}{
		{"no images", nil, []string{"chapter.failed"}, "NO_IMAGES", "failed"},
		{"one failed", []error{nil, errDownload}, []string{"chapter.pages_extracted", "chapter.failed"}, "IMAGES_INCOMPLETE", "failed"},
		{"all stored", []error{nil, nil}, []string{"chapter.pages_extracted", "chapter.completed"}, "", "ok"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metrics.JobsTotal.Reset()

			producer := runImageHandler(t, handleChapterRequests, &fakeScraper{outcomes: tt.outcomes}, payload)

			assertTopics(t, producer, tt.wantTopics...)
			if event := producer.last(); event.key != "chapter" {
				t.Errorf("key = %q, want the chapter id", event.key)
			}
			if tt.wantError != "" {
				got := producer.last().message.(models.ScrapingChapterFailed)
				if got.Error != tt.wantError || got.JobID != "job" || got.ChapterID != "chapter" {
					t.Errorf("failed event = %+v, want error %s", got, tt.wantError)
				}
			}
			for _, outcome := range []string{"ok", "failed"} {
				want := "0"
				if outcome == tt.wantMetric {
					want = "1"
				}
				if got := jobCount("chapter.requested", outcome); got != want {
					t.Errorf("jobs %s = %s, want %s", outcome, got, want)
				}
			}
		})
	}
}

// failingPublisher loses every event, as when Kafka is down.
type failingPublisher struct{ fakePublisher }

func (p *failingPublisher) PublishKeyed(context.Context, string, string, interface{}) error {
	return errors.New("broker down")
}

// The API does not ask again for a chapter while its key exists. It deletes the
// key when the answer arrives, so without an answer the scraper has to.
func TestHandleChapterRequests_ReleasesOnlyUnansweredRequests(t *testing.T) {
	const key = "lock:scraping:chapter:chapter"
	const withConfig = `{"chapterId":"chapter","websiteConfig":{},"uploadTarget":{"bucket":"processing"}}`
	const withoutConfig = `{"chapterId":"chapter","websiteId":"unknown"}`
	tests := []struct {
		name        string
		payload     string
		producer    kafka.Publisher
		outcomes    []error
		wantPending bool
	}{
		{"completed", withConfig, &fakePublisher{}, []error{nil}, true},
		{"failed", withConfig, &fakePublisher{}, []error{errDownload}, true},
		{"answer lost", withConfig, &failingPublisher{}, []error{nil}, false},
		{"website config missing", withoutConfig, &fakePublisher{}, nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			if err := server.Set(key, "job"); err != nil {
				t.Fatal(err)
			}
			rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { rdb.Close() })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			consumer := &fakeConsumer{messages: []kafka.Message{{Value: []byte(tt.payload)}}, cancel: cancel}

			handleChapterRequests(ctx, consumer, tt.producer, &fakeScraper{outcomes: tt.outcomes}, newTestStorage(t), rdb, testConfig)

			if got := server.Exists(key); got != tt.wantPending {
				t.Errorf("request pending = %t, want %t", got, tt.wantPending)
			}
		})
	}
}

func TestHandleCoversRequests_FailsOnlyWhenNoCoverWasStored(t *testing.T) {
	const twoCovers = `{"jobId":"job","bookId":"book","images":[{"url":"a"},{"url":"b"}],"uploadTarget":{"bucket":"processing"}}`

	t.Run("none stored", func(t *testing.T) {
		producer := runImageHandler(t, handleCoversRequests, &fakeScraper{outcomes: []error{errDownload, errDownload}}, twoCovers)

		assertTopics(t, producer, "covers.failed")
		event := producer.last()
		got := event.message.(models.ScrapingCoversFailed)
		if event.key != "job" || got.JobID != "job" || got.BookID != "book" || got.Error != "SCRAPE_FAILED" {
			t.Errorf("event = %+v", event)
		}
		if !strings.Contains(got.Message, errDownload.Error()) {
			t.Errorf("message = %q, want the reason", got.Message)
		}
	})

	t.Run("some stored", func(t *testing.T) {
		producer := runImageHandler(t, handleCoversRequests, &fakeScraper{outcomes: []error{errDownload, nil}}, twoCovers)

		assertTopics(t, producer, "covers.completed")
		got := producer.last().message.(models.ScrapingCoversCompleted)
		if len(got.Results) != 1 || got.Results[0].OriginalURL != "b" {
			t.Errorf("results = %+v, want only the stored cover", got.Results)
		}
	})

	t.Run("none requested", func(t *testing.T) {
		producer := runImageHandler(t, handleCoversRequests, &fakeScraper{}, `{"jobId":"job","bookId":"book","images":[]}`)

		assertTopics(t, producer, "covers.completed")
	})
}

func TestScrapingCoversFailed_JSON(t *testing.T) {
	got, err := json.Marshal(models.ScrapingCoversFailed{JobID: "j", BookID: "b", Error: "e", Message: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"jobId":"j","bookId":"b","error":"e","message":"m"}`; string(got) != want {
		t.Errorf("payload = %s, want %s", got, want)
	}
}

// Without a failure event the API would leave the covers as processing forever.
func TestHandleCoversRequests_ReportsUnavailableConfig(t *testing.T) {
	engine := &fakeScraper{}

	producer := runImageHandler(t, handleCoversRequests, engine, `{"jobId":"job","bookId":"book","websiteId":"site","images":[{"url":"a"}]}`)

	assertTopics(t, producer, "dlq", "covers.failed")
	event := producer.last()
	got := event.message.(models.ScrapingCoversFailed)
	if event.key != "job" || got.BookID != "book" || got.Error != "CONFIG_UNAVAILABLE" {
		t.Errorf("event = %+v", event)
	}
	if engine.calls != 0 {
		t.Error("scraped without the config of the site")
	}
}

// The API names no website when the site of an image is not registered.
func TestHandlers_RequestWithoutWebsite(t *testing.T) {
	t.Run("covers", func(t *testing.T) {
		engine := &fakeScraper{outcomes: []error{nil}}
		producer := runImageHandler(t, handleCoversRequests, engine, `{"images":[{"url":"a"}],"uploadTarget":{"bucket":"processing"}}`)

		assertTopics(t, producer, "covers.completed")
		if !reflect.DeepEqual(engine.config, models.WebsiteConfig{}) {
			t.Errorf("config = %+v, want empty", engine.config)
		}
	})
	t.Run("images", func(t *testing.T) {
		engine := &fakeScraper{outcomes: []error{nil}}
		producer := runImageHandler(t, handleImagesRequests, engine, `{"imageUrls":["a"],"uploadTarget":{"bucket":"processing"}}`)

		assertTopics(t, producer, "images.completed")
		if !reflect.DeepEqual(engine.config, models.WebsiteConfig{}) {
			t.Errorf("config = %+v, want empty", engine.config)
		}
	})
	// A chapter cannot be read without the selectors of its site.
	t.Run("chapter", func(t *testing.T) {
		producer := runImageHandler(t, handleChapterRequests, &fakeScraper{}, `{"chapterId":"chapter"}`)

		assertTopics(t, producer, "dlq")
	})
}

func TestHandleImagesRequests_UnreadableWebsiteIsAnError(t *testing.T) {
	producer := runImageHandler(t, handleImagesRequests, &fakeScraper{}, `{"websiteId":"site","imageUrls":["a"]}`)

	assertTopics(t, producer, "dlq")
}

// The API uses source to choose between the chapter and the comment tables.
func TestHandleImagesRequests_EchoesSourceAndFormat(t *testing.T) {
	tests := []struct {
		name, fields, wantSource, wantFormat string
	}{
		{"comment", `"source":"COMMENT","format":"HTML",`, "COMMENT", "HTML"},
		{"chapter", `"source":"CHAPTER","format":"MARKDOWN",`, "CHAPTER", "MARKDOWN"},
		{"absent source", "", "CHAPTER", ""},
	}
	path := regexp.MustCompile(`^processing/[0-9a-f]{2}/[0-9a-f-]{36}\.jpg$`)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := `{"jobId":"job","entityId":"entity",` + tt.fields + `"imageUrls":["https://site/a.png"],"uploadTarget":{"bucket":"processing"}}`

			producer := runImageHandler(t, handleImagesRequests, &fakeScraper{outcomes: []error{nil}}, payload)

			got := producer.last().message.(models.ScrapingImagesCompleted)
			if got.Source != tt.wantSource || got.Format != tt.wantFormat || got.EntityID != "entity" {
				t.Errorf("event = %+v", got)
			}
			if stored := got.URLMap["https://site/a.png"]; !path.MatchString(stored) {
				t.Errorf("stored path = %q", stored)
			}
		})
	}
}
