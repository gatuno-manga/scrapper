package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/redis/go-redis/v9"
)

// siteScraper scrapes one image per chapter, after the chapter function returns.
type siteScraper struct {
	fakeScraper
	slots   *ratelimit.MemorySemaphore
	chapter func(ctx context.Context, id string) error

	mu        sync.Mutex
	started   []string
	active    map[string]int
	maxActive map[string]int
}

func newSiteScraper(chapter func(ctx context.Context, id string) error) *siteScraper {
	return &siteScraper{
		fakeScraper: fakeScraper{outcomes: []error{nil}},
		slots:       ratelimit.NewMemorySemaphore(2),
		chapter:     chapter,
		active:      map[string]int{},
		maxActive:   map[string]int{},
	}
}

func (s *siteScraper) TryReserveDomain(ctx context.Context, targetURL string, limit int) (func(), bool, error) {
	return s.slots.TryAcquire(ctx, scraper.DomainOf(targetURL), limit)
}

func (s *siteScraper) ScrapeChapter(ctx context.Context, req models.ScrapingChapterRequest, config models.WebsiteConfig, timings *scraper.PhaseTimings) (string, []string, <-chan scraper.ImageResult, func(), error) {
	domain := scraper.DomainOf(req.TargetURL)
	s.mu.Lock()
	s.started = append(s.started, req.ChapterID)
	s.active[domain]++
	s.maxActive[domain] = max(s.maxActive[domain], s.active[domain])
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.active[domain]--
		s.mu.Unlock()
	}()

	if err := s.chapter(ctx, req.ChapterID); err != nil {
		return "", nil, nil, func() {}, err
	}
	return s.fakeScraper.ScrapeChapter(ctx, req, config, timings)
}

func (s *siteScraper) startedChapters() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.started)
}

func chapterMessage(domain, id string, limit int) kafka.Message {
	return kafka.Message{Value: fmt.Appendf(nil,
		`{"chapterId":%q,"targetUrl":"https://%s/%s","websiteConfig":{"concurrencyLimit":%d},"uploadTarget":{"bucket":"processing"}}`,
		id, domain, id, limit)}
}

// startChapterHandler runs the handler until stop is called, which waits for it
// to return.
func startChapterHandler(t *testing.T, engine imageScraper, rdb *redis.Client, cfg config.Config, messages ...kafka.Message) (consumer *fakeConsumer, producer *fakePublisher, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	consumer = &fakeConsumer{messages: messages}
	producer = &fakePublisher{}
	s3 := newTestStorage(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handleChapterRequests(ctx, consumer, producer, engine, s3, rdb, cfg)
	}()
	stop = func() {
		t.Helper()
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the handler did not return")
		}
	}
	t.Cleanup(cancel)
	return consumer, producer, stop
}

func (p *fakePublisher) keys(topic string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys := []string{}
	for _, e := range p.events {
		if e.topic == topic {
			keys = append(keys, e.key)
		}
	}
	slices.Sort(keys)
	return keys
}

func (c *fakeConsumer) state() (fetched int, offsets []int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fetched, slices.Clone(c.offsets)
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func assertKeys(t *testing.T, producer *fakePublisher, topic string, want ...string) {
	t.Helper()
	if got := producer.keys(topic); !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", topic, got, want)
	}
}

func TestHandleChapterRequests_ParallelDomains(t *testing.T) {
	var both sync.WaitGroup
	both.Add(2)
	engine := newSiteScraper(func(context.Context, string) error {
		both.Done()
		both.Wait()
		return nil
	})

	_, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), testConfig,
		chapterMessage("a.test", "a", 1), chapterMessage("b.test", "b", 1))

	eventually(t, "both chapters at once", func() bool {
		return len(producer.keys(testConfig.TopicChapterCompleted)) == 2
	})
	stop()
}

func TestHandleChapterRequests_ParallelRespectsTheLimitOfTheSite(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	server.Set("website:config:site", `{"concurrencyLimit":3}`)
	stored := kafka.Message{Value: []byte(`{"chapterId":"c","targetUrl":"https://a.test/c","websiteId":"site","uploadTarget":{"bucket":"processing"}}`)}

	tests := []struct {
		name    string
		message kafka.Message
		want    int
	}{
		{"one at a time", chapterMessage("a.test", "c", 1), 1},
		{"default", chapterMessage("a.test", "c", 0), 2},
		{"config in redis", stored, 3},
		{"above the workers", chapterMessage("a.test", "c", 9), 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := newSiteScraper(func(context.Context, string) error {
				time.Sleep(30 * time.Millisecond)
				return nil
			})

			_, producer, stop := startChapterHandler(t, engine, rdb, testConfig, slices.Repeat([]kafka.Message{tt.message}, 6)...)

			eventually(t, "every chapter", func() bool { return len(producer.keys(testConfig.TopicChapterCompleted)) == 6 })
			stop()
			if got := engine.maxActive["a.test"]; got != tt.want {
				t.Errorf("chapters at once = %d, want %d", got, tt.want)
			}
		})
	}
}

// A site with a long queue must not take the workers it cannot use.
func TestHandleChapterRequests_ParallelSiteOvertakesALongQueue(t *testing.T) {
	releaseA := make(chan struct{})
	engine := newSiteScraper(func(_ context.Context, id string) error {
		if id != "b" {
			<-releaseA
		}
		return nil
	})
	messages := []kafka.Message{}
	for i := range 40 {
		messages = append(messages, chapterMessage("a.test", fmt.Sprintf("a%d", i), 2))
	}
	messages = append(messages, chapterMessage("b.test", "b", 1))

	consumer, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), testConfig, messages...)

	eventually(t, "chapter of the second site", func() bool {
		return slices.Equal(producer.keys(testConfig.TopicChapterCompleted), []string{"b"})
	})
	if _, offsets := consumer.state(); len(offsets) != 0 {
		t.Errorf("committed %v before the older chapters ended", offsets)
	}
	close(releaseA)
	eventually(t, "last commit", func() bool {
		_, offsets := consumer.state()
		return slices.Contains(offsets, 40)
	})
	stop()
	if _, offsets := consumer.state(); !slices.IsSorted(offsets) {
		t.Errorf("commits went back: %v", offsets)
	}
}

// The slots are shared with the other handlers and replicas, which can fill a
// domain that has no chapter running here.
func TestHandleChapterRequests_ParallelSkipsADomainFilledElsewhere(t *testing.T) {
	engine := newSiteScraper(func(context.Context, string) error { return nil })
	release, _, _ := engine.slots.TryAcquire(context.Background(), "a.test", 1)
	cfg := testConfig
	cfg.ChapterWorkers = 1

	_, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), cfg,
		chapterMessage("a.test", "a", 1), chapterMessage("b.test", "b", 1))

	eventually(t, "chapter of the free domain", func() bool {
		return slices.Equal(producer.keys(cfg.TopicChapterCompleted), []string{"b"})
	})
	release()
	eventually(t, "chapter of the freed domain", func() bool {
		return slices.Equal(producer.keys(cfg.TopicChapterCompleted), []string{"a", "b"})
	})
	stop()
}

func TestHandleChapterRequests_ParallelFailureSparesTheOthers(t *testing.T) {
	releaseOldest := make(chan struct{})
	engine := newSiteScraper(func(_ context.Context, id string) error {
		switch id {
		case "oldest":
			<-releaseOldest
		case "broken":
			return errors.New("navigation failed")
		}
		return nil
	})

	consumer, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), testConfig,
		chapterMessage("a.test", "oldest", 0), chapterMessage("b.test", "broken", 0),
		kafka.Message{Value: []byte("not json")}, chapterMessage("c.test", "newest", 0))

	eventually(t, "the chapters after the oldest", func() bool {
		return len(producer.keys(testConfig.TopicChapterCompleted)) == 1 && len(producer.keys(testConfig.TopicChapterFailed)) == 1
	})
	// Committing any of them would lose the oldest one in a crash.
	if _, offsets := consumer.state(); len(offsets) != 0 {
		t.Errorf("committed %v while the oldest chapter runs", offsets)
	}
	close(releaseOldest)
	eventually(t, "commit of the whole batch", func() bool {
		_, offsets := consumer.state()
		return slices.Contains(offsets, 3)
	})
	stop()
	assertKeys(t, producer, testConfig.TopicChapterCompleted, "newest", "oldest")
	assertKeys(t, producer, testConfig.TopicChapterFailed, "broken")
	assertKeys(t, producer, testConfig.TopicDLQ, "")
}

// Everything read after the last commit runs again after a crash.
func TestHandleChapterRequests_ParallelReadAheadIsBounded(t *testing.T) {
	release := make(chan struct{})
	engine := newSiteScraper(func(_ context.Context, id string) error {
		if id == "stuck" {
			<-release
		}
		return nil
	})
	window := chapterReadAhead
	messages := []kafka.Message{chapterMessage("a.test", "stuck", 1)}
	messages = append(messages, slices.Repeat([]kafka.Message{chapterMessage("b.test", "b", 0)}, 2*window)...)

	consumer, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), testConfig, messages...)

	eventually(t, "every chapter of the window", func() bool {
		return len(producer.keys(testConfig.TopicChapterCompleted)) == window-1
	})
	time.Sleep(50 * time.Millisecond)
	if fetched, _ := consumer.state(); fetched != window {
		t.Errorf("read %d messages with none committed, want %d", fetched, window)
	}
	close(release)
	eventually(t, "the rest", func() bool {
		return len(producer.keys(testConfig.TopicChapterCompleted)) == len(messages)
	})
	stop()
}

func TestHandleChapterRequests_ParallelIgnoresARedeliveredMessage(t *testing.T) {
	release := make(chan struct{})
	engine := newSiteScraper(func(_ context.Context, id string) error {
		if id == "a" {
			<-release
		}
		return nil
	})
	first, second := chapterMessage("a.test", "a", 0), chapterMessage("b.test", "b", 0)
	first.Offset, second.Offset = 7, 8

	consumer, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), testConfig, first, second, first, second)

	eventually(t, "every message read", func() bool {
		fetched, _ := consumer.state()
		return fetched == 4 && len(producer.keys(testConfig.TopicChapterCompleted)) == 1
	})
	close(release)
	eventually(t, "last commit", func() bool {
		_, offsets := consumer.state()
		return slices.Contains(offsets, 8)
	})
	stop()
	assertKeys(t, producer, testConfig.TopicChapterCompleted, "a", "b")
}

func TestHandleChapterRequests_ShutdownFinishesOnlyStartedChapters(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	server.Set("lock:scraping:chapter:waiting", "job")
	stopping, finish := make(chan struct{}), make(chan struct{})
	engine := newSiteScraper(func(ctx context.Context, id string) error {
		if id == "waiting" { // for a browser context
			<-stopping
			return fmt.Errorf("no browser: %w", scraper.ErrShuttingDown)
		}
		<-finish
		return ctx.Err()
	})

	consumer, producer, stop := startChapterHandler(t, engine, rdb, testConfig,
		chapterMessage("a.test", "started", 1), chapterMessage("b.test", "waiting", 1),
		chapterMessage("a.test", "queued", 1), chapterMessage("c.test", "started too", 1))
	eventually(t, "the chapters start", func() bool {
		return len(engine.startedChapters()) == 3
	})
	go func() {
		close(stopping)
		time.Sleep(100 * time.Millisecond)
		close(finish)
	}()
	stop()

	assertKeys(t, producer, testConfig.TopicChapterCompleted, "started", "started too")
	assertKeys(t, producer, testConfig.TopicChapterFailed)
	if slices.Contains(engine.startedChapters(), "queued") {
		t.Error("a queued chapter started during the shutdown")
	}
	// "started too" ended, but its offset is after the ones that have to run again.
	if _, offsets := consumer.state(); !reflect.DeepEqual(offsets, []int64{0}) {
		t.Errorf("commits = %v, want only the first chapter", offsets)
	}
	if !server.Exists("lock:scraping:chapter:waiting") {
		t.Error("released a chapter that will run again")
	}
}

// Without an answer, only the scraper can release the chapter, and nothing will
// do it after the handler returns.
func TestHandleChapterRequests_ShutdownReleasesUnansweredChapters(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &fakeConsumer{cancel: cancel}
	for _, id := range []string{"a", "b"} {
		server.Set("lock:scraping:chapter:"+id, "job")
		consumer.messages = append(consumer.messages, chapterMessage(id+".test", id, 1))
	}
	engine := newSiteScraper(func(context.Context, string) error {
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	handleChapterRequests(ctx, consumer, &failingPublisher{}, engine, newTestStorage(t), rdb, testConfig)

	if keys := server.Keys(); len(keys) != 0 {
		t.Errorf("still locked after the handler returned: %v", keys)
	}
}

func TestHandleChapterRequests_ShutdownGivesUpAfterTheGracePeriod(t *testing.T) {
	engine := newSiteScraper(func(ctx context.Context, _ string) error {
		<-ctx.Done()
		return ctx.Err()
	})
	cfg := testConfig
	cfg.ShutdownGracePeriod = 100 * time.Millisecond

	consumer, producer, stop := startChapterHandler(t, engine, newUnreachableRedis(t), cfg, chapterMessage("a.test", "stuck", 1))
	eventually(t, "the chapter starts", func() bool { return len(engine.startedChapters()) == 1 })
	start := time.Now()
	stop()

	if elapsed := time.Since(start); elapsed < cfg.ShutdownGracePeriod {
		t.Errorf("gave up after %v, before the grace period", elapsed)
	}
	if topics := producer.topics(); len(topics) != 0 {
		t.Errorf("answered an interrupted chapter: %v", topics)
	}
	if _, offsets := consumer.state(); len(offsets) != 0 {
		t.Errorf("committed an interrupted chapter: %v", offsets)
	}
}

func TestOffsetTracker_KeepsPartitionsApart(t *testing.T) {
	var tracker offsetTracker
	message := func(partition int, offset int64) kafka.Message {
		return kafka.Message{Partition: partition, Offset: offset}
	}
	for _, msg := range []kafka.Message{message(0, 5), message(1, 5), message(0, 6), message(1, 9)} {
		if !tracker.add(msg) {
			t.Fatalf("%+v was taken for a repeated message", msg)
		}
	}

	if last, ok := tracker.finish(message(0, 6)); ok {
		t.Errorf("commit %+v before the older message of the partition", last)
	}
	if last, ok := tracker.finish(message(1, 5)); !ok || last.Partition != 1 || last.Offset != 5 {
		t.Errorf("commit = %+v, %t, want 1/5", last, ok)
	}
	if last, ok := tracker.finish(message(0, 5)); !ok || last.Partition != 0 || last.Offset != 6 {
		t.Errorf("commit = %+v, %t, want 0/6", last, ok)
	}
	if tracker.pending != 1 {
		t.Errorf("pending = %d, want 1", tracker.pending)
	}
}

// Chapters that finished ahead of an older one are not committed, so Kafka
// delivers them again after a restart.
func TestHandleChapterRequests_AnsweredChapterDoesNotRunAgain(t *testing.T) {
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	message := func(jobID string) kafka.Message {
		return kafka.Message{Value: fmt.Appendf(nil,
			`{"jobId":%q,"chapterId":"c","targetUrl":"https://a.test/c","websiteConfig":{},"uploadTarget":{"bucket":"processing"}}`, jobID)}
	}

	for _, run := range []struct {
		jobID string
		want  int
	}{{"first", 1}, {"first", 0}, {"asked again", 1}} {
		engine := newSiteScraper(func(context.Context, string) error { return nil })
		consumer, _, stop := startChapterHandler(t, engine, rdb, testConfig, message(run.jobID))
		eventually(t, "the commit", func() bool { _, offsets := consumer.state(); return len(offsets) == 1 })
		stop()
		if got := len(engine.startedChapters()); got != run.want {
			t.Errorf("job %q ran %d times, want %d", run.jobID, got, run.want)
		}
	}
}

func TestHandleChapterRequests_ReleasesAChapterWithAnUnreadableConfig(t *testing.T) {
	const key = "lock:scraping:chapter:c"
	server := miniredis.RunT(t)
	server.Set(key, "job")
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	engine := newSiteScraper(func(context.Context, string) error { return nil })

	consumer, producer, stop := startChapterHandler(t, engine, rdb, testConfig,
		kafka.Message{Value: []byte(`{"websiteConfig":{"rateLimitPerSecond":"5.00"},"chapterId":"c"}`)})
	eventually(t, "the commit", func() bool { _, offsets := consumer.state(); return len(offsets) == 1 })
	stop()

	assertTopics(t, producer, "dlq")
	if server.Exists(key) {
		t.Error("the API would wait for days before asking for the chapter again")
	}
}

// Chapters can wait for hours, and an operator lowers the limit of a site
// because it is blocking the scraper now.
func TestHandleChapterRequests_NewLimitAppliesToWaitingChapters(t *testing.T) {
	server := miniredis.RunT(t)
	server.Set("website:config:site", `{"concurrencyLimit":4}`)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	step := make(chan struct{})
	engine := newSiteScraper(func(context.Context, string) error { <-step; return nil })
	var messages []kafka.Message
	for i := range 12 {
		messages = append(messages, kafka.Message{Value: fmt.Appendf(nil,
			`{"chapterId":"c%d","targetUrl":"https://a.test/c","websiteId":"site","uploadTarget":{"bucket":"processing"}}`, i)})
	}

	consumer, producer, stop := startChapterHandler(t, engine, rdb, testConfig, messages...)
	eventually(t, "4 chapters at once", func() bool {
		fetched, _ := consumer.state()
		return fetched == len(messages) && len(engine.startedChapters()) == 4
	})
	server.Set("website:config:site", `{"concurrencyLimit":1}`)
	engine.mu.Lock()
	engine.maxActive["a.test"] = 0
	engine.mu.Unlock()
	for range 4 {
		step <- struct{}{}
	}
	eventually(t, "the next chapter", func() bool { return len(engine.startedChapters()) == 5 })
	close(step)
	eventually(t, "the answers", func() bool { return len(producer.keys(testConfig.TopicChapterCompleted)) == len(messages) })
	stop()

	// The first chapter after the change may start while the old ones end.
	if n := engine.maxActive["a.test"]; n > 1 {
		t.Errorf("%d chapters at once, want 1", n)
	}
}

// failingGet makes the nth GET fail, as a timeout would.
type failingGet struct{ nth, gets atomic.Int64 }

func (*failingGet) DialHook(next redis.DialHook) redis.DialHook { return next }

func (*failingGet) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *failingGet) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "get" && h.gets.Add(1) == h.nth.Load() {
			err := errors.New("i/o timeout")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

// Without its config, a chapter must not run with the default limit, which is
// higher than the one of this site.
func TestHandleChapterRequests_UnreadConfigDoesNotExceedTheLimit(t *testing.T) {
	server := miniredis.RunT(t)
	server.Set("website:config:site", `{"concurrencyLimit":1}`)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	hook := &failingGet{}
	hook.nth.Store(2)
	rdb.AddHook(hook)
	step := make(chan struct{})
	engine := newSiteScraper(func(context.Context, string) error { <-step; return nil })
	var messages []kafka.Message
	for i := range 2 {
		messages = append(messages, kafka.Message{Value: fmt.Appendf(nil,
			`{"chapterId":"c%d","targetUrl":"https://a.test/c","websiteId":"site","uploadTarget":{"bucket":"processing"}}`, i)})
	}

	consumer, producer, stop := startChapterHandler(t, engine, rdb, testConfig, messages...)
	eventually(t, "the failed read", func() bool { return hook.gets.Load() >= 2 && len(producer.topics()) > 0 })
	if got := engine.startedChapters(); len(got) != 1 {
		t.Errorf("chapters %v at once, want one", got)
	}
	close(step)
	eventually(t, "the commits", func() bool { _, offsets := consumer.state(); return len(offsets) > 0 && offsets[len(offsets)-1] == 1 })
	stop()
}
