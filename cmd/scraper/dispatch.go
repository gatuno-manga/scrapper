package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/redis/go-redis/v9"
)

// chapterReadAhead is how many uncommitted chapters there may be. A site can
// only overtake a run of another one that is shorter than this.
const chapterReadAhead = 2000

// answeredTTL only has to outlast the time a chapter waits for its offset to be
// committed, behind older ones.
const answeredTTL = 7 * 24 * time.Hour

func answeredKey(jobID string) string { return "scraper:chapter:answered:" + jobID }

// markAnswered keeps a chapter from running again when Kafka delivers it once
// more, which a restart does to every chapter that finished before an older one.
func markAnswered(ctx context.Context, rdb *redis.Client, jobID string) {
	if jobID == "" {
		return
	}
	if err := rdb.Set(context.WithoutCancel(ctx), answeredKey(jobID), 1, answeredTTL).Err(); err != nil {
		obs.From(ctx).Warn("failed to mark chapter as answered", "error", err)
	}
}

func wasAnswered(ctx context.Context, rdb *redis.Client, jobID string) bool {
	if jobID == "" {
		return false
	}
	n, err := rdb.Exists(ctx, answeredKey(jobID)).Result()
	return err == nil && n > 0
}

// domainRetryInterval is how often a full domain is tried again. It only
// matters for the slots held outside the dispatcher, by the other handlers or
// by other replicas.
const domainRetryInterval = time.Second

type chapterJob struct {
	req        models.ScrapingChapterRequest
	msg        kafka.Message
	receivedAt time.Time

	// Read when the chapter starts, since it can wait for hours.
	config    models.WebsiteConfig
	configErr error

	// interrupted is set by process when the shutdown left the chapter without
	// an answer. Its offset is not committed, so that it runs again.
	interrupted bool
}

type domainQueue struct {
	domain  string
	jobs    []*chapterJob
	retryAt time.Time
}

// chapterDispatcher runs up to cfg.ChapterWorkers chapters at once. It reads
// ahead and starts a chapter only when its domain has a free slot, because a
// worker waiting for the slot of a busy site would be missing for the others.
type chapterDispatcher struct {
	consumer kafka.MessageConsumer
	producer kafka.Publisher
	engine   imageScraper
	rdb      *redis.Client
	cfg      config.Config
	process  func(ctx context.Context, job *chapterJob)

	offsets offsetTracker
	// queues has the domains with waiting chapters, the next one to serve first.
	queues  []*domainQueue
	running int
	events  chan chapterEvent
}

// chapterEvent tells that a domain has a free slot and, with a job, that the
// job ended.
type chapterEvent struct {
	domain string
	job    *chapterJob
}

type fetchedMessage struct {
	msg kafka.Message
	err error
}

// run returns when ctx is canceled and the started chapters have ended. They get
// cfg.ShutdownGracePeriod for that before being canceled too.
func (d *chapterDispatcher) run(ctx context.Context) {
	jobsCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()
	context.AfterFunc(ctx, func() {
		select {
		case <-time.After(d.cfg.ShutdownGracePeriod):
			cancelJobs()
		case <-jobsCtx.Done():
		}
	})

	d.events = make(chan chapterEvent)
	fetched := make(chan fetchedMessage, 1)
	fetching := false
	for ctx.Err() == nil {
		retry := d.startReady(ctx, jobsCtx)

		if !fetching && d.offsets.pending < chapterReadAhead {
			fetching = true
			go func() {
				msg, err := d.consumer.Fetch(ctx)
				fetched <- fetchedMessage{msg, err}
			}()
		}

		select {
		case <-ctx.Done():
		case <-retry:
		case f := <-fetched:
			fetching = false
			if f.err == nil {
				d.receive(jobsCtx, f.msg)
			} else if ctx.Err() == nil {
				obs.From(ctx).Warn("error fetching chapter message", "error", f.err)
			}
		case e := <-d.events:
			d.handle(jobsCtx, e)
		}
	}

	for d.running > 0 {
		d.handle(jobsCtx, <-d.events)
	}
	if fetching {
		<-fetched
	}
}

func (d *chapterDispatcher) receive(ctx context.Context, msg kafka.Message) {
	// After a rebalance, Kafka delivers again everything that is not committed.
	if !d.offsets.add(msg) {
		return
	}

	job := &chapterJob{msg: msg, receivedAt: time.Now()}
	if err := json.Unmarshal(msg.Value, &job.req); err != nil {
		obs.From(ctx).Error("error deserializing chapter message", "error", err, "payload", payloadFingerprint(msg.Value))
		sendToDLQ(ctx, d.producer, d.cfg.TopicDLQ, d.cfg.TopicChapterRequested, msg.Value, err)
		// A field of the wrong type leaves the others readable.
		if job.req.ChapterID != "" {
			releaseChapterRequest(ctx, d.rdb, job.req.ChapterID)
		}
		d.finish(ctx, msg)
		return
	}
	if wasAnswered(ctx, d.rdb, job.req.JobID) {
		obs.From(ctx).Info("chapter already answered, skipping it", "job_id", job.req.JobID, "chapter_id", job.req.ChapterID)
		d.finish(ctx, msg)
		return
	}

	domain := scraper.DomainOf(job.req.TargetURL)
	if q := d.queue(domain); q != nil {
		q.jobs = append(q.jobs, job)
	} else {
		d.queues = append(d.queues, &domainQueue{domain: domain, jobs: []*chapterJob{job}})
	}
}

func (d *chapterDispatcher) queue(domain string) *domainQueue {
	for _, q := range d.queues {
		if q.domain == domain {
			return q
		}
	}
	return nil
}

// startReady starts every chapter that has a worker and a slot of its domain,
// one domain after the other. The returned channel fires when a full domain can
// be tried again.
func (d *chapterDispatcher) startReady(ctx, jobsCtx context.Context) (retry <-chan time.Time) {
	var nextRetry time.Time
	for i := 0; i < len(d.queues) && d.running < d.cfg.ChapterWorkers && ctx.Err() == nil; {
		q := d.queues[i]
		if !time.Now().Before(q.retryAt) {
			if d.startNext(jobsCtx, q) {
				d.queues = slices.Delete(d.queues, i, i+1)
				if len(q.jobs) > 0 {
					d.queues = append(d.queues, q)
				}
				continue
			}
			q.retryAt = time.Now().Add(domainRetryInterval)
		}
		if nextRetry.IsZero() || q.retryAt.Before(nextRetry) {
			nextRetry = q.retryAt
		}
		i++
	}
	if nextRetry.IsZero() {
		return nil
	}
	return time.After(time.Until(nextRetry))
}

func (d *chapterDispatcher) startNext(jobsCtx context.Context, q *domainQueue) bool {
	job := q.jobs[0]
	// On an error, the chapter fails as soon as it starts.
	job.config, job.configErr = fetchWebsiteConfig(jobsCtx, d.rdb, job.req.WebsiteID, job.req.WebsiteConfig)
	releaseSlot, ok, err := d.engine.TryReserveDomain(jobsCtx, job.req.TargetURL, job.config.ConcurrencyLimit)
	if err != nil {
		obs.From(jobsCtx).Warn("failed to reserve a slot of the domain, trying again", "domain", q.domain, "error", err)
	}
	if err != nil || !ok {
		return false
	}

	q.jobs = q.jobs[1:]
	d.running++
	release := sync.OnceFunc(func() {
		releaseSlot()
		d.events <- chapterEvent{domain: q.domain}
	})
	jobCtx := obs.With(jobsCtx, slog.With(
		"job_id", job.req.JobID,
		"chapter_id", job.req.ChapterID,
		"website_id", job.req.WebsiteID,
		"topic", d.cfg.TopicChapterRequested,
	))
	go func() {
		d.process(scraper.WithDomainSlot(jobCtx, release), job)
		release()
		d.events <- chapterEvent{domain: q.domain, job: job}
	}()
	return true
}

func (d *chapterDispatcher) handle(ctx context.Context, e chapterEvent) {
	if q := d.queue(e.domain); q != nil {
		q.retryAt = time.Time{}
	}
	if e.job == nil {
		return
	}
	d.running--
	if !e.job.interrupted {
		d.finish(ctx, e.job.msg)
	}
}

func (d *chapterDispatcher) finish(ctx context.Context, msg kafka.Message) {
	if last, ok := d.offsets.finish(msg); ok {
		commitOrLog(ctx, d.consumer, last)
	}
}

// offsetTracker finds which offset can be committed when messages finish out of
// order. Kafka keeps a single offset per partition, so committing a message
// loses the unfinished ones before it.
type offsetTracker struct {
	partitions map[int][]trackedMessage // by offset
	pending    int                      // messages not committed yet
}

type trackedMessage struct {
	msg  kafka.Message
	done bool
}

func (t *offsetTracker) find(msg kafka.Message) (index int, found bool) {
	return slices.BinarySearchFunc(t.partitions[msg.Partition], msg.Offset, func(m trackedMessage, offset int64) int {
		return int(m.msg.Offset - offset)
	})
}

// add returns false if the message is already there.
func (t *offsetTracker) add(msg kafka.Message) bool {
	i, found := t.find(msg)
	if found {
		return false
	}
	if t.partitions == nil {
		t.partitions = make(map[int][]trackedMessage)
	}
	t.partitions[msg.Partition] = slices.Insert(t.partitions[msg.Partition], i, trackedMessage{msg: msg})
	t.pending++
	return true
}

// finish returns the message to commit, if msg was the oldest unfinished one of
// its partition.
func (t *offsetTracker) finish(msg kafka.Message) (last kafka.Message, ok bool) {
	if i, found := t.find(msg); found {
		t.partitions[msg.Partition][i].done = true
	}
	messages := t.partitions[msg.Partition]
	n := 0
	for n < len(messages) && messages[n].done {
		n++
	}
	if n == 0 {
		return kafka.Message{}, false
	}
	last = messages[n-1].msg
	t.partitions[msg.Partition] = slices.Delete(messages, 0, n)
	t.pending -= n
	return last, true
}
