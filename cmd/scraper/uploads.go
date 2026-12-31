package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/gatuno/scraper/internal/storage"
)

// busyClock measures the wall-clock time during which at least one operation
// was running, so that concurrent operations are not counted twice.
type busyClock struct {
	mu      sync.Mutex
	running int
	since   time.Time
	total   time.Duration
}

// start begins an operation. The caller ends it with the returned function.
func (c *busyClock) start() (stop func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running == 0 {
		c.since = time.Now()
	}
	c.running++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.running--
		if c.running == 0 {
			c.total += time.Since(c.since)
		}
	}
}

func (c *busyClock) milliseconds() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total.Milliseconds()
}

// timedPublisher measures the time a job waits for Kafka.
type timedPublisher struct {
	kafka.Publisher
	clock busyClock
}

func (p *timedPublisher) Publish(ctx context.Context, topic string, message interface{}) error {
	defer p.clock.start()()
	return p.Publisher.Publish(ctx, topic, message)
}

func (p *timedPublisher) PublishKeyed(ctx context.Context, topic, key string, message interface{}) error {
	defer p.clock.start()()
	return p.Publisher.PublishKeyed(ctx, topic, key, message)
}

type storedImage struct {
	Index int
	Path  string
}

type uploadSummary struct {
	Stored       []storedImage // ordered by Index
	Failed       int
	LastErr      error
	DownloadedAt time.Time // when the last download finished
	UploadMs     int64
}

// uploadStage stores the images of one job and requests the processing of each
// one as soon as it is stored.
type uploadStage struct {
	s3       *storage.S3Client
	producer kafka.Publisher
	cfg      config.Config
	target   models.UploadTarget
	kind     string // "image" or "cover", for the logs
	// annotate adds to a processing request what is specific to the job. It
	// runs concurrently.
	annotate func(index int, msg *models.ImageProcessingRequested)
}

func (u uploadStage) run(ctx context.Context, results <-chan scraper.ImageResult) uploadSummary {
	var (
		summary uploadSummary
		mu      sync.Mutex
		uploads busyClock
		wg      sync.WaitGroup
	)

	// The workers would only see results closed after uploading what it still
	// buffers, which would count as download time.
	pending := make(chan scraper.ImageResult, cap(results))
	wg.Go(func() {
		for r := range results {
			pending <- r
		}
		summary.DownloadedAt = time.Now()
		close(pending)
	})

	for range u.cfg.UploadConcurrency {
		wg.Go(func() {
			for r := range pending {
				path, err := u.store(ctx, &r, &uploads)
				mu.Lock()
				if err != nil {
					summary.Failed++
					summary.LastErr = err
				} else {
					summary.Stored = append(summary.Stored, storedImage{Index: r.Index, Path: path})
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	sort.Slice(summary.Stored, func(i, j int) bool {
		return summary.Stored[i].Index < summary.Stored[j].Index
	})
	summary.UploadMs = uploads.milliseconds()
	return summary
}

// store takes a pointer so that releasing r.Data also releases it for the caller.
func (u uploadStage) store(ctx context.Context, r *scraper.ImageResult, uploads *busyClock) (string, error) {
	if r.Error != nil {
		metrics.ImagesTotal.WithLabelValues("download_failed").Inc()
		obs.From(ctx).Debug(u.kind+" download failed", "image_index", r.Index, "error", r.Error)
		return "", r.Error
	}

	imgID, err := newImageID()
	if err != nil {
		obs.From(ctx).Warn("failed to generate "+u.kind+" id", "image_index", r.Index, "error", err)
		return "", err
	}
	rawName, targetName := generateS3Keys(u.target.PathPrefix, imgID)

	size := len(r.Data)
	obs.From(ctx).Debug("attempting upload", "image_index", r.Index, "bucket", u.target.Bucket, "object", rawName, "bytes", size)
	stop := uploads.start()
	_, err = u.s3.Upload(ctx, u.target.Bucket, rawName, r.Data)
	stop()
	// Early memory release for GC, before the wait for Kafka
	r.Data = nil
	if err != nil {
		metrics.ImagesTotal.WithLabelValues("upload_failed").Inc()
		obs.From(ctx).Error(u.kind+" upload failed", "image_index", r.Index, "error", err)
		return "", err
	}
	metrics.ImagesTotal.WithLabelValues("ok").Inc()
	metrics.ImageBytesTotal.Add(float64(size))

	msg := models.ImageProcessingRequested{
		RawPath:      fmt.Sprintf("%s/%s", u.target.Bucket, rawName),
		TargetBucket: u.cfg.ProcessedImagesBucket,
		TargetPath:   targetName,
		IsBackfill:   false,
	}
	if u.annotate != nil {
		u.annotate(r.Index, &msg)
	}
	publishOrLog(ctx, u.producer, u.cfg.TopicImageProcessing, msg)
	return msg.RawPath, nil
}
