package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/gatuno/scraper/internal/scraper"
	"github.com/gatuno/scraper/internal/storage"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(runHealthcheck(cfg.OpsAddr))
	}
	obs.Setup(obs.ParseLevel(cfg.LogLevel), cfg.LogFormat)

	// Storage
	slog.Info("initializing s3", "endpoint", cfg.S3Endpoint, "region", cfg.S3Region, "ssl", cfg.S3UseSSL)
	s3, err := storage.NewS3Client(cfg.S3Endpoint, cfg.S3AccessKey, cfg.S3SecretKey, cfg.S3Region, cfg.S3UseSSL)
	if err != nil {
		slog.Error("failed to init s3", "error", err)
		os.Exit(1)
	}

	// Redis
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%s", cfg.RedisHost, cfg.RedisPort),
		Password: cfg.RedisPassword,
		DB:       0,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		slog.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	// Browser Pool
	pool, err := scraper.NewBrowserPool(cfg.BrowserURL, cfg.BrowserPoolSize)
	if err != nil {
		slog.Error("failed to init browser pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if cfg.BrowserPoolSize < cfg.ChapterWorkers {
		slog.Warn("fewer browser contexts than chapter workers, some chapters will wait for one",
			"browser_pool_size", cfg.BrowserPoolSize, "chapter_workers", cfg.ChapterWorkers)
	}

	limiter := ratelimit.NewRedisRateLimiter(rdb)
	semaphore := ratelimit.NewRedisSemaphore(rdb, 2) // Max 2 browsers per domain globally, unless the site sets concurrencyLimit

	// Scraper
	engine := scraper.NewScraper(pool, cfg.CacheMaxSizeMB*1024*1024, limiter, semaphore, flaresolverr.NewClient(cfg.FlareSolverrURL))

	// Kafka
	producer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaWriteTimeout, cfg.KafkaRequiredAcks, cfg.KafkaAllowAutoTopicCreation)
	defer producer.Close()

	chapterConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-chapter", cfg.TopicChapterRequested, cfg.KafkaReadTimeout)
	defer chapterConsumer.Close()

	updateBookConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-updatebook", cfg.TopicUpdateBookRequested, cfg.KafkaReadTimeout)
	defer updateBookConsumer.Close()

	newBookConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-newbook", cfg.TopicNewBookRequested, cfg.KafkaReadTimeout)
	defer newBookConsumer.Close()

	coversConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-covers", cfg.TopicCoversRequested, cfg.KafkaReadTimeout)
	defer coversConsumer.Close()

	imagesConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-images", cfg.TopicImagesRequested, cfg.KafkaReadTimeout)
	defer imagesConsumer.Close()

	testConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID+"-test", cfg.TopicTestRequested, cfg.KafkaReadTimeout)
	defer testConsumer.Close()

	opsServer := startOpsServer(cfg, rdb, pool)
	defer opsServer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("scraper microservice started")

	// Launch handlers. Each goroutine owns one wg.Done() so shutdown can wait
	// for in-flight jobs to finish (or time out) instead of tearing down the
	// browser pool / producer / Redis client out from under a live upload
	// (BUG-04).
	var wg sync.WaitGroup
	runHandler := func(handler func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler()
		}()
	}
	runHandler(func() { handleChapterRequests(ctx, chapterConsumer, producer, engine, s3, rdb, cfg) })
	runHandler(func() { handleUpdateBookRequests(ctx, updateBookConsumer, producer, engine, rdb, cfg) })
	runHandler(func() { handleNewBookRequests(ctx, newBookConsumer, producer, engine, rdb, cfg) })
	runHandler(func() { handleCoversRequests(ctx, coversConsumer, producer, engine, s3, rdb, cfg) })
	runHandler(func() { handleImagesRequests(ctx, imagesConsumer, producer, engine, s3, rdb, cfg) })
	runHandler(func() { handleTestRequests(ctx, testConsumer, producer, engine.ExecuteTestScript) })

	<-ctx.Done()
	slog.Info("shutting down, draining in-flight jobs", "grace_period", cfg.ShutdownGracePeriod)
	pool.StopWaiting()

	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		slog.Info("all handlers drained cleanly")
	case <-time.After(cfg.ShutdownGracePeriod + shutdownCleanupMargin):
		slog.Warn("shutdown grace period exceeded, forcing exit", "grace_period", cfg.ShutdownGracePeriod)
	}
}

// shutdownCleanupMargin is for the jobs canceled at the end of the grace period
// to give back their domain slots, which would stay taken for minutes.
const shutdownCleanupMargin = 5 * time.Second

// publishOrLog publishes a message to a Kafka topic and logs a critical error
// if delivery fails. Call sites must NOT silently discard the error.
func publishOrLog(ctx context.Context, producer kafka.Publisher, topic string, msg interface{}) {
	if err := producer.Publish(ctx, topic, msg); err != nil {
		metrics.KafkaPublishFailuresTotal.WithLabelValues(topic).Inc()
		obs.From(ctx).Error("failed to publish", "topic", topic, "error", err)
	}
}

// publishKeyedOrLog is publishOrLog with an explicit partition key. Use it
// for events scoped to the same entity (chapter/book/job) so they land on
// the same partition and downstream consumers observe them in order. It reports
// whether the event was published.
func publishKeyedOrLog(ctx context.Context, producer kafka.Publisher, topic, key string, msg interface{}) bool {
	if err := producer.PublishKeyed(ctx, topic, key, msg); err != nil {
		metrics.KafkaPublishFailuresTotal.WithLabelValues(topic).Inc()
		obs.From(ctx).Error("failed to publish", "topic", topic, "error", err)
		return false
	}
	return true
}

// releaseChapterRequest deletes the key with which the API marks a chapter that
// waits for an answer. The API does it when the answer arrives; without one, it
// would wait days before asking for the chapter again.
func releaseChapterRequest(ctx context.Context, rdb *redis.Client, chapterID string) {
	if err := rdb.Del(ctx, "lock:scraping:chapter:"+chapterID).Err(); err != nil {
		obs.From(ctx).Error("failed to release chapter request", "error", err)
	}
}

// payloadFingerprint summarizes a Kafka payload for logging without ever
// exposing its content. Request payloads embed WebsiteConfig, which carries
// live session cookies, Authorization headers and proxy credentials
// (OBS-03) that must never reach stdout or a log aggregator.
func payloadFingerprint(payload []byte) string {
	sum := sha256.Sum256(payload)
	return fmt.Sprintf("sha256:%s bytes:%d", hex.EncodeToString(sum[:8]), len(payload))
}

// redactPayload strips the websiteConfig field before a payload is
// persisted to the DLQ topic, where it would otherwise sit in the clear for
// the topic's retention period (OBS-03). Payloads that can't be parsed as a
// JSON object are never stored raw — only their fingerprint is kept.
//
// Key matching is case-insensitive (strings.EqualFold), matching
// encoding/json's own struct-unmarshal behavior: Unmarshal binds a JSON
// object key to a struct field case-insensitively when no exact match
// exists, so the application processes "WebsiteConfig", "websiteconfig",
// etc. the same as "websiteConfig". An exact-match-only redaction here
// would miss those variants and leak cookies/headers/proxy credentials to
// the DLQ whenever the top-level Unmarshal failed for an unrelated reason.
func redactPayload(payload []byte) string {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return payloadFingerprint(payload)
	}
	for key := range fields {
		if strings.EqualFold(key, "websiteConfig") {
			fields[key] = json.RawMessage(`"REDACTED"`)
		}
	}
	redacted, err := json.Marshal(fields)
	if err != nil {
		return payloadFingerprint(payload)
	}
	return string(redacted)
}

// sendToDLQ routes an unprocessable message to the dead-letter queue topic so
// it can be inspected and replayed later without blocking the main consumer.
func sendToDLQ(ctx context.Context, producer kafka.Publisher, dlqTopic, originalTopic string, payload []byte, reason error) {
	metrics.DLQTotal.WithLabelValues(originalTopic).Inc()
	metrics.JobsTotal.WithLabelValues(originalTopic, "dlq").Inc()
	dlqMsg := models.DeadLetterMessage{
		OriginalTopic: originalTopic,
		Payload:       redactPayload(payload),
		Error:         reason.Error(),
	}
	if err := producer.Publish(ctx, dlqTopic, dlqMsg); err != nil {
		metrics.KafkaPublishFailuresTotal.WithLabelValues(dlqTopic).Inc()
		obs.From(ctx).Error("failed to send message to dlq", "dlq_topic", dlqTopic, "error", err, "original_error", reason)
	}
}

// commitOrLog commits a Kafka message offset and logs a critical error on failure.
func commitOrLog(ctx context.Context, consumer kafka.MessageConsumer, msg kafka.Message) {
	if err := consumer.Commit(ctx, msg); err != nil {
		obs.From(ctx).Error("failed to commit kafka offset", "error", err)
	}
}

func fetchWebsiteConfig(ctx context.Context, rdb *redis.Client, websiteID string, embedded *models.WebsiteConfig) (models.WebsiteConfig, error) {
	if embedded != nil {
		return *embedded, nil
	}
	var wc models.WebsiteConfig
	if websiteID == "" {
		return wc, fmt.Errorf("empty websiteId and no embedded config")
	}
	key := fmt.Sprintf("website:config:%s", websiteID)
	val, err := rdb.Get(ctx, key).Result()
	if err != nil {
		return wc, fmt.Errorf("failed to get config from redis: %w", err)
	}
	if err := json.Unmarshal([]byte(val), &wc); err != nil {
		return wc, fmt.Errorf("failed to unmarshal website config: %w", err)
	}
	return wc, nil
}

// fetchOptionalWebsiteConfig is for requests that may come from a site the API
// has not registered, which name no website: they run with an empty config.
func fetchOptionalWebsiteConfig(ctx context.Context, rdb *redis.Client, websiteID string, embedded *models.WebsiteConfig) (models.WebsiteConfig, error) {
	if websiteID == "" && embedded == nil {
		return models.WebsiteConfig{}, nil
	}
	return fetchWebsiteConfig(ctx, rdb, websiteID, embedded)
}

// imageScraper is the part of *scraper.Scraper that needs a browser, so that
// the handlers can be tested without one.
type imageScraper interface {
	TryReserveDomain(ctx context.Context, targetURL string, limit int) (release func(), ok bool, err error)
	ScrapeChapter(ctx context.Context, req models.ScrapingChapterRequest, config models.WebsiteConfig, timings *scraper.PhaseTimings) (string, []string, <-chan scraper.ImageResult, func(), error)
	ScrapeCovers(ctx context.Context, req models.ScrapingCoversRequest, config models.WebsiteConfig) (<-chan scraper.ImageResult, func())
	ScrapeImages(ctx context.Context, req models.ScrapingImagesRequest, config models.WebsiteConfig) (<-chan scraper.ImageResult, func())
}

// chapterOutcome decides whether a chapter may be published as completed. The
// API replaces the pages it has with the ones of the completion event, so an
// incomplete chapter has to fail instead. An empty errorCode means complete.
func chapterOutcome(found, failed int) (errorCode, message string) {
	if found == 0 {
		return "NO_IMAGES", "no images found on the chapter page"
	}
	if failed > 0 {
		return "IMAGES_INCOMPLETE", fmt.Sprintf("%d of %d images failed", failed, found)
	}
	return "", ""
}

func handleChapterRequests(ctx context.Context, consumer kafka.MessageConsumer, producer kafka.Publisher, engine imageScraper, s3 *storage.S3Client, rdb *redis.Client, cfg config.Config) {
	dispatcher := &chapterDispatcher{
		consumer: consumer,
		producer: producer,
		engine:   engine,
		rdb:      rdb,
		cfg:      cfg,
		process: func(jobCtx context.Context, job *chapterJob) {
			req, msg := job.req, job.msg

			obs.From(jobCtx).Info("processing chapter request", "queue_ms", time.Since(job.receivedAt).Milliseconds())

			answered := false
			defer func() {
				if answered {
					markAnswered(jobCtx, rdb, req.JobID)
				} else if jobCtx.Err() != nil {
					job.interrupted = true
				}
				// The API keeps waiting for a chapter that will run again.
				if !answered && !job.interrupted {
					releaseChapterRequest(jobCtx, rdb, req.ChapterID)
				}
			}()

			jobStart := time.Now()
			producer := &timedPublisher{Publisher: producer}
			failChapter := func(errorCode, message string) {
				// The grace period is over, which is no fault of the chapter.
				if jobCtx.Err() != nil {
					return
				}
				metrics.JobsTotal.WithLabelValues(cfg.TopicChapterRequested, "failed").Inc()
				metrics.JobDurationSeconds.WithLabelValues(cfg.TopicChapterRequested).Observe(time.Since(jobStart).Seconds())
				answered = publishKeyedOrLog(jobCtx, producer, cfg.TopicChapterFailed, req.ChapterID, models.ScrapingChapterFailed{
					JobID:     req.JobID,
					ChapterID: req.ChapterID,
					Error:     errorCode,
					Message:   message,
				})
			}

			wc, err := fetchWebsiteConfig(jobCtx, rdb, req.WebsiteID, req.WebsiteConfig)
			if err != nil {
				obs.From(jobCtx).Error("failed to fetch website config", "error", err)
				sendToDLQ(jobCtx, producer, cfg.TopicDLQ, cfg.TopicChapterRequested, msg.Value, err)
				return
			}

			timings := &scraper.PhaseTimings{}
			title, imageUrls, results, cleanup, err := engine.ScrapeChapter(jobCtx, req, wc, timings)
			if errors.Is(err, scraper.ErrShuttingDown) {
				job.interrupted = true
				obs.From(jobCtx).Info("chapter left for the next start")
				return
			}
			if err != nil {
				obs.From(jobCtx).Error("scrape failed", "error", err,
					"sem_wait_ms", timings.SemWaitMs, "solve_ms", timings.SolveMs, "nav_ms", timings.NavMs, "prepare_ms", timings.PrepareMs)
				failChapter("SCRAPE_FAILED", err.Error())
				return
			}
			defer cleanup()

			if errorCode, message := chapterOutcome(len(imageUrls), 0); errorCode != "" {
				for range results {
				}
				obs.From(jobCtx).Error("scrape failed", "error", message)
				failChapter(errorCode, message)
				return
			}

			// The downloads are already running when ScrapeChapter returns.
			downloadStart := time.Now()

			// Emit intermediate event for Fast-Track reading
			intermediateImages := make([]models.ScrapedImage, 0, len(imageUrls))
			for _, url := range imageUrls {
				intermediateImages = append(intermediateImages, models.ScrapedImage{
					OriginalURL: url,
				})
			}

			publishKeyedOrLog(jobCtx, producer, cfg.TopicChapterPagesExtracted, req.ChapterID, models.ScrapingChapterPagesExtracted{
				JobID:        req.JobID,
				ChapterID:    req.ChapterID,
				ScrapedTitle: title,
				TotalImages:  len(imageUrls),
				Images:       intermediateImages,
			})

			uploads := uploadStage{s3: s3, producer: producer, cfg: cfg, target: req.UploadTarget, kind: "image"}.run(jobCtx, results)

			scImages := make([]models.ScrapedImage, 0, len(uploads.Stored))
			for _, stored := range uploads.Stored {
				scImages = append(scImages, models.ScrapedImage{
					OriginalURL: imageUrls[stored.Index],
					Path:        stored.Path,
				})
			}

			event := "chapter.completed"
			if errorCode, message := chapterOutcome(len(imageUrls), uploads.Failed); errorCode != "" {
				event = "chapter.failed"
				failChapter(errorCode, message)
			} else {
				metrics.JobsTotal.WithLabelValues(cfg.TopicChapterRequested, "ok").Inc()
				metrics.JobDurationSeconds.WithLabelValues(cfg.TopicChapterRequested).Observe(time.Since(jobStart).Seconds())
				answered = publishKeyedOrLog(jobCtx, producer, cfg.TopicChapterCompleted, req.ChapterID, models.ScrapingChapterCompleted{
					JobID:        req.JobID,
					ChapterID:    req.ChapterID,
					ScrapedTitle: title,
					TotalImages:  len(scImages),
					Images:       scImages,
				})
			}

			// Downloads, uploads and publishes overlap, so each figure is the wall
			// clock of its own phase and their sum can exceed duration_ms.
			downloadMs := uploads.DownloadedAt.Sub(downloadStart).Milliseconds()
			publishMs := producer.clock.milliseconds()
			degraded := uploads.Failed > 0

			for phase, ms := range map[string]int64{
				"sem_wait": timings.SemWaitMs,
				"nav":      timings.NavMs,
				"prepare":  timings.PrepareMs,
				"scroll":   timings.ScrollMs,
				"extract":  timings.ExtractMs,
				"download": downloadMs,
				"upload":   uploads.UploadMs,
				"publish":  publishMs,
			} {
				metrics.PhaseDurationSeconds.WithLabelValues(phase).Observe(float64(ms) / 1000)
			}
			// Only sites with useFlareSolverr have this phase; the zeros of the
			// others would hide its real duration.
			if timings.SolveMs > 0 {
				metrics.PhaseDurationSeconds.WithLabelValues("solve").Observe(float64(timings.SolveMs) / 1000)
			}

			obs.From(jobCtx).Info(event,
				"duration_ms", time.Since(jobStart).Milliseconds(),
				"sem_wait_ms", timings.SemWaitMs,
				"solve_ms", timings.SolveMs,
				"nav_ms", timings.NavMs,
				"prepare_ms", timings.PrepareMs,
				"scroll_ms", timings.ScrollMs,
				"extract_ms", timings.ExtractMs,
				"download_ms", downloadMs,
				"upload_ms", uploads.UploadMs,
				"publish_ms", publishMs,
				"images_found", len(imageUrls),
				"images_ok", len(scImages),
				"images_failed", uploads.Failed,
				"degraded", degraded,
			)
		},
	}
	dispatcher.run(ctx)
}

func handleUpdateBookRequests(ctx context.Context, consumer *kafka.Consumer, producer *kafka.Producer, engine *scraper.Scraper, rdb *redis.Client, cfg config.Config) {
	obs.From(ctx).Info("starting listener", "topic", cfg.TopicUpdateBookRequested)
	for {
		msg, err := consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			obs.From(ctx).Warn("error fetching update-book message", "error", err)
			continue
		}

		var req models.ScrapingUpdateBookRequest
		if err := json.Unmarshal(msg.Value, &req); err != nil {
			obs.From(ctx).Error("error deserializing update-book message", "error", err, "payload", payloadFingerprint(msg.Value))
			sendToDLQ(ctx, producer, cfg.TopicDLQ, cfg.TopicUpdateBookRequested, msg.Value, err)
			commitOrLog(ctx, consumer, msg)
			continue
		}

		logger := slog.With(
			"job_id", req.JobID,
			"book_id", req.BookID,
			"website_id", req.WebsiteID,
			"topic", cfg.TopicUpdateBookRequested,
		)
		jobCtx := obs.With(ctx, logger)

		obs.From(jobCtx).Info("processing update-book request")

		jobStart := time.Now()

		wc, err := fetchWebsiteConfig(jobCtx, rdb, req.WebsiteID, req.WebsiteConfig)
		if err != nil {
			obs.From(jobCtx).Error("failed to fetch website config", "error", err, "payload", payloadFingerprint(msg.Value))
			sendToDLQ(jobCtx, producer, cfg.TopicDLQ, cfg.TopicUpdateBookRequested, msg.Value, err)
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		result, err := engine.ScrapeUpdateBook(jobCtx, req, wc)
		if err != nil {
			metrics.JobsTotal.WithLabelValues(cfg.TopicUpdateBookRequested, "failed").Inc()
			metrics.JobDurationSeconds.WithLabelValues(cfg.TopicUpdateBookRequested).Observe(time.Since(jobStart).Seconds())
			obs.From(jobCtx).Error("update book scrape failed", "error", err)
			publishKeyedOrLog(jobCtx, producer, cfg.TopicBookFailed, req.BookID, models.ScrapingBookFailed{
				JobID:   req.JobID,
				BookID:  req.BookID,
				Error:   "SCRAPE_FAILED",
				Message: err.Error(),
			})
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		publishKeyedOrLog(jobCtx, producer, cfg.TopicUpdateBookCompleted, req.BookID, result)
		metrics.JobsTotal.WithLabelValues(cfg.TopicUpdateBookRequested, "ok").Inc()
		metrics.JobDurationSeconds.WithLabelValues(cfg.TopicUpdateBookRequested).Observe(time.Since(jobStart).Seconds())
		obs.From(jobCtx).Info("update book completed", "duration_ms", time.Since(jobStart).Milliseconds())
		commitOrLog(jobCtx, consumer, msg)
	}
}

func handleNewBookRequests(ctx context.Context, consumer *kafka.Consumer, producer *kafka.Producer, engine *scraper.Scraper, rdb *redis.Client, cfg config.Config) {
	obs.From(ctx).Info("starting listener", "topic", cfg.TopicNewBookRequested)
	for {
		msg, err := consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			obs.From(ctx).Warn("error fetching new-book message", "error", err)
			continue
		}

		var req models.ScrapingNewBookRequest
		if err := json.Unmarshal(msg.Value, &req); err != nil {
			obs.From(ctx).Error("error deserializing new-book message", "error", err, "payload", payloadFingerprint(msg.Value))
			sendToDLQ(ctx, producer, cfg.TopicDLQ, cfg.TopicNewBookRequested, msg.Value, err)
			commitOrLog(ctx, consumer, msg)
			continue
		}

		logger := slog.With(
			"job_id", req.JobID,
			"website_id", req.WebsiteID,
			"topic", cfg.TopicNewBookRequested,
		)
		jobCtx := obs.With(ctx, logger)

		obs.From(jobCtx).Info("processing new-book request")

		jobStart := time.Now()

		wc, err := fetchWebsiteConfig(jobCtx, rdb, req.WebsiteID, req.WebsiteConfig)
		if err != nil {
			obs.From(jobCtx).Error("failed to fetch website config", "error", err)
			sendToDLQ(jobCtx, producer, cfg.TopicDLQ, cfg.TopicNewBookRequested, msg.Value, err)
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		result, err := engine.ScrapeNewBook(jobCtx, req, wc)
		if err != nil {
			metrics.JobsTotal.WithLabelValues(cfg.TopicNewBookRequested, "failed").Inc()
			metrics.JobDurationSeconds.WithLabelValues(cfg.TopicNewBookRequested).Observe(time.Since(jobStart).Seconds())
			obs.From(jobCtx).Error("new book scrape failed", "error", err)
			publishKeyedOrLog(jobCtx, producer, cfg.TopicBookFailed, req.JobID, models.ScrapingBookFailed{
				JobID:   req.JobID,
				Error:   "SCRAPE_FAILED",
				Message: err.Error(),
			})
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		// No BookID exists yet for a new book, so key on JobID instead.
		publishKeyedOrLog(jobCtx, producer, cfg.TopicBookCompleted, req.JobID, result)
		metrics.JobsTotal.WithLabelValues(cfg.TopicNewBookRequested, "ok").Inc()
		metrics.JobDurationSeconds.WithLabelValues(cfg.TopicNewBookRequested).Observe(time.Since(jobStart).Seconds())
		obs.From(jobCtx).Info("new book completed", "duration_ms", time.Since(jobStart).Milliseconds())
		commitOrLog(jobCtx, consumer, msg)
	}
}

func handleCoversRequests(ctx context.Context, consumer kafka.MessageConsumer, producer kafka.Publisher, engine imageScraper, s3 *storage.S3Client, rdb *redis.Client, cfg config.Config) {
	obs.From(ctx).Info("starting listener", "topic", cfg.TopicCoversRequested)
	for {
		msg, err := consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			obs.From(ctx).Warn("error reading covers message", "error", err)
			continue
		}

		var req models.ScrapingCoversRequest
		if err := json.Unmarshal(msg.Value, &req); err != nil {
			obs.From(ctx).Error("error unmarshaling covers message", "error", err, "payload", payloadFingerprint(msg.Value))
			sendToDLQ(ctx, producer, cfg.TopicDLQ, cfg.TopicCoversRequested, msg.Value, err)
			commitOrLog(ctx, consumer, msg)
			continue
		}

		logger := slog.With(
			"job_id", req.JobID,
			"book_id", req.BookID,
			"website_id", req.WebsiteID,
			"topic", cfg.TopicCoversRequested,
		)
		jobCtx := obs.With(ctx, logger)

		obs.From(jobCtx).Info("processing covers request", "covers", len(req.Covers))

		wc, err := fetchOptionalWebsiteConfig(jobCtx, rdb, req.WebsiteID, req.WebsiteConfig)
		if err != nil {
			obs.From(jobCtx).Error("failed to fetch website config", "error", err)
			sendToDLQ(jobCtx, producer, cfg.TopicDLQ, cfg.TopicCoversRequested, msg.Value, err)
			publishKeyedOrLog(jobCtx, producer, cfg.TopicCoversFailed, req.JobID, models.ScrapingCoversFailed{
				JobID:   req.JobID,
				BookID:  req.BookID,
				Error:   "CONFIG_UNAVAILABLE",
				Message: err.Error(),
			})
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		func(req models.ScrapingCoversRequest, msg kafka.Message) {
			defer commitOrLog(jobCtx, consumer, msg)

			jobStart := time.Now()

			results, cleanup := engine.ScrapeCovers(jobCtx, req, wc)
			defer cleanup()

			coverURL := func(index int) string {
				if index >= 0 && index < len(req.Covers) {
					return req.Covers[index].URL
				}
				return ""
			}
			uploads := uploadStage{
				s3: s3, producer: producer, cfg: cfg, target: req.UploadTarget, kind: "cover",
				annotate: func(index int, msg *models.ImageProcessingRequested) {
					msg.OriginalURL = coverURL(index)
					msg.Widths = req.Widths
				},
			}.run(jobCtx, results)

			coverResults := make([]models.ScrapingCoverResult, 0, len(uploads.Stored))
			for _, stored := range uploads.Stored {
				coverResults = append(coverResults, models.ScrapingCoverResult{
					OriginalURL: coverURL(stored.Index),
					Path:        stored.Path,
				})
			}

			if len(req.Covers) > 0 && len(coverResults) == 0 {
				metrics.JobsTotal.WithLabelValues(cfg.TopicCoversRequested, "failed").Inc()
				metrics.JobDurationSeconds.WithLabelValues(cfg.TopicCoversRequested).Observe(time.Since(jobStart).Seconds())
				obs.From(jobCtx).Error("covers scrape failed", "total", len(req.Covers), "error", uploads.LastErr)
				publishKeyedOrLog(jobCtx, producer, cfg.TopicCoversFailed, req.JobID, models.ScrapingCoversFailed{
					JobID:   req.JobID,
					BookID:  req.BookID,
					Error:   "SCRAPE_FAILED",
					Message: fmt.Sprintf("none of the %d covers was stored: %v", len(req.Covers), uploads.LastErr),
				})
				return
			}

			// Emit final completion event
			publishKeyedOrLog(jobCtx, producer, cfg.TopicCoversCompleted, req.JobID, models.ScrapingCoversCompleted{
				JobID:        req.JobID,
				BookID:       req.BookID,
				Results:      coverResults,
			})

			metrics.JobsTotal.WithLabelValues(cfg.TopicCoversRequested, "ok").Inc()
			metrics.JobDurationSeconds.WithLabelValues(cfg.TopicCoversRequested).Observe(time.Since(jobStart).Seconds())
			obs.From(jobCtx).Info("covers request completed", "processed", len(coverResults), "total", len(req.Covers), "duration_ms", time.Since(jobStart).Milliseconds())
		}(req, msg)
	}
}

func handleImagesRequests(ctx context.Context, consumer kafka.MessageConsumer, producer kafka.Publisher, engine imageScraper, s3 *storage.S3Client, rdb *redis.Client, cfg config.Config) {
	obs.From(ctx).Info("starting listener", "topic", cfg.TopicImagesRequested)
	for {
		msg, err := consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			obs.From(ctx).Warn("error reading images message", "error", err)
			continue
		}

		var req models.ScrapingImagesRequest
		if err := json.Unmarshal(msg.Value, &req); err != nil {
			obs.From(ctx).Error("error unmarshaling images message", "error", err, "payload", payloadFingerprint(msg.Value))
			sendToDLQ(ctx, producer, cfg.TopicDLQ, cfg.TopicImagesRequested, msg.Value, err)
			commitOrLog(ctx, consumer, msg)
			continue
		}

		logger := slog.With(
			"job_id", req.JobID,
			"entity_id", req.EntityID,
			"website_id", req.WebsiteID,
			"topic", cfg.TopicImagesRequested,
		)
		jobCtx := obs.With(ctx, logger)

		obs.From(jobCtx).Info("processing images request", "images", len(req.ImageURLs))

		wc, err := fetchOptionalWebsiteConfig(jobCtx, rdb, req.WebsiteID, req.WebsiteConfig)
		if err != nil {
			obs.From(jobCtx).Error("failed to fetch website config", "error", err)
			sendToDLQ(jobCtx, producer, cfg.TopicDLQ, cfg.TopicImagesRequested, msg.Value, err)
			commitOrLog(jobCtx, consumer, msg)
			continue
		}

		func(req models.ScrapingImagesRequest, msg kafka.Message) {
			defer commitOrLog(jobCtx, consumer, msg)

			jobStart := time.Now()

			results, cleanup := engine.ScrapeImages(jobCtx, req, wc)
			defer cleanup()

			uploads := uploadStage{s3: s3, producer: producer, cfg: cfg, target: req.UploadTarget, kind: "image"}.run(jobCtx, results)

			urlMap := make(map[string]string)
			for _, stored := range uploads.Stored {
				urlMap[req.ImageURLs[stored.Index]] = stored.Path
			}

			source := req.Source
			if source == "" {
				source = "CHAPTER"
			}

			// Emit final completion event for Images batch
			publishKeyedOrLog(jobCtx, producer, cfg.TopicImagesCompleted, req.JobID, models.ScrapingImagesCompleted{
				JobID:        req.JobID,
				EntityID:     req.EntityID,
				Source:       source,
				Format:       req.Format,
				URLMap:       urlMap,
			})

			metrics.JobsTotal.WithLabelValues(cfg.TopicImagesRequested, "ok").Inc()
			metrics.JobDurationSeconds.WithLabelValues(cfg.TopicImagesRequested).Observe(time.Since(jobStart).Seconds())
			obs.From(jobCtx).Info("images request completed", "processed", len(uploads.Stored), "total", len(req.ImageURLs), "duration_ms", time.Since(jobStart).Milliseconds())
		}(req, msg)
	}
}

func handleTestRequests(ctx context.Context, consumer kafka.MessageConsumer, producer kafka.Publisher, execute func(context.Context, models.ScrapingTestRequest) (interface{}, error)) {
	for {
		msg, err := consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			obs.From(ctx).Warn("error fetching test message", "error", err)
			continue
		}

		var req models.ScrapingTestRequest
		if err := json.Unmarshal(msg.Value, &req); err != nil {
			obs.From(ctx).Error("error deserializing test message", "error", err, "payload", payloadFingerprint(msg.Value))
			replyToTest(ctx, producer, msg, nil, err)
			commitOrLog(ctx, consumer, msg)
			continue
		}

		jobCtx := obs.With(ctx, slog.With("target_url", req.TargetURL))

		res, err := execute(jobCtx, req)
		obs.From(jobCtx).Info("test result", "result", res, "error", err)
		replyToTest(jobCtx, producer, msg, res, err)

		// Commit after execution regardless of result, test jobs are best-effort.
		commitOrLog(jobCtx, consumer, msg)
	}
}

// generateS3Keys builds the raw and processed S3 object paths for an image.
// The path uses the last 2 characters of the UUID as a shard prefix to avoid
// hot-spotting in object storage, and honours pathPrefix when set.
//
//   - rawName:    "<pathPrefix>/<shard>/<uuid>.jpg"  (uploaded immediately)
//   - targetName: "<pathPrefix>/<shard>/<uuid>.webp" (written by the image processor)
// uuidNewV7 is a seam for tests; production code always uses uuid.NewV7.
var uuidNewV7 = uuid.NewV7

// newImageID generates a UUIDv7 for S3 object naming (time-ordered for
// locality). A generation failure must not be swallowed: the zero UUID it
// would otherwise produce collides across every image in the job, since
// generateS3Keys derives both the shard and the object key from it (BUG-06).
func newImageID() (string, error) {
	id, err := uuidNewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

func generateS3Keys(pathPrefix, imgID string) (rawName string, targetName string) {
	shard := imgID[len(imgID)-2:]
	if pathPrefix != "" {
		rawName = fmt.Sprintf("%s/%s/%s.jpg", pathPrefix, shard, imgID)
		targetName = fmt.Sprintf("%s/%s/%s.webp", pathPrefix, shard, imgID)
	} else {
		rawName = fmt.Sprintf("%s/%s.jpg", shard, imgID)
		targetName = fmt.Sprintf("%s/%s.webp", shard, imgID)
	}
	return rawName, targetName
}
