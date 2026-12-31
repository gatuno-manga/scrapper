package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Semaphore interface {
	Acquire(ctx context.Context, domain string) (func(), error)
}

type RedisSemaphore struct {
	rdb            *redis.Client
	maxConcurrency int
	timeout        time.Duration
}

func NewRedisSemaphore(rdb *redis.Client, maxConcurrency int) *RedisSemaphore {
	return &RedisSemaphore{
		rdb:            rdb,
		maxConcurrency: maxConcurrency,
		timeout:        10 * time.Minute, // How long the slot of a process that died stays taken
	}
}

const acquireScript = `
local key = KEYS[1]
local max = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local timeout = tonumber(ARGV[3])
local uuid = ARGV[4]

-- Remove expired sessions (cleanup dead pods)
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

-- Check current active browsers for this domain
local count = redis.call('ZCARD', key)
if count < max then
	redis.call('ZADD', key, now + timeout, uuid)
	redis.call('EXPIRE', key, timeout + 5)
	return 1
else
	return 0
end
`

const releaseScript = `
local key = KEYS[1]
local uuid = ARGV[1]
redis.call('ZREM', key, uuid)
return 1
`

func (s *RedisSemaphore) Acquire(ctx context.Context, domain string) (func(), error) {
	key := fmt.Sprintf("semaphore:browser:%s", domain)
	id := uuid.New().String()
	start := time.Now()

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		now := time.Now().Unix()
		timeoutSecs := int64(s.timeout.Seconds())

		res, err := s.rdb.Eval(ctx, acquireScript, []string{key}, s.maxConcurrency, now, timeoutSecs, id).Result()
		if err != nil {
			return nil, fmt.Errorf("redis eval error (semaphore): %w", err)
		}

		if allowed, ok := res.(int64); ok && allowed == 1 {
			metrics.SemaphoreWaitSeconds.WithLabelValues(metrics.BoundedDomain(domain)).Observe(time.Since(start).Seconds())
			// Acquired successfully
			stopRenewing := s.keepRenewing(ctx, key, id)
			return func() {
				stopRenewing()
				// Use Background context to guarantee release even if parent context timed out
				s.rdb.Eval(context.Background(), releaseScript, []string{key}, id)
			}, nil
		}

		// Not acquired, wait a bit and retry
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			// retry
		}
	}
}

// keepRenewing extends the lease of a held slot until the returned function is
// called. That function waits for a renewal in progress, which would otherwise
// take the slot again after its release.
func (s *RedisSemaphore) keepRenewing(ctx context.Context, key, id string) (stop func()) {
	// A canceled job still uses its browser until it releases the slot.
	renewCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})

	go func() {
		defer close(done)
		ticker := time.NewTicker(s.timeout / 3)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
			}
			_, err := s.rdb.TxPipelined(renewCtx, func(pipe redis.Pipeliner) error {
				pipe.ZAdd(renewCtx, key, redis.Z{Score: float64(time.Now().Add(s.timeout).Unix()), Member: id})
				pipe.Expire(renewCtx, key, s.timeout+5*time.Second)
				return nil
			})
			if err != nil && renewCtx.Err() == nil {
				obs.From(ctx).Warn("semaphore renewal failed", "key", key, "error", err)
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
