package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// Semaphore bounds how many jobs use a domain at once. A limit below 1 means
// the default of the semaphore.
type Semaphore interface {
	Acquire(ctx context.Context, domain string, limit int) (func(), error)
	// TryAcquire is Acquire without the wait: false means the domain is full.
	TryAcquire(ctx context.Context, domain string, limit int) (func(), bool, error)
}

type RedisSemaphore struct {
	rdb          *redis.Client
	defaultLimit int
	timeout      time.Duration

	mu      sync.Mutex
	waiting map[string]int
}

func NewRedisSemaphore(rdb *redis.Client, defaultLimit int) *RedisSemaphore {
	return &RedisSemaphore{
		rdb:          rdb,
		defaultLimit: defaultLimit,
		timeout:      10 * time.Minute, // How long the slot of a process that died stays taken
		waiting:      make(map[string]int),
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

func (s *RedisSemaphore) Acquire(ctx context.Context, domain string, limit int) (func(), error) {
	start := time.Now()
	s.addWaiting(domain, 1)
	defer s.addWaiting(domain, -1)

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		release, ok, err := s.tryAcquire(ctx, domain, limit)
		if err != nil {
			return nil, err
		}
		if ok {
			metrics.SemaphoreWaitSeconds.WithLabelValues(metrics.BoundedDomain(domain)).Observe(time.Since(start).Seconds())
			return release, nil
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

// TryAcquire leaves the slot to a job of this process that waits in Acquire. A
// caller that tries again as soon as a slot is free would otherwise always win
// it between two retries of that job.
func (s *RedisSemaphore) TryAcquire(ctx context.Context, domain string, limit int) (func(), bool, error) {
	s.mu.Lock()
	contended := s.waiting[domain] > 0
	s.mu.Unlock()
	if contended {
		return nil, false, nil
	}
	return s.tryAcquire(ctx, domain, limit)
}

func (s *RedisSemaphore) addWaiting(domain string, delta int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waiting[domain] += delta
	if s.waiting[domain] == 0 {
		delete(s.waiting, domain)
	}
}

func (s *RedisSemaphore) tryAcquire(ctx context.Context, domain string, limit int) (func(), bool, error) {
	if limit < 1 {
		limit = s.defaultLimit
	}
	key := fmt.Sprintf("semaphore:browser:%s", domain)
	id := uuid.New().String()
	now := time.Now().Unix()
	timeoutSecs := int64(s.timeout.Seconds())

	res, err := s.rdb.Eval(ctx, acquireScript, []string{key}, limit, now, timeoutSecs, id).Result()
	if err != nil {
		return nil, false, fmt.Errorf("redis eval error (semaphore): %w", err)
	}
	if allowed, ok := res.(int64); !ok || allowed != 1 {
		return nil, false, nil
	}

	stopRenewing := s.keepRenewing(ctx, key, id)
	return func() {
		stopRenewing()
		// Use Background context to guarantee release even if parent context timed out
		s.rdb.Eval(context.Background(), releaseScript, []string{key}, id)
	}, true, nil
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
