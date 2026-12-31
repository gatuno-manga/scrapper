package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/gatuno/scraper/internal/metrics"
	"github.com/redis/go-redis/v9"
)

type RateLimiter interface {
	Wait(ctx context.Context, domain string, limit Limit) error
}

// Limit is the token bucket of a domain. Sites with different limits for the
// same domain do not share the bucket. Fields that are not positive take the
// value of defaultLimit.
type Limit struct {
	PerSecond float64
	Burst     int
}

var defaultLimit = Limit{PerSecond: 3, Burst: 5}

func (l Limit) orDefault() Limit {
	if l.PerSecond <= 0 {
		l.PerSecond = defaultLimit.PerSecond
	}
	if l.Burst <= 0 {
		l.Burst = defaultLimit.Burst
	}
	return l
}

type RedisRateLimiter struct {
	rdb *redis.Client
}

func NewRedisRateLimiter(rdb *redis.Client) *RedisRateLimiter {
	return &RedisRateLimiter{rdb: rdb}
}

// tokenBucketScript takes a token, on credit if there is none, and returns the
// microseconds until it is due. The debt queues the callers, so a token is
// never left waiting for the next poll of one of them.
// It uses Redis TIME to avoid clock drift between clients.
const tokenBucketScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local redis_time = redis.call('TIME')
local now = tonumber(redis_time[1]) + (tonumber(redis_time[2]) / 1000000)

local last_tokens = tonumber(redis.call("hget", key, "tokens"))
if last_tokens == nil then
  last_tokens = capacity
end

local last_refreshed = tonumber(redis.call("hget", key, "timestamp"))
if last_refreshed == nil then
  last_refreshed = now
end

local delta = math.max(0, now-last_refreshed)
local filled_tokens = math.min(capacity, last_tokens+(delta*rate))
local new_tokens = filled_tokens - requested

redis.call("hset", key, "tokens", new_tokens)
redis.call("hset", key, "timestamp", now)
redis.call("expire", key, math.ceil((capacity-new_tokens)/rate) + 5)

return math.ceil(math.max(0, -new_tokens) / rate * 1000000)
`

func (l *RedisRateLimiter) Wait(ctx context.Context, domain string, limit Limit) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	start := time.Now()
	limit = limit.orDefault()

	key := fmt.Sprintf("rate_limit:domain:%s", domain)
	if limit != defaultLimit {
		key = fmt.Sprintf("%s:%g:%d", key, limit.PerSecond, limit.Burst)
	}

	waitMicros, err := l.rdb.Eval(ctx, tokenBucketScript, []string{key}, limit.PerSecond, limit.Burst, 1).Int64()
	if err != nil {
		return fmt.Errorf("redis eval error: %w", err)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(waitMicros) * time.Microsecond):
	}
	metrics.RateLimitWaitSeconds.WithLabelValues(metrics.BoundedDomain(domain)).Observe(time.Since(start).Seconds())
	return nil
}
