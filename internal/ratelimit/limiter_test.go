package ratelimit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// waitTogether has the callers wait at the same time, as the download workers do.
func waitTogether(t *testing.T, limiter RateLimiter, domain string, limit Limit, callers int) time.Duration {
	t.Helper()
	start := time.Now()
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			if err := limiter.Wait(context.Background(), domain, limit); err != nil {
				t.Errorf("Wait: %v", err)
			}
		})
	}
	wg.Wait()
	return time.Since(start)
}

func forEachLimiter(t *testing.T, test func(t *testing.T, limiter RateLimiter)) {
	t.Run("redis", func(t *testing.T) {
		t.Parallel()
		rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
		t.Cleanup(func() { rdb.Close() })
		test(t, NewRedisRateLimiter(rdb))
	})
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		test(t, NewMemoryRateLimiter())
	})
}

// Going faster than 3 images per second can get the server's IP blocked, so
// only a site that says so may do it.
func TestRateLimiter_PacesTheCallers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		limit   Limit
		callers int
		want    time.Duration
	}{
		{name: "default burst", callers: 5, want: 0},
		{name: "default rate", callers: 8, want: time.Second},
		{name: "invalid values", limit: Limit{PerSecond: -1, Burst: -1}, callers: 8, want: time.Second},
		{name: "rate and burst of the site", limit: Limit{PerSecond: 40, Burst: 1}, callers: 41, want: time.Second},
		{name: "rate of the site with the default burst", limit: Limit{PerSecond: 10}, callers: 15, want: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			forEachLimiter(t, func(t *testing.T, limiter RateLimiter) {
				elapsed := waitTogether(t, limiter, "example.com", tt.limit, tt.callers)
				if elapsed < tt.want-20*time.Millisecond || elapsed > tt.want+300*time.Millisecond {
					t.Errorf("%d callers took %v, want about %v", tt.callers, elapsed, tt.want)
				}
			})
		})
	}
}

// Two sites may keep their images on the same CDN.
func TestRateLimiter_OverrideDoesNotSpeedUpOtherSites(t *testing.T) {
	t.Parallel()
	forEachLimiter(t, func(t *testing.T, limiter RateLimiter) {
		waitTogether(t, limiter, "cdn.example.com", Limit{PerSecond: 100, Burst: 100}, 50)

		if elapsed := waitTogether(t, limiter, "cdn.example.com", Limit{}, 8); elapsed < 900*time.Millisecond {
			t.Errorf("8 callers with the default limit took %v, want about 1s", elapsed)
		}
	})
}

func TestRateLimiter_CanceledJobStopsWaiting(t *testing.T) {
	t.Parallel()
	forEachLimiter(t, func(t *testing.T, limiter RateLimiter) {
		limit := Limit{PerSecond: 0.01, Burst: 1}
		waitTogether(t, limiter, "example.com", limit, 1)

		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, cancel)
		start := time.Now()
		if err := limiter.Wait(ctx, "example.com", limit); !errors.Is(err, context.Canceled) {
			t.Errorf("got %v, want context canceled", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("returned after %v", elapsed)
		}
	})
}

// A key that expires sooner would forgive the debt, and a later one would only
// take up memory.
func TestRedisRateLimiter_KeyLastsUntilTheBucketIsFull(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer rdb.Close()
	waitTogether(t, NewRedisRateLimiter(rdb), "example.com", Limit{}, 8)

	// 8 tokens at 3 per second, plus the margin of 5s.
	if ttl := server.TTL("rate_limit:domain:example.com"); ttl != 8*time.Second {
		t.Errorf("key expires in %v, want 8s", ttl)
	}
}
