package ratelimit

import (
	"context"
	"net/url"
	"sync"

	"golang.org/x/time/rate"
)

type bucketKey struct {
	domain string
	limit  Limit
}

type MemoryRateLimiter struct {
	limiters sync.Map
}

func NewMemoryRateLimiter() *MemoryRateLimiter {
	return &MemoryRateLimiter{}
}

func (m *MemoryRateLimiter) Wait(ctx context.Context, domain string, limit Limit) error {
	u, err := url.Parse(domain)
	dom := "global"
	if err == nil && u.Host != "" {
		dom = u.Host
	} else if domain != "" {
		dom = domain
	}

	limit = limit.orDefault()
	key := bucketKey{domain: dom, limit: limit}
	var limiter *rate.Limiter
	if l, ok := m.limiters.Load(key); ok {
		limiter = l.(*rate.Limiter)
	} else {
		newLimiter := rate.NewLimiter(rate.Limit(limit.PerSecond), limit.Burst)
		actual, _ := m.limiters.LoadOrStore(key, newLimiter)
		limiter = actual.(*rate.Limiter)
	}

	return limiter.Wait(ctx)
}
