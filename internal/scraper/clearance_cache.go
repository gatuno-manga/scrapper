package scraper

import (
	"context"
	"sync"
	"time"

	"github.com/gatuno/scraper/internal/flaresolverr"
)

const (
	// The clearance cookie lives for up to a year, but Cloudflare honours it
	// for the site's Challenge Passage, 30 minutes by default. The difference
	// is for the job that starts with a clearance about to leave the cache.
	maxClearanceAge = 20 * time.Minute
	clearanceMargin = time.Minute
)

// clearanceKey is what Cloudflare binds a clearance to, besides the User-Agent
// that comes in the solution: the site and the IP the requests leave from.
type clearanceKey struct{ host, proxy string }

// clearance is shared by the jobs of a site, so nothing changes it once done
// is closed.
type clearance struct {
	done     chan struct{}
	solution flaresolverr.Solution
	err      error
	expires  time.Time // zero while the solve is running
}

type clearanceCache struct {
	mu      sync.Mutex
	entries map[clearanceKey]*clearance
	jobs    sync.Map // playwright.BrowserContext -> *clearanceJob
}

// get returns the clearance of key, calling solve when there is none, and
// whether it was already there. Jobs that ask during a solve wait for it. The
// solve outlives a cancelled job: the others need it, and FlareSolverr would
// carry on anyway.
func (c *clearanceCache) get(ctx context.Context, key clearanceKey, solve func(context.Context) (flaresolverr.Solution, error)) (*clearance, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	c.mu.Lock()
	now := time.Now()
	for k, entry := range c.entries {
		if !entry.expires.IsZero() && !now.Before(entry.expires) {
			delete(c.entries, k)
		}
	}
	entry, found := c.entries[key]
	reused := found && !entry.expires.IsZero()
	if !found {
		entry = &clearance{done: make(chan struct{})}
		if c.entries == nil {
			c.entries = map[clearanceKey]*clearance{}
		}
		c.entries[key] = entry
		go c.fill(context.WithoutCancel(ctx), key, entry, solve)
	}
	c.mu.Unlock()

	select {
	case <-entry.done:
		return entry, reused, entry.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

func (c *clearanceCache) fill(ctx context.Context, key clearanceKey, entry *clearance, solve func(context.Context) (flaresolverr.Solution, error)) {
	defer close(entry.done)
	solution, err := solve(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	entry.solution, entry.err = solution, err
	if err != nil {
		delete(c.entries, key)
		return
	}
	entry.expires = clearanceExpiry(time.Now(), solution.ClearanceExpiry)
}

func clearanceExpiry(now, cookieExpiry time.Time) time.Time {
	expires := now.Add(maxClearanceAge)
	if limit := cookieExpiry.Add(-clearanceMargin); !cookieExpiry.IsZero() && limit.Before(expires) {
		return limit
	}
	return expires
}

// drop forgets entry, unless another one has already taken its place.
func (c *clearanceCache) drop(key clearanceKey, entry *clearance) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[key] == entry {
		delete(c.entries, key)
	}
}
