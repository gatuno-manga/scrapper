package ratelimit

import (
	"context"
	"sync"
)

type MemorySemaphore struct {
	defaultLimit int

	mu    sync.Mutex
	held  map[string]int
	freed chan struct{} // closed and replaced on every release
}

func NewMemorySemaphore(defaultLimit int) *MemorySemaphore {
	return &MemorySemaphore{
		defaultLimit: defaultLimit,
		held:         make(map[string]int),
		freed:        make(chan struct{}),
	}
}

func (m *MemorySemaphore) Acquire(ctx context.Context, domain string, limit int) (func(), error) {
	for {
		release, freed := m.tryAcquire(domain, limit)
		if release != nil {
			return release, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-freed:
		}
	}
}

func (m *MemorySemaphore) TryAcquire(_ context.Context, domain string, limit int) (func(), bool, error) {
	release, _ := m.tryAcquire(domain, limit)
	return release, release != nil, nil
}

// tryAcquire returns, when the domain is full, a channel that is closed when a
// slot of any domain is released.
func (m *MemorySemaphore) tryAcquire(domain string, limit int) (release func(), freed <-chan struct{}) {
	if limit < 1 {
		limit = m.defaultLimit
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held[domain] >= limit {
		return nil, m.freed
	}
	m.held[domain]++
	return sync.OnceFunc(func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.held[domain]--
		close(m.freed)
		m.freed = make(chan struct{})
	}), nil
}
