package ratelimit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestSemaphore(t *testing.T) (*RedisSemaphore, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	server.ClockTTL(true)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { rdb.Close() })
	sem := NewRedisSemaphore(rdb, 1)
	sem.timeout = 2 * time.Second
	return sem, server
}

// A long chapter holds its slot for longer than one lease. Losing it would let
// more browsers than allowed open the same site.
func TestRedisSemaphore_KeepsTheSlotUntilRelease(t *testing.T) {
	t.Parallel()
	sem, server := newTestSemaphore(t)
	jobCtx, cancelJob := context.WithCancel(context.Background())
	release, err := sem.Acquire(jobCtx, "example.com")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// On shutdown, a canceled job goes on using its browser until it ends.
	cancelJob()
	time.Sleep(2 * sem.timeout)

	// The key expires 5s after the lease, and would take the slot with it.
	if ttl := server.TTL("semaphore:browser:example.com"); ttl < 5*time.Second {
		t.Errorf("key expires in %v, want it extended with the lease", ttl)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := sem.Acquire(ctx, "example.com"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("second Acquire while the slot is held: got %v, want deadline exceeded", err)
	}

	release()

	ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := sem.Acquire(ctx, "example.com"); err != nil {
		t.Errorf("Acquire after the release: %v", err)
	}
}

func TestRedisSemaphore_ReleaseStopsRenewing(t *testing.T) {
	t.Parallel()
	sem, server := newTestSemaphore(t)
	release, err := sem.Acquire(context.Background(), "example.com")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	release()
	time.Sleep(sem.timeout)

	if keys := server.Keys(); len(keys) != 0 {
		t.Errorf("keys left after the release: %v", keys)
	}
}

// The slot of a process that died must go to someone else.
func TestRedisSemaphore_DeadHolderLosesTheSlot(t *testing.T) {
	t.Parallel()
	sem, server := newTestSemaphore(t)
	server.ZAdd("semaphore:browser:example.com", float64(time.Now().Unix()+1), "dead")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release, err := sem.Acquire(ctx, "example.com")
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	release()
}
