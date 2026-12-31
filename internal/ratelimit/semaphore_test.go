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
	release, err := sem.Acquire(jobCtx, "example.com", 0)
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
	if _, err := sem.Acquire(ctx, "example.com", 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("second Acquire while the slot is held: got %v, want deadline exceeded", err)
	}

	release()

	ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := sem.Acquire(ctx, "example.com", 0); err != nil {
		t.Errorf("Acquire after the release: %v", err)
	}
}

func TestRedisSemaphore_ReleaseStopsRenewing(t *testing.T) {
	t.Parallel()
	sem, server := newTestSemaphore(t)
	release, err := sem.Acquire(context.Background(), "example.com", 0)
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
	release, err := sem.Acquire(ctx, "example.com", 0)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	release()
}

func TestSemaphore_HonoursTheLimitOfTheCaller(t *testing.T) {
	t.Parallel()
	redisSemaphore, server := newTestSemaphore(t)
	otherRdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { otherRdb.Close() })
	memory := NewMemorySemaphore(1)
	tests := []struct {
		name     string
		sem      Semaphore
		replica  Semaphore
		limit    int
		wantFree int
	}{
		{"redis/default", redisSemaphore, NewRedisSemaphore(otherRdb, 1), 0, 1},
		{"redis/site", redisSemaphore, NewRedisSemaphore(otherRdb, 1), 3, 3},
		{"memory/default", memory, memory, 0, 1},
		{"memory/site", memory, memory, 3, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			domain := tt.name
			releases := []func(){}
			for i := range tt.wantFree {
				sem := []Semaphore{tt.sem, tt.replica}[i%2]
				release, ok, err := sem.TryAcquire(ctx, domain, tt.limit)
				if err != nil || !ok {
					t.Fatalf("slot %d of %d: ok = %t, error = %v", i+1, tt.wantFree, ok, err)
				}
				releases = append(releases, release)
			}

			if _, ok, err := tt.replica.TryAcquire(ctx, domain, tt.limit); ok || err != nil {
				t.Errorf("slot above the limit: ok = %t, error = %v", ok, err)
			}
			if _, ok, err := tt.sem.TryAcquire(ctx, "other"+domain, tt.limit); !ok || err != nil {
				t.Errorf("slot of another domain: ok = %t, error = %v", ok, err)
			}
			releases[0]()
			if _, ok, err := tt.replica.TryAcquire(ctx, domain, tt.limit); !ok || err != nil {
				t.Errorf("released slot: ok = %t, error = %v", ok, err)
			}
		})
	}
}

// The chapter dispatcher tries again as soon as a slot is free. A book of the
// same site, which retries every 3s, would never get one.
func TestRedisSemaphore_TryAcquireYieldsToAWaitingJob(t *testing.T) {
	t.Parallel()
	sem, _ := newTestSemaphore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	release, err := sem.Acquire(ctx, "example.com", 0)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	acquired := make(chan func(), 1)
	go func() {
		release, err := sem.Acquire(ctx, "example.com", 0)
		if err != nil {
			t.Errorf("waiting Acquire: %v", err)
		}
		acquired <- release
	}()
	time.Sleep(200 * time.Millisecond)
	release()

	for {
		select {
		case release := <-acquired:
			release()
			if _, ok, err := sem.TryAcquire(ctx, "example.com", 0); !ok || err != nil {
				t.Errorf("TryAcquire with nobody waiting: ok = %t, error = %v", ok, err)
			}
			return
		case <-time.After(10 * time.Millisecond):
			if _, ok, _ := sem.TryAcquire(ctx, "example.com", 0); ok && len(acquired) == 0 {
				t.Fatal("TryAcquire took the slot of the waiting job")
			}
		}
	}
}
