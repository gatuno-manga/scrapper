package scraper

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mxschmitt/playwright-go"
)

func TestBrowserPool_Concurrency(t *testing.T) {
	pool, err := NewBrowserPool("", 2) 
	if err != nil {
		t.Skipf("Skipping BrowserPool test: could not init pool: %v", err)
		return
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Acquire first
	ctx1, err := pool.NewContextWithOpts(ctx, defaultContextOptions())
	if err != nil {
		t.Fatalf("Failed to acquire 1: %v", err)
	}

	// 2. Acquire second
	ctx2, err := pool.NewContextWithOpts(ctx, defaultContextOptions())
	if err != nil {
		t.Fatalf("Failed to acquire 2: %v", err)
	}

	// 3. Third acquire should timeout
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer timeoutCancel()
	_, err = pool.NewContextWithOpts(timeoutCtx, defaultContextOptions())
	if err == nil {
		t.Error("Expected timeout for third acquire, but got context")
	}

	// 4. Release one and try again
	pool.Release(ctx1)
	ctx3, err := pool.NewContextWithOpts(ctx, defaultContextOptions())
	if err != nil {
		t.Fatalf("Failed to acquire after release: %v", err)
	}
	if ctx3 == nil {
		t.Error("Got nil context after release")
	}

	pool.Release(ctx2)
	pool.Release(ctx3)
}

// TestBrowserPool_NewContextWithOpts_ReleasesSlot guards against BUG-01: a
// browser-pool slot acquired through NewContextWithOpts must be
// returned by Release, whatever its options. Before the fix, ScrapeChapter's
// cleanup closure called bCtx.Close() directly for these contexts instead of
// going through Release, so the semaphore slot was never drained and the
// pool exhausted permanently after poolSize such requests.
func TestBrowserPool_NewContextWithOpts_ReleasesSlot(t *testing.T) {
	const poolSize = 2
	pool, err := NewBrowserPool("", poolSize)
	if err != nil {
		t.Skipf("Skipping BrowserPool test: could not init pool: %v", err)
		return
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	customOpts := playwright.BrowserNewContextOptions{
		UserAgent: playwright.String("test-agent"),
	}

	acquired := make([]playwright.BrowserContext, 0, poolSize)
	for i := 0; i < poolSize; i++ {
		bCtx, err := pool.NewContextWithOpts(ctx, customOpts)
		if err != nil {
			t.Fatalf("NewContextWithOpts %d failed: %v", i, err)
		}
		acquired = append(acquired, bCtx)
	}

	// Pool is now at capacity; a further call must not block indefinitely.
	fullCtx, fullCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer fullCancel()
	if _, err := pool.NewContextWithOpts(fullCtx, customOpts); err == nil {
		t.Fatal("expected error when pool is at capacity")
	}

	// Release every slot the way ScrapeChapter's fixed cleanup closure does
	// (unconditionally through pool.Release, regardless of custom context).
	for _, bCtx := range acquired {
		pool.Release(bCtx)
	}

	// If Release drained the semaphore correctly, a new context must open
	// immediately instead of blocking until context cancellation.
	acquireCtx, acquireCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer acquireCancel()
	bCtx, err := pool.NewContextWithOpts(acquireCtx, defaultContextOptions())
	if err != nil {
		t.Fatalf("a new context after releasing custom ones should not block/fail: %v", err)
	}
	pool.Release(bCtx)
}

// Every job shares one connection, so a session limit would cut whatever is
// running when it is reached.
func TestBrowserPool_AsksBrowserlessForNoSessionLimit(t *testing.T) {
	var query url.Values
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query()
		http.NotFound(w, r)
	}))
	defer ts.Close()

	_, err := NewBrowserPool("ws"+strings.TrimPrefix(ts.URL, "http"), 1)
	if err == nil || !strings.Contains(err.Error(), "could not connect to browserless") {
		t.Skipf("playwright driver not available: %v", err)
	}

	if got := query.Get("timeout"); got != "0" {
		t.Errorf("timeout = %q, want 0", got)
	}
}
