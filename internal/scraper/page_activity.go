package scraper

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/gatuno/scraper/internal/obs"
	"github.com/mxschmitt/playwright-go"
)

const (
	samplePeriod = 150 * time.Millisecond
	// slowSample is how long a sample takes when the page is too busy to answer,
	// which is work that nothing else shows.
	slowSample = 500 * time.Millisecond

	// settleQuiet only has to cover what a page does without a timer or a
	// request, such as an observer's callback, since those two are tracked.
	settleQuiet = 500 * time.Millisecond
	// extractQuiet comes before a script that reads the page only once.
	extractQuiet = time.Second
	// scrollQuiet outlasts the usual 1-2s delays of infinite scrolls, because a
	// chapter that ends early replaces the good pages it already has.
	scrollQuiet = 2500 * time.Millisecond
	// noMatchQuiet is longer because a chapter without images is a failure.
	noMatchQuiet = 10 * time.Second

	scrollPause = 1500 * time.Millisecond
	// scrollStable is how long the number of images must hold when the page
	// never goes quiet.
	scrollStable = 4 * scrollPause
	scrollLimit  = 30 * scrollPause
)

// trackActivityJS runs before the scripts of the page, so it gets the browser's
// own functions even if the page replaces them. The timers are the only sign of
// a page that renders late without a request.
const trackActivityJS = `
(() => {
	if (window !== window.top) return;
	const now = performance.now.bind(performance);
	const timers = new Map();
	const timesSet = new Map();
	let changes = 0;

	new MutationObserver(records => { changes += records.length; })
		.observe(document, { subtree: true, childList: true, attributes: true, characterData: true });

	const dropFired = () => {
		for (const [id, { due, repeats }] of timers) {
			if (!repeats && due <= now()) timers.delete(id);
		}
	};
	// A proxy still reads as native code to the scripts that check for it.
	const track = (name, repeats) => {
		window[name] = new Proxy(window[name], {
			apply(target, self, args) {
				const id = Reflect.apply(target, self, args);
				const delay = Math.max(Number(args[1]) || 0, 0);
				if (timers.size > 1000) dropFired();
				timers.set(id, { delay, repeats, set: now(), due: now() + delay });
				timesSet.set(delay, (timesSet.get(delay) || 0) + 1);
				return id;
			},
		});
	};
	const untrack = (name) => {
		window[name] = new Proxy(window[name], {
			apply(target, self, args) {
				timers.delete(Number(args[0]));
				return Reflect.apply(target, self, args);
			},
		});
	};
	track('setTimeout', false);
	track('setInterval', true);
	untrack('clearTimeout');
	untrack('clearInterval');

	// Whether a timer that may still change the page fires within waitMs. One
	// that keeps firing in vain is polling, and quietMs sees its next run.
	const timerPending = (waitMs, quietMs) => {
		dropFired();
		for (const { delay, repeats, set, due } of timers.values()) {
			const runs = repeats ? Math.floor((now() - set) / Math.max(delay, 1)) : timesSet.get(delay);
			if (delay <= quietMs && runs >= 5) continue;
			const next = repeats ? set + (runs + 1) * delay : due;
			if (next - now() <= waitMs) return true;
		}
		return false;
	};
	Object.defineProperty(window, Symbol.for('gatuno.activity'), {
		value: { changes: () => changes, timerPending },
	});
})()
`

// sampleActivityJS returns null when the page is still busy, and otherwise what
// must stay the same for it to be quiet.
const sampleActivityJS = `
({ waitMs, quietMs }) => {
	const activity = window[Symbol.for('gatuno.activity')];
	if (!activity || document.readyState !== 'complete') return null;
	if (document.querySelector('meta[http-equiv="refresh" i]')) return null;
	if (activity.timerPending(waitMs, quietMs)) return null;
	const root = document.scrollingElement || document.documentElement;
	return {
		atEnd: scrollY + innerHeight >= root.scrollHeight - 2,
		state: [activity.changes(), root.scrollHeight, Math.round(scrollY)].join(),
	};
}
`

// pageActivity tells when a page is done with what it was doing, so that a wait
// can end before its time is up.
type pageActivity struct {
	page playwright.Page

	inFlight atomic.Int64
	requests atomic.Int64
	// untraceable is set when the page may work without showing any sign of it.
	// Every wait then takes all of its time.
	untraceable atomic.Bool

	lastState  string
	quietSince time.Time
	atEnd      bool
	// unused is what the waits so far did not take of their time. The next one
	// can use it, so that no page has less time in all than with fixed waits.
	unused time.Duration
}

// trackActivity must be called before the navigation.
func trackActivity(ctx context.Context, page playwright.Page) *pageActivity {
	a := &pageActivity{page: page}
	if err := page.AddInitScript(playwright.Script{Content: playwright.String(trackActivityJS)}); err != nil {
		obs.From(ctx).Warn("page activity not tracked, using fixed waits", "error", err)
		a.untraceable.Store(true)
	}

	// Beacons and media can go on forever, and bring no page of a chapter.
	relevant := func(r playwright.Request) bool {
		return r.ResourceType() != "ping" && r.ResourceType() != "media"
	}
	page.OnRequest(func(r playwright.Request) {
		if relevant(r) {
			a.inFlight.Add(1)
			a.requests.Add(1)
		}
	})
	done := func(r playwright.Request) {
		if relevant(r) {
			a.inFlight.Add(-1)
		}
	}
	page.OnRequestFinished(done)
	page.OnRequestFailed(done)
	page.OnWebSocket(func(playwright.WebSocket) { a.untraceable.Store(true) })
	page.OnWorker(func(playwright.Worker) { a.untraceable.Store(true) })
	return a
}

// restart makes the page have to be quiet from now on.
func (a *pageActivity) restart() {
	a.quietSince = time.Now()
}

// sample reports whether the page has been quiet for that long, with nothing
// scheduled until the deadline.
func (a *pageActivity) sample(quiet time.Duration, deadline time.Time) bool {
	start := time.Now()
	result, err := a.page.Evaluate(sampleActivityJS, map[string]any{
		"waitMs":  time.Until(deadline).Milliseconds(),
		"quietMs": quiet.Milliseconds(),
	})
	sampled, _ := result.(map[string]any)
	a.atEnd, _ = sampled["atEnd"].(bool)
	state := fmt.Sprint(sampled["state"], a.requests.Load())

	busy := err != nil || sampled == nil || a.inFlight.Load() > 0 || a.untraceable.Load() || time.Since(start) > slowSample
	if busy || state != a.lastState {
		a.restart()
	}
	a.lastState = state
	return time.Since(a.quietSince) >= quiet
}

// settle waits until the page is quiet, for at most limit plus the unused time.
func (a *pageActivity) settle(ctx context.Context, limit, quiet time.Duration) {
	deadline := time.Now().Add(a.unused + limit)
	for time.Now().Before(deadline) && ctx.Err() == nil && !a.page.IsClosed() {
		if a.sample(quiet, deadline) {
			break
		}
		time.Sleep(min(samplePeriod, time.Until(deadline)))
	}
	a.unused = max(time.Until(deadline), 0)
}

// scrollToEnd scrolls down until the page is quiet at its end, or until the
// number of images holds for scrollStable.
func (a *pageActivity) scrollToEnd(ctx context.Context, images playwright.Locator) error {
	limit := time.Now().Add(a.unused + scrollLimit)
	stableAt := time.Now().Add(a.unused + scrollStable)
	var lastScroll time.Time
	last, most, failures := 0, 0, 0

	for time.Now().Before(limit) && ctx.Err() == nil && !a.page.IsClosed() {
		// Not sooner, since a page can ignore a scroll that comes too close to
		// the last one, and get no other when it is already at the end.
		if time.Since(lastScroll) >= scrollPause {
			lastScroll = time.Now()
			if _, err := a.page.Evaluate(`window.scrollTo(0, document.body?.scrollHeight ?? 0)`); err != nil {
				a.restart()
			}
		}

		count, err := images.Count()
		if err != nil {
			// A navigation makes it fail once, an invalid selector always.
			if failures++; failures == 3 {
				return err
			}
			a.restart()
			continue
		}
		failures = 0
		if count != last {
			last = count
			a.restart()
		}
		if count > most {
			most = count
			if again := time.Now().Add(scrollStable); again.After(stableAt) {
				stableAt = again
			}
		}

		quiet, deadline := noMatchQuiet, limit
		if count > 0 {
			quiet = scrollQuiet
			if count == most && stableAt.Before(limit) {
				deadline = stableAt
			}
		}
		if a.sample(quiet, deadline) && a.atEnd || !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(min(samplePeriod, max(time.Until(deadline), 0)))
	}
	return ctx.Err()
}
