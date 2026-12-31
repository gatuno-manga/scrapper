package scraper

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/mxschmitt/playwright-go"
)

const (
	// screenshotTimeout bounds each element. Playwright's 30s default is too
	// long to spend on a hidden one, since chapters are processed one by one.
	// A page whose own script never yields is left to limitPageWork.
	screenshotTimeout = 10 * time.Second
	// screenshotSettle lets a page that draws on scroll paint the element.
	screenshotSettle = time.Second
	// hiddenTolerance, in pixels, absorbs the rounding of fractional sizes.
	hiddenTolerance = 0.5
)

// deepJS lists an element and its descendants, open shadow roots included.
const deepJS = `
const deep = (n) => [n, ...[...(n.shadowRoot?.children ?? []), ...n.children].flatMap(deep)];
`

// settleElementJS fails when the element is or contains a visible image that is
// broken or still loading, which would otherwise be captured as a blank. An
// image drawn by its CSS background needs no source. A hidden one is waited for,
// since it may show only when it loads, but may fail; a lazy one without a box
// does not load at all. It returns whether the element is still in the page.
const settleElementJS = `
async (node, { settleMs, imageMs }) => {` + deepJS + `
	const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));
	const end = performance.now() + settleMs + imageMs;
	await sleep(settleMs);
	const source = (img) => img.currentSrc || img.src || img.href?.baseVal;
	const hasBox = (img) => img.getClientRects().length > 0;
	const hidden = (img) => !hasBox(img) || getComputedStyle(img).visibility === 'hidden';
	const load = async (img) => {
		while (performance.now() < end) {
			const src = source(img);
			if (!src) {
				if (getComputedStyle(img).backgroundImage !== 'none') return;
				await sleep(100);
				continue;
			}
			try {
				return await img.decode();
			} catch (e) {
				// Also rejects when the page replaces the source, as an onerror
				// fallback does right after this.
				await sleep(100);
				if (source(img) !== src || img.complete === false) continue;
				if (hidden(img)) return;
				throw e;
			}
		}
		throw new Error('image still loading');
	};
	const images = deep(node).filter(n =>
		(n instanceof HTMLImageElement || n instanceof SVGImageElement) &&
		(!hidden(n) || (n.complete === false && (hasBox(n) || n.loading !== 'lazy'))));
	await Promise.race([
		Promise.all(images.map(load)),
		sleep(imageMs).then(() => { throw new Error('image still loading'); }),
	]);
	return node.isConnected;
}
`

// pinSizeJS fixes the current size of the element and its descendants, so that
// they do not grow with the viewport.
const pinSizeJS = `
(node) => {` + deepJS + `
	const sizes = deep(node).map(n => {
		const { width, height } = getComputedStyle(n);
		return { n, width, height };
	});
	for (const { n, ...size } of sizes) {
		for (const [axis, value] of Object.entries(size)) {
			for (const property of [axis, 'min-' + axis, 'max-' + axis]) {
				n.style?.setProperty(property, value, 'important');
			}
		}
	}
}
`

// measureFitJS returns, as JSON, how much of the element's width and height is
// out of sight. The observer accounts for every way an ancestor can clip.
const measureFitJS = `
(node, timeoutMs) => new Promise((resolve, reject) => {
	// A page can replace the observer with one that never answers.
	setTimeout(reject, timeoutMs, new Error('could not measure the element'));
	const observer = new IntersectionObserver(([entry]) => {
		observer.disconnect();
		const { boundingClientRect: box, intersectionRect: seen } = entry;
		resolve(JSON.stringify([box.width - seen.width, box.height - seen.height]));
	});
	observer.observe(node);
})
`

// applyViewport makes the page use the viewport of its context. Browserless
// drives every page with an internal puppeteer that shrinks it to 800x600, and
// Playwright skips a size it believes is already set, so set another one first.
func applyViewport(page playwright.Page) error {
	size := *page.ViewportSize()
	if err := page.SetViewportSize(size.Width, size.Height+1); err != nil {
		return err
	}
	return page.SetViewportSize(size.Width, size.Height)
}

// captureElements screenshots the first count elements of locators, one at a
// time because they share the page.
func captureElements(ctx context.Context, locators playwright.Locator, count int, beforeEach func()) <-chan ImageResult {
	results := make(chan ImageResult, count)

	go func() {
		defer close(results)
		for i := 0; i < count; i++ {
			if err := ctx.Err(); err != nil {
				results <- ImageResult{Index: i, Error: err}
				continue
			}
			beforeEach()
			data, err := captureElement(locators.Nth(i))
			results <- ImageResult{Index: i, Data: data, Error: err}
		}
	}()

	return results
}

func captureElement(element playwright.Locator) ([]byte, error) {
	page, err := element.Page()
	if err != nil {
		return nil, err
	}
	// Every element is captured from the same viewport, since its size may
	// depend on it.
	original := *page.ViewportSize()
	defer page.SetViewportSize(original.Width, original.Height)
	c := &elementCapture{element: element, page: page, deadline: time.Now().Add(screenshotTimeout)}

	// Screenshot also scrolls and grows the viewport, but captures at once,
	// before the page can draw the element or react to the resize.
	if _, _, err := c.fit(); err != nil {
		return nil, err
	}
	replaced := false
	for {
		connected, err := c.settle()
		if err != nil {
			return nil, err
		}
		if !connected && !replaced {
			// The new element has to settle too, but only once: some pages never
			// stop replacing it.
			replaced = true
			continue
		}
		// Loading can change the size of the element.
		resized, clipped, err := c.fit()
		if err != nil {
			return nil, err
		}
		if resized {
			continue
		}
		if clipped {
			return nil, errors.New("element is clipped by its container")
		}
		var data []byte
		err = c.retry(func() (err error) {
			data, err = element.Screenshot(playwright.LocatorScreenshotOptions{
				// Finishes the fade-in of an image that has just loaded.
				Animations: playwright.ScreenshotAnimationsDisabled,
				Timeout:    c.remainingMs(),
			})
			return err
		})
		return data, err
	}
}

type elementCapture struct {
	element  playwright.Locator
	page     playwright.Page
	deadline time.Time
	settled  bool
	pinned   bool
}

// remainingMs is never 0, which Playwright takes as no timeout.
func (c *elementCapture) remainingMs() *float64 {
	return playwright.Float(float64(max(time.Until(c.deadline).Milliseconds(), 1)))
}

func (c *elementCapture) settle() (connected bool, err error) {
	result, err := c.element.Evaluate(settleElementJS, map[string]interface{}{
		"settleMs": screenshotSettle.Milliseconds(),
		"imageMs":  *c.remainingMs() - float64(screenshotSettle.Milliseconds()),
	}, playwright.LocatorEvaluateOptions{Timeout: c.remainingMs()})
	c.settled = true
	connected, _ = result.(bool)
	return connected, err
}

// fit scrolls to the element and grows the viewport until all of it shows. When
// that does not help, either the element grows too, and its size is pinned, or
// its container has a fixed size and clips it.
func (c *elementCapture) fit() (resized, clipped bool, err error) {
	missing, err := c.measure()
	if err != nil {
		return false, false, err
	}
	for axis := range missing {
		original := *c.page.ViewportSize()
		for missing[axis] > hiddenTolerance {
			before := missing[axis]
			size := *c.page.ViewportSize()
			if axis == 0 {
				size.Width += int(math.Ceil(before))
			} else {
				size.Height += int(math.Ceil(before))
			}
			resized = true
			if missing, err = c.resize(size); err != nil {
				return false, false, err
			}
			if missing[axis] > 0.9*before && c.settled {
				// The page may react to the resize late.
				time.Sleep(screenshotSettle)
				if missing, err = c.measure(); err != nil {
					return false, false, err
				}
			}
			if missing[axis] <= 0.9*before {
				continue
			}

			if missing, err = c.resize(original); err != nil {
				return false, false, err
			}
			if !c.settled {
				// Pinning now would fix the size of images still to load.
				break
			}
			if c.pinned {
				return false, true, nil
			}
			if _, err := c.element.Evaluate(pinSizeJS, nil, playwright.LocatorEvaluateOptions{
				Timeout: c.remainingMs(),
			}); err != nil {
				return false, false, err
			}
			c.pinned = true
		}
	}
	return resized, max(missing[0], missing[1]) > hiddenTolerance, nil
}

func (c *elementCapture) resize(size playwright.Size) (missing [2]float64, err error) {
	if err := c.page.SetViewportSize(size.Width, size.Height); err != nil {
		return missing, err
	}
	return c.measure()
}

// retry runs try until it succeeds or the time is up, because the page can
// replace the element halfway, as one that rebuilds itself on resize does.
func (c *elementCapture) retry(try func() error) error {
	for {
		err := try()
		if err == nil || errors.Is(err, playwright.ErrTargetClosed) || time.Now().After(c.deadline) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *elementCapture) measure() (missing [2]float64, err error) {
	err = c.retry(func() (err error) {
		missing, err = c.tryMeasure()
		return err
	})
	return missing, err
}

func (c *elementCapture) tryMeasure() (missing [2]float64, err error) {
	if err := c.element.ScrollIntoViewIfNeeded(playwright.LocatorScrollIntoViewIfNeededOptions{
		Timeout: c.remainingMs(),
	}); err != nil {
		return missing, err
	}
	result, err := c.element.Evaluate(measureFitJS, *c.remainingMs(), playwright.LocatorEvaluateOptions{
		Timeout: c.remainingMs(),
	})
	if err != nil {
		return missing, err
	}
	text, _ := result.(string)
	err = json.Unmarshal([]byte(text), &missing)
	return missing, err
}
