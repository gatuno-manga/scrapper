package scraper

import (
	"context"
	"fmt"
	"net/url"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/obs"
	"github.com/mxschmitt/playwright-go"
)

// runChapterScript returns the image URLs that the site's ChapterExtractScript
// gets from its API, in reading order, without loading the site's frontend.
func (s *Scraper) runChapterScript(ctx context.Context, page playwright.Page, bCtx playwright.BrowserContext, config models.WebsiteConfig, targetURL string) ([]string, error) {
	if err := s.limiter.Wait(ctx, extractDomain(targetURL), rateLimit(config)); err != nil {
		return nil, err
	}

	limit := closeAfter(ctx, bCtx, targetURL, s.chapterScriptLimit)
	defer limit.Stop()

	applySiteIdentity(ctx, page, bCtx, config, targetURL)
	if err := openEmptyPage(page, targetURL); err != nil {
		return nil, fmt.Errorf("could not open the page of the chapter script: %w", err)
	}

	obs.From(ctx).Info("executing chapter script", "target_url", targetURL)
	scriptArgs := map[string]any{"targetUrl": targetURL}
	result, err := page.Evaluate(config.ChapterExtractScript, scriptArgs)
	finished := limit.Stop()
	if finished && s.renewClearance(ctx, page) {
		limit.Reset(s.chapterScriptLimit)
		result, err = page.Evaluate(config.ChapterExtractScript, scriptArgs)
		finished = limit.Stop()
	}
	if !finished {
		return nil, fmt.Errorf("chapter script did not finish in %s", s.chapterScriptLimit)
	}
	if err != nil {
		return nil, fmt.Errorf("chapter script failed: %w", err)
	}
	return imageURLs(result)
}

// openEmptyPage puts the page at targetURL without any request to the site.
// From about:blank, the script's requests would not carry the site's cookies,
// and the downloads would have no Referer.
func openEmptyPage(page playwright.Page, targetURL string) error {
	const everyURL = "**/*"
	// The empty icon keeps the browser from asking the site for /favicon.ico.
	const emptyPage = `<!DOCTYPE html><link rel="icon" href="data:,">`
	err := page.Route(everyURL, func(route playwright.Route) {
		route.Fulfill(playwright.RouteFulfillOptions{
			ContentType: playwright.String("text/html"),
			Body:        emptyPage,
		})
	})
	if err != nil {
		return err
	}
	if _, err := page.Goto(targetURL); err != nil {
		return err
	}
	return page.Unroute(everyURL)
}

func imageURLs(result any) ([]string, error) {
	items, ok := result.([]any)
	if !ok {
		return nil, fmt.Errorf("chapter script must return an array of image URLs, got %T", result)
	}
	urls := make([]string, 0, len(items))
	for i, item := range items {
		raw, _ := item.(string)
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("chapter script returned an item that is not an absolute http(s) URL: index %d, value %v", i, item)
		}
		urls = append(urls, raw)
	}
	return urls, nil
}
