package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/gatuno/scraper/internal/config"
	"github.com/gatuno/scraper/internal/flaresolverr"
	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/gatuno/scraper/internal/scraper"
)

func main() {
	mode := flag.String("mode", "chapter", "Mode: chapter, book, test, json")
	url := flag.String("url", "", "Target URL")
	titleSelector := flag.String("title-sel", "", "Chapter Title selector")
	imagesSelector := flag.String("images-sel", "", "Chapter Images selector")
	script := flag.String("script", "", "JS script for book or test mode")
	bypass := flag.Bool("bypass", false, "Enable Cloudflare bypass")
	useFlareSolverr := flag.Bool("flaresolverr", false, "Solve the Cloudflare challenge with FlareSolverr (only for mode=test)")
	jsonFile := flag.String("file", "", "Path to JSON request file (only for mode=json)")

	flag.Parse()

	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	// Browser Pool
	pool, err := scraper.NewBrowserPool(cfg.BrowserURL, 1)
	if err != nil {
		slog.Error("failed to init Browser Pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	limiter := ratelimit.NewMemoryRateLimiter()
	semaphore := ratelimit.NewMemorySemaphore(2)

	// Scraper
	engine := scraper.NewScraper(pool, 100*1024*1024, limiter, semaphore, flaresolverr.NewClient(cfg.FlareSolverrURL))

	ctx := context.Background()

	if *mode == "json" {
		if *jsonFile == "" {
			slog.Error("file path is required for json mode")
			os.Exit(1)
		}
		data, err := os.ReadFile(*jsonFile)
		if err != nil {
			slog.Error("failed to read file", "error", err)
			os.Exit(1)
		}
		var req models.ScrapingChapterRequest
		if err := json.Unmarshal(data, &req); err != nil {
			slog.Error("failed to unmarshal JSON", "error", err)
			os.Exit(1)
		}

		var wc models.WebsiteConfig
		if req.WebsiteConfig != nil {
			wc = *req.WebsiteConfig
		}

		title, _, results, cleanup, err := engine.ScrapeChapter(ctx, req, wc, nil)
		defer cleanup()
		if err != nil {
			slog.Error("scrape failed", "error", err)
			os.Exit(1)
		}
		fmt.Printf("Title: %s\n", title)
		count := 0
		for res := range results {
			if res.Error != nil {
				fmt.Printf("Image %d error: %v\n", res.Index, res.Error)
			} else {
				fmt.Printf("Image %d: %d bytes\n", res.Index, len(res.Data))
				count++
			}
		}
		fmt.Printf("Successfully scraped %d images\n", count)
		return
	}

	if *url == "" {
		slog.Error("URL is required")
		os.Exit(1)
	}

	switch *mode {
	case "chapter":
		if *titleSelector == "" || *imagesSelector == "" {
			slog.Error("selectors are required for chapter mode")
			os.Exit(1)
		}
		wc := models.WebsiteConfig{
			CloudflareBypass:     *bypass,
			ChapterTitleSelector: *titleSelector,
			Selector:             *imagesSelector,
		}
		req := models.ScrapingChapterRequest{
			TargetURL: *url,
		}
		title, images, _, cleanup, err := engine.ScrapeChapter(ctx, req, wc, nil)
		defer cleanup()
		if err != nil {
			slog.Error("scrape failed", "error", err)
			os.Exit(1)
		}
		fmt.Printf("Title: %s\n", title)
		fmt.Printf("Found %d images\n", len(images))

	case "book":
		if *script == "" {
			slog.Error("script is required for book mode")
			os.Exit(1)
		}
		wc := models.WebsiteConfig{
			CloudflareBypass: *bypass,
		}
		req := models.ScrapingUpdateBookRequest{
			TargetURL:             *url,
			BookInfoExtractScript: *script,
		}
		result, err := engine.ScrapeUpdateBook(ctx, req, wc)
		if err != nil {
			slog.Error("scrape failed", "error", err)
			os.Exit(1)
		}
		fmt.Printf("Book Title: %s\n", result.Title)
		fmt.Printf("Chapters: %d\n", result.Chapters.Len())

	case "test":
		if *script == "" {
			slog.Error("script is required for test mode")
			os.Exit(1)
		}
		req := models.ScrapingTestRequest{
			TargetURL:        *url,
			Script:           *script,
			UseFlareSolverr:  *useFlareSolverr,
			CloudflareBypass: *bypass,
		}
		res, err := engine.ExecuteTestScript(ctx, req)
		if err != nil {
			slog.Error("test failed", "error", err)
			os.Exit(1)
		}
		fmt.Printf("Result: %v\n", res)

	default:
		slog.Error("unknown mode", "mode", *mode)
		os.Exit(1)
	}
}
