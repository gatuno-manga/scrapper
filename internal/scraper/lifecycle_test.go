package scraper

import (
	"context"
	"errors"
	"testing"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
)

var errFullDomain = errors.New("domain is full")

// limitRecorder refuses every slot, so that no job reaches the browser.
type limitRecorder struct {
	ratelimit.Semaphore
	limits []int
}

func (r *limitRecorder) Acquire(_ context.Context, _ string, limit int) (func(), error) {
	r.limits = append(r.limits, limit)
	return nil, errFullDomain
}

func TestScraper_EveryPathUsesTheLimitOfTheSite(t *testing.T) {
	for _, path := range scrapePaths {
		t.Run(path.name, func(t *testing.T) {
			semaphore := &limitRecorder{}
			engine := NewScraper(nil, 0, nil, semaphore, nil)

			err := path.run(context.Background(), engine, "https://site.test", models.WebsiteConfig{ConcurrencyLimit: 3})

			if !errors.Is(err, errFullDomain) {
				t.Fatalf("error = %v, want the one of the semaphore", err)
			}
			want := 3
			if path.name == "test script" { // its request names no site
				want = 0
			}
			if len(semaphore.limits) != 1 || semaphore.limits[0] != want {
				t.Errorf("limits = %v, want [%d]", semaphore.limits, want)
			}
		})
	}
}
