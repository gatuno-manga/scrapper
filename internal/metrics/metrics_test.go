package metrics

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// TestBoundedDomain guards OBS-04's own cardinality warning: "domain" is
// derived from scrape-target URLs (attacker/operator-influenced input), so
// without a cap a feed of distinct domains would grow Prometheus label
// cardinality without bound.
func TestBoundedDomain(t *testing.T) {
	seenDomains = make(map[string]struct{}, maxDomainLabels)

	for i := 0; i < maxDomainLabels; i++ {
		domain := fmt.Sprintf("site-%d.example", i)
		if got := BoundedDomain(domain); got != domain {
			t.Fatalf("expected domain %d to keep its own label, got %q", i, got)
		}
	}

	if got := BoundedDomain("overflow.example"); got != "other" {
		t.Errorf("expected the %dth distinct domain to collapse to \"other\", got %q", maxDomainLabels+1, got)
	}

	// A domain already seen before the cap was hit must keep its own label.
	if got := BoundedDomain("site-0.example"); got != "site-0.example" {
		t.Errorf("expected a previously-seen domain to keep its own label, got %q", got)
	}
}

// The slowest phases take from 10s to minutes. In the default buckets they all
// land in +Inf, and no quantile can tell them apart.
func TestPhaseDuration_BucketsCoverSlowPhases(t *testing.T) {
	PhaseDurationSeconds.DeleteLabelValues("buckets-test")
	PhaseDurationSeconds.WithLabelValues("buckets-test").Observe(16)
	PhaseDurationSeconds.WithLabelValues("buckets-test").Observe(90)

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{
		`scraper_phase_duration_seconds_bucket{phase="buckets-test",le="15"} 0`,
		`scraper_phase_duration_seconds_bucket{phase="buckets-test",le="20"} 1`,
		`scraper_phase_duration_seconds_bucket{phase="buckets-test",le="90"} 2`,
	} {
		if !strings.Contains(rec.Body.String(), want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
}

// A chapter job takes close to a minute, which the default buckets report as
// +Inf along with every slower one.
func TestJobDuration_BucketsCoverChapterJobs(t *testing.T) {
	JobDurationSeconds.DeleteLabelValues("buckets-test")
	JobDurationSeconds.WithLabelValues("buckets-test").Observe(50)
	JobDurationSeconds.WithLabelValues("buckets-test").Observe(170)

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{
		`scraper_job_duration_seconds_bucket{topic="buckets-test",le="45"} 0`,
		`scraper_job_duration_seconds_bucket{topic="buckets-test",le="60"} 1`,
		`scraper_job_duration_seconds_bucket{topic="buckets-test",le="180"} 2`,
	} {
		if !strings.Contains(rec.Body.String(), want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
}
