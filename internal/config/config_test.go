package config

import (
	"os"
	"testing"
)

func TestLoadConfig(t *testing.T) {
	// Set test environment variables
	os.Setenv("KAFKA_BROKERS", "kafka1:9092,kafka2:9092")
	os.Setenv("STORAGE_ENDPOINT", "minio:9000")
	os.Setenv("BROWSER_POOL_SIZE", "5")
	os.Setenv("STORAGE_SSL", "true")

	defer func() {
		os.Unsetenv("KAFKA_BROKERS")
		os.Unsetenv("STORAGE_ENDPOINT")
		os.Unsetenv("BROWSER_POOL_SIZE")
		os.Unsetenv("STORAGE_SSL")
	}()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}

	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "kafka1:9092" {
		t.Errorf("Expected 2 Kafka brokers, got %v", cfg.KafkaBrokers)
	}

	if cfg.S3Endpoint != "minio:9000" {
		t.Errorf("Expected S3 endpoint minio:9000, got %s", cfg.S3Endpoint)
	}

	if cfg.BrowserPoolSize != 5 {
		t.Errorf("Expected browser pool size 5, got %d", cfg.BrowserPoolSize)
	}

	if cfg.S3UseSSL != true {
		t.Errorf("Expected S3 SSL true, got %v", cfg.S3UseSSL)
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	// Ensure no env vars are set
	os.Unsetenv("KAFKA_BROKERS")
	os.Unsetenv("STORAGE_ENDPOINT")
	os.Unsetenv("BROWSER_POOL_SIZE")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}

	if cfg.KafkaBrokers[0] != "localhost:9092" {
		t.Errorf("Expected default Kafka broker localhost:9092, got %s", cfg.KafkaBrokers[0])
	}

	if cfg.BrowserPoolSize != 2 {
		t.Errorf("Expected default pool size 2, got %d", cfg.BrowserPoolSize)
	}

	if cfg.UploadConcurrency != 4 {
		t.Errorf("Expected default upload concurrency 4, got %d", cfg.UploadConcurrency)
	}

	if cfg.ChapterWorkers != 4 {
		t.Errorf("Expected 4 chapter workers by default, got %d", cfg.ChapterWorkers)
	}

	if cfg.S3Endpoint != "localhost:9000" {
		t.Errorf("Expected default S3 endpoint localhost:9000, got %s", cfg.S3Endpoint)
	}

	if cfg.LogLevel != "info" {
		t.Errorf("Expected default log level info, got %s", cfg.LogLevel)
	}

	if cfg.LogFormat != "json" {
		t.Errorf("Expected default log format json, got %s", cfg.LogFormat)
	}
}

// TestLoadConfig_LogLevelAndFormat guards OBS-02: LOG_LEVEL and LOG_FORMAT
// must be read from the environment so operators can raise verbosity for an
// investigation, or switch to text output for local dev, without a rebuild.
func TestLoadConfig_LogLevelAndFormat(t *testing.T) {
	os.Setenv("LOG_LEVEL", "debug")
	os.Setenv("LOG_FORMAT", "text")
	defer func() {
		os.Unsetenv("LOG_LEVEL")
		os.Unsetenv("LOG_FORMAT")
	}()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}

	if cfg.LogLevel != "debug" {
		t.Errorf("Expected log level debug, got %s", cfg.LogLevel)
	}
	if cfg.LogFormat != "text" {
		t.Errorf("Expected log format text, got %s", cfg.LogFormat)
	}
}

// TestLoadConfig_InvalidValues guards QUAL-02: a malformed or out-of-range
// env var must fail LoadConfig loudly instead of silently falling back to a
// default (e.g. BROWSER_POOL_SIZE=0 would otherwise make the browser-pool
// semaphore permanently unacquirable while the service reports healthy).
func TestLoadConfig_InvalidValues(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{"non-numeric pool size", map[string]string{"BROWSER_POOL_SIZE": "abc"}},
		{"zero pool size", map[string]string{"BROWSER_POOL_SIZE": "0"}},
		{"negative pool size", map[string]string{"BROWSER_POOL_SIZE": "-1"}},
		{"non-numeric chapter workers", map[string]string{"CHAPTER_WORKERS": "abc"}},
		{"zero chapter workers", map[string]string{"CHAPTER_WORKERS": "0"}},
		{"non-numeric cache size", map[string]string{"CACHE_MAX_SIZE_MB": "abc"}},
		{"zero cache size", map[string]string{"CACHE_MAX_SIZE_MB": "0"}},
		{"non-numeric upload concurrency", map[string]string{"UPLOAD_CONCURRENCY": "abc"}},
		{"zero upload concurrency", map[string]string{"UPLOAD_CONCURRENCY": "0"}},
		{"non-numeric write timeout", map[string]string{"KAFKA_WRITE_TIMEOUT": "abc"}},
		{"zero write timeout", map[string]string{"KAFKA_WRITE_TIMEOUT": "0"}},
		{"non-numeric read timeout", map[string]string{"KAFKA_READ_TIMEOUT": "abc"}},
		{"zero read timeout", map[string]string{"KAFKA_READ_TIMEOUT": "0"}},
		{"non-numeric required acks", map[string]string{"KAFKA_REQUIRED_ACKS": "abc"}},
		{"out-of-range required acks", map[string]string{"KAFKA_REQUIRED_ACKS": "2"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				os.Setenv(k, v)
			}
			defer func() {
				for k := range tc.env {
					os.Unsetenv(k)
				}
			}()

			if _, err := LoadConfig(); err == nil {
				t.Errorf("expected LoadConfig to return an error for %v, got nil", tc.env)
			}
		})
	}
}

// The API consumes scraping.covers.failed by this exact name.
func TestLoadConfig_TopicCoversFailed(t *testing.T) {
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.TopicCoversFailed != "scraping.covers.failed" {
		t.Errorf("Expected default topic scraping.covers.failed, got %s", cfg.TopicCoversFailed)
	}

	t.Setenv("TOPIC_COVERS_FAILED", "custom.covers.failed")
	cfg, err = LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.TopicCoversFailed != "custom.covers.failed" {
		t.Errorf("Expected TOPIC_COVERS_FAILED to be honoured, got %s", cfg.TopicCoversFailed)
	}
}
