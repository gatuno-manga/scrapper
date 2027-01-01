package scraper

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
	"github.com/gatuno/scraper/internal/ratelimit"
	"github.com/mxschmitt/playwright-go"
)

const (
	benchImages       = 25
	benchImageSize    = 500 << 10
	benchImageLatency = 100 * time.Millisecond
)

// TestImageServerProcess is not a test: the benchmark runs it in a process of
// its own, to leave the server out of the measured CPU and memory.
func TestImageServerProcess(t *testing.T) {
	if os.Getenv("BENCH_IMAGE_SERVER") == "" {
		t.Skip("only for BenchmarkScrapeBatchImages")
	}
	image := make([]byte, benchImageSize)
	rand.Read(image)
	copy(image, "\x89PNG\r\n\x1a\n")
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(benchImageLatency)
		w.Write(image)
	}))
	defer ts.Close()
	fmt.Println(ts.URL)
	io.Copy(io.Discard, os.Stdin)
}

func startImageServer(b *testing.B) string {
	b.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestImageServerProcess$")
	cmd.Env = append(os.Environ(), "BENCH_IMAGE_SERVER=1")
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		stdin.Close()
		cmd.Wait()
	})
	address, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		b.Fatal(err)
	}
	return strings.TrimSpace(address)
}

// driverPID finds the Playwright driver, the Node child of this process.
func driverPID(b *testing.B) int {
	b.Helper()
	executables, _ := filepath.Glob("/proc/[0-9]*/exe")
	for _, path := range executables {
		target, _ := os.Readlink(path)
		pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(path)))
		if filepath.Base(target) == "node" && procStat(pid)[1] == strconv.Itoa(os.Getpid()) {
			return pid
		}
	}
	b.Fatal("no Playwright driver among the children")
	return 0
}

// procStat returns the fields of /proc/PID/stat that follow the name.
func procStat(pid int) []string {
	stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	return strings.Fields(string(stat[strings.LastIndex(string(stat), ")")+1:]))
}

func resetPeakMemory(pid int) {
	os.WriteFile(fmt.Sprintf("/proc/%d/clear_refs", pid), []byte("5"), 0)
}

func peakMemoryMB(pid int) float64 {
	status, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	_, rest, _ := strings.Cut(string(status), "VmHWM:")
	kb, _ := strconv.ParseFloat(strings.Fields(rest)[0], 64)
	return kb / 1024
}

// cpuTime counts in clock ticks, which are of 10ms.
func cpuTime(pid int) time.Duration {
	fields := procStat(pid)
	user, _ := strconv.Atoi(fields[11])
	system, _ := strconv.Atoi(fields[12])
	return time.Duration(user+system) * 10 * time.Millisecond
}

// BenchmarkScrapeBatchImages downloads one chapter per iteration, each in a
// browser context of its own and with a full token bucket. Run with:
//
//	go test ./internal/scraper -run '^$' -bench ScrapeBatchImages -benchtime 5x
func BenchmarkScrapeBatchImages(b *testing.B) {
	pool, err := NewBrowserPool("", 1)
	if err != nil {
		b.Skipf("browser pool not available: %v", err)
	}
	defer pool.Close()
	urls := make([]string, benchImages)
	serverURL := startImageServer(b)
	for i := range urls {
		urls[i] = fmt.Sprintf("%s/%d.png", serverURL, i)
	}
	pids := map[string]int{"go": os.Getpid(), "driver": driverPID(b)}
	engine := NewScraper(pool, 0, nil, nil, nil)

	settings := []struct {
		name   string
		config models.WebsiteConfig
	}{
		{"default", models.WebsiteConfig{}},
		{"rate=3,jitter=0", models.WebsiteConfig{DownloadJitterMs: new(int)}},
		{"rate=10,jitter=default", models.WebsiteConfig{RateLimitPerSecond: 10, RateLimitBurst: 10}},
		{"rate=10,jitter=0", models.WebsiteConfig{RateLimitPerSecond: 10, RateLimitBurst: 10, DownloadJitterMs: new(int)}},
		{"rate=unlimited,jitter=0", models.WebsiteConfig{RateLimitPerSecond: 1e6, RateLimitBurst: 1e6, DownloadJitterMs: new(int)}},
	}
	for _, setting := range settings {
		for _, path := range []string{"browser", "direct"} {
			b.Run(setting.name+"/"+path, func(b *testing.B) {
				config := setting.config
				config.UseDirectImageDownload = path == "direct"
				cpu := map[string]time.Duration{}
				for name, pid := range pids {
					resetPeakMemory(pid)
					cpu[name] = cpuTime(pid)
				}
				for b.Loop() {
					engine.limiter = ratelimit.NewMemoryRateLimiter()
					downloadChapter(b, engine, config, urls)
				}
				for name, pid := range pids {
					b.ReportMetric(float64((cpuTime(pid)-cpu[name]).Milliseconds())/float64(b.N), name+"-cpu-ms/op")
					b.ReportMetric(peakMemoryMB(pid), name+"-peak-MB")
				}
			})
		}
	}
}

func downloadChapter(b *testing.B, engine *Scraper, config models.WebsiteConfig, urls []string) {
	b.Helper()
	bCtx, err := engine.pool.NewContextWithOpts(context.Background(), playwright.BrowserNewContextOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer engine.pool.Release(bCtx)
	page, err := bCtx.NewPage()
	if err != nil {
		b.Fatal(err)
	}
	for r := range engine.ScrapeBatchImages(context.Background(), page, config, urls, nil) {
		if r.Error != nil || len(r.Data) != benchImageSize {
			b.Fatalf("image %d: %d bytes, error %v", r.Index, len(r.Data), r.Error)
		}
	}
}
