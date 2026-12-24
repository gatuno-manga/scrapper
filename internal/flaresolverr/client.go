// Package flaresolverr obtains Cloudflare clearance from a FlareSolverr server.
package flaresolverr

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gatuno/scraper/internal/models"
)

const (
	maxTimeout = 60 * time.Second
	// FlareSolverr counts maxTimeout only after its browser is up, so the HTTP
	// call needs room for the browser to start and to shut down.
	requestTimeout = maxTimeout + 30*time.Second
)

type Client struct {
	baseURL string
	http    *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: requestTimeout},
	}
}

// Solution is what a browser needs to reuse the clearance: Cloudflare
// challenges again when the cookies come with a different User-Agent.
type Solution struct {
	UserAgent string          `json:"userAgent"`
	Cookies   []models.Cookie `json:"cookies"`
}

type proxy struct {
	URL string `json:"url"`
}

type request struct {
	Cmd               string `json:"cmd"`
	URL               string `json:"url"`
	MaxTimeout        int64  `json:"maxTimeout"`
	ReturnOnlyCookies bool   `json:"returnOnlyCookies"`
	Proxy             *proxy `json:"proxy,omitempty"`
}

type response struct {
	Status   string   `json:"status"`
	Message  string   `json:"message"`
	Solution Solution `json:"solution"`
}

// Solve opens targetURL in FlareSolverr, through proxyURL when it is not
// empty, and returns the resulting cookies and User-Agent.
func (c *Client) Solve(ctx context.Context, targetURL, proxyURL string) (Solution, error) {
	payload := request{
		Cmd:               "request.get",
		URL:               targetURL,
		MaxTimeout:        maxTimeout.Milliseconds(),
		ReturnOnlyCookies: true,
	}
	if proxyURL != "" {
		payload.Proxy = &proxy{URL: proxyURL}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return Solution{}, fmt.Errorf("could not encode flaresolverr request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1", bytes.NewReader(body))
	if err != nil {
		return Solution{}, fmt.Errorf("could not create flaresolverr request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return Solution{}, fmt.Errorf("flaresolverr request failed: %w", err)
	}
	defer resp.Body.Close()

	var res response
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return Solution{}, fmt.Errorf("could not decode flaresolverr response (HTTP %d): %w", resp.StatusCode, err)
	}
	if res.Status != "ok" {
		return Solution{}, fmt.Errorf("flaresolverr returned status %q (HTTP %d): %s", res.Status, resp.StatusCode, res.Message)
	}
	if res.Solution.UserAgent == "" {
		return Solution{}, fmt.Errorf("flaresolverr returned no User-Agent")
	}
	return res.Solution, nil
}
