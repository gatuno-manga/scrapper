// Package flaresolverr obtains Cloudflare clearance from a FlareSolverr server.
package flaresolverr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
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

// ClearanceCookie is the cookie Cloudflare gives to who passes its challenge.
const ClearanceCookie = "cf_clearance"

// Solution is what a browser needs to reuse the clearance: Cloudflare
// challenges again when the cookies come with a different User-Agent.
type Solution struct {
	UserAgent string
	Cookies   []models.Cookie
	// ClearanceExpiry is the zero time when no clearance came or it has no expiry.
	ClearanceExpiry time.Time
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
	Status   string `json:"status"`
	Message  string `json:"message"`
	Solution struct {
		UserAgent string `json:"userAgent"`
		Cookies   []struct {
			models.Cookie
			Expiry float64 `json:"expiry"`
		} `json:"cookies"`
	} `json:"solution"`
}

// Solve opens targetURL in FlareSolverr, through siteProxy when it is not
// nil, and returns the resulting cookies and User-Agent.
//
// It refuses a proxy with credentials. FlareSolverr sets one up through a
// Chrome extension whose files it deletes without waiting for Chrome to load
// them; when Chrome loses that race, it connects directly and FlareSolverr
// still answers "ok" (v3.5.0, one in three with four concurrent requests).
func (c *Client) Solve(ctx context.Context, targetURL string, siteProxy *url.URL) (Solution, error) {
	if siteProxy != nil && siteProxy.User != nil {
		return Solution{}, errors.New("flaresolverr is not reliable with a proxy that needs credentials")
	}

	payload := request{
		Cmd:               "request.get",
		URL:               targetURL,
		MaxTimeout:        maxTimeout.Milliseconds(),
		ReturnOnlyCookies: true,
	}
	if siteProxy != nil {
		payload.Proxy = &proxy{URL: siteProxy.String()}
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

	solution := Solution{UserAgent: res.Solution.UserAgent}
	for _, c := range res.Solution.Cookies {
		solution.Cookies = append(solution.Cookies, c.Cookie)
		if c.Name == ClearanceCookie && c.Expiry > 0 {
			solution.ClearanceExpiry = time.Unix(int64(c.Expiry), 0)
		}
	}
	return solution, nil
}
