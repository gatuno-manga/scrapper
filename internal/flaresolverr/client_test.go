package flaresolverr

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gatuno/scraper/internal/models"
)

const solvedResponse = `{
	"status": "ok",
	"message": "Challenge solved!",
	"solution": {
		"url": "https://example.com/",
		"status": 200,
		"cookies": [{
			"name": "cf_clearance", "value": "token", "domain": ".example.com", "path": "/",
			"expiry": 1798000000, "httpOnly": true, "secure": true, "sameSite": "None"
		}],
		"userAgent": "solver-agent"
	}
}`

func TestSolve_SendsRequestAndConvertsSolution(t *testing.T) {
	for _, tc := range []struct {
		name      string
		siteProxy *url.URL
		proxy     any
	}{
		{"with proxy", &url.URL{Scheme: "http", Host: "proxy:8888"}, map[string]any{"url": "http://proxy:8888"}},
		{"without proxy", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var method, path, contentType string
			var body map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				method, path, contentType = r.Method, r.URL.Path, r.Header.Get("Content-Type")
				json.NewDecoder(r.Body).Decode(&body)
				w.Write([]byte(solvedResponse))
			}))
			defer srv.Close()

			got, err := NewClient(srv.URL+"/").Solve(context.Background(), "https://example.com/c1", tc.siteProxy)
			if err != nil {
				t.Fatalf("Solve failed: %v", err)
			}

			if method != http.MethodPost || path != "/v1" || contentType != "application/json" {
				t.Errorf("got %s %s (%s), want POST /v1 (application/json)", method, path, contentType)
			}
			if body["cmd"] != "request.get" || body["url"] != "https://example.com/c1" {
				t.Errorf("unexpected command: %v", body)
			}
			if timeout, _ := body["maxTimeout"].(float64); timeout <= 0 {
				t.Errorf("maxTimeout must be positive, got %v", body["maxTimeout"])
			}
			if !reflect.DeepEqual(body["proxy"], tc.proxy) {
				t.Errorf("proxy = %v, want %v", body["proxy"], tc.proxy)
			}

			want := Solution{
				UserAgent: "solver-agent",
				Cookies: []models.Cookie{{
					Name: "cf_clearance", Value: "token", Domain: ".example.com", Path: "/",
					HttpOnly: true, Secure: true, SameSite: "None",
				}},
				ClearanceExpiry: time.Unix(1798000000, 0),
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("solution = %+v, want %+v", got, want)
			}
		})
	}
}

// The caller falls back to the unsolved flow only on an error, so every
// unusable answer has to become one.
func TestSolve_UnusableAnswerIsAnError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		wantErr string
	}{
		{"unsolved challenge", 500, `{"status":"error","message":"Error: Timeout after 60.0 seconds."}`, "Timeout after 60.0 seconds"},
		{"error status with 200", 200, `{"status":"error","message":"nope"}`, "nope"},
		{"not FlareSolverr", 502, `<html>bad gateway</html>`, "502"},
		{"no user agent", 200, `{"status":"ok","solution":{"cookies":[]}}`, "User-Agent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			_, err := NewClient(srv.URL).Solve(context.Background(), "https://example.com", nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want it to mention %q", err, tc.wantErr)
			}
		})
	}
}

// FlareSolverr may skip a proxy that needs credentials and connect directly,
// which exposes the server's IP to the site.
func TestSolve_RefusesProxyWithCredentials(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("FlareSolverr was called")
	}))
	defer srv.Close()
	siteProxy := &url.URL{Scheme: "http", Host: "proxy:8888", User: url.UserPassword("user", "secret")}

	_, err := NewClient(srv.URL).Solve(context.Background(), "https://example.com", siteProxy)
	if err == nil {
		t.Fatal("the proxy was accepted")
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("the error leaks the proxy password: %v", err)
	}
}
