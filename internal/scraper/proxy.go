package scraper

import (
	"errors"
	"net/url"
	"strings"

	"github.com/mxschmitt/playwright-go"
)

// parseProxyURL returns nil when the site has no proxy. A URL it cannot parse
// is an error, because going on without the proxy would expose the server's own
// IP. The error leaves the URL out: it may carry a password.
func parseProxyURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, errors.New("invalid proxyUrl in the website config")
	}
	// FlareSolverr's Chrome rejects a proxy address with a path, even a lone
	// slash, and FlareSolverr still answers "ok".
	return &url.URL{Scheme: u.Scheme, User: u.User, Host: u.Host}, nil
}

// playwrightProxy passes the credentials apart from the server, where
// Playwright would drop them.
func playwrightProxy(u *url.URL) *playwright.Proxy {
	proxy := &playwright.Proxy{Server: u.Scheme + "://" + u.Host}
	if u.User != nil {
		password, _ := u.User.Password()
		proxy.Username = playwright.String(u.User.Username())
		proxy.Password = playwright.String(password)
	}
	return proxy
}
