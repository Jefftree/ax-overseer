// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package runnerproxy provides an HTTP/1.1, chunked-streaming, and WebSocket
// reverse proxy from AX runner's port 80 (/v1/*) to the loopback factory daemon.
package runnerproxy

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"
)

// DefaultTargetURL is the loopback address where `factory daemon` serves taskapi.
const DefaultTargetURL = "http://127.0.0.1:49990"

// Proxy forwards /v1/* HTTP requests (including live chunked streams and
// HTTP 101 WebSocket upgrades) to the configured upstream URL.
type Proxy struct {
	target  *url.URL
	reverse *httputil.ReverseProxy
}

// New constructs a Proxy targeting targetURL (or DefaultTargetURL if empty).
func New(targetURL string) (*Proxy, error) {
	if targetURL == "" {
		targetURL = DefaultTargetURL
	}
	u, err := url.Parse(targetURL)
	if err != nil {
		return nil, fmt.Errorf("parsing runner proxy target %q: %w", targetURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("runner proxy target %q must use http or https scheme", targetURL)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("runner proxy target %q must specify a host", targetURL)
	}

	// Force HTTP/1.1 to the loopback daemon so Upgrade (HTTP 101 WebSocket) and
	// unbuffered chunked streaming work reliably without H2 framing interference.
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          map[string]func(string, *tls.Conn) http.RoundTripper{},
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(u)
			pr.SetXForwarded()
		},
		Transport:     transport,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			slog.Warn("runner proxy upstream error",
				"method", r.Method,
				"path", r.URL.Path,
				"target", u.String(),
				"error", err,
			)
			http.Error(w, fmt.Sprintf("factory daemon upstream unavailable: %v", err), http.StatusBadGateway)
		},
	}

	return &Proxy{
		target:  u,
		reverse: rp,
	}, nil
}

// ServeHTTP forwards /v1 and /v1/* requests to the loopback factory daemon and
// returns 404 for any other path.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1" && !strings.HasPrefix(r.URL.Path, "/v1/") {
		http.NotFound(w, r)
		return
	}
	p.reverse.ServeHTTP(w, r)
}
