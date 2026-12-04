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

package runnerproxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProxy_GetAndPost(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/version":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"api":1,"sessions":1,"terminals":1}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"echo":  string(body),
				"query": r.URL.RawQuery,
				"hdr":   r.Header.Get("X-Custom-Header"),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	proxy, err := New(upstream.URL)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	frontend := httptest.NewServer(proxy)
	defer frontend.Close()

	// Normal GET /v1/version
	resp, err := http.Get(frontend.URL + "/v1/version")
	if err != nil {
		t.Fatalf("GET /v1/version error = %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", resp.StatusCode)
	}
	gotBody, _ := io.ReadAll(resp.Body)
	if string(gotBody) != `{"api":1,"sessions":1,"terminals":1}` {
		t.Fatalf("GET body = %q", string(gotBody))
	}

	// Normal POST /v1/tasks?dryRun=1
	req, err := http.NewRequest(http.MethodPost, frontend.URL+"/v1/tasks?dryRun=1", bytes.NewBufferString(`{"recipe":"fix"}`))
	if err != nil {
		t.Fatalf("NewRequest error = %v", err)
	}
	req.Header.Set("X-Custom-Header", "overseer-test")
	postResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/tasks error = %v", err)
	}
	defer postResp.Body.Close()
	if postResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status = %d, want 201", postResp.StatusCode)
	}
	var payload map[string]string
	if err := json.NewDecoder(postResp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode POST response: %v", err)
	}
	if payload["echo"] != `{"recipe":"fix"}` || payload["query"] != "dryRun=1" || payload["hdr"] != "overseer-test" {
		t.Fatalf("unexpected POST payload: %+v", payload)
	}

	// Non-/v1 path is rejected locally with 404.
	missResp, err := http.Get(frontend.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz error = %v", err)
	}
	defer missResp.Body.Close()
	if missResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /readyz status = %d, want 404", missResp.StatusCode)
	}
}

func TestProxy_LiveChunkedStreamingFlushesBeforeEOF(t *testing.T) {
	releaseSecondChunk := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tasks/t1/log" {
			http.NotFound(w, r)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "chunk-1")
		flusher.Flush()

		select {
		case <-releaseSecondChunk:
		case <-r.Context().Done():
			return
		}
		_, _ = fmt.Fprintln(w, "chunk-2")
		flusher.Flush()
	}))
	defer upstream.Close()

	proxy, err := New(upstream.URL)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	frontend := httptest.NewServer(proxy)
	defer frontend.Close()

	resp, err := http.Get(frontend.URL + "/v1/tasks/t1/log?follow=true")
	if err != nil {
		t.Fatalf("GET streaming log error = %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	firstLineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		line, rerr := reader.ReadString('\n')
		if rerr != nil {
			errCh <- rerr
			return
		}
		firstLineCh <- line
	}()

	// Chunk 1 must arrive while upstream is still blocked before EOF.
	select {
	case err := <-errCh:
		t.Fatalf("reading chunk 1 failed: %v", err)
	case line := <-firstLineCh:
		if line != "chunk-1\n" {
			t.Fatalf("chunk 1 = %q, want %q", line, "chunk-1\n")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first streamed chunk before EOF")
	}

	close(releaseSecondChunk)

	line2, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading chunk 2 failed: %v", err)
	}
	if line2 != "chunk-2\n" {
		t.Fatalf("chunk 2 = %q, want %q", line2, "chunk-2\n")
	}
}

func TestProxy_HTTP101WebSocketBidirectionalTunnel(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/terminals/term-1/attach" {
			http.NotFound(w, r)
			return
		}
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "expected websocket upgrade", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Sec-WebSocket-Key") == "" {
			http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
			return
		}

		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: dummy-accept\r\n\r\n")
		_ = brw.Flush()

		// Bidirectional echo loop over the upgraded tunnel.
		for {
			line, err := brw.ReadString('\n')
			if err != nil {
				return
			}
			_, _ = brw.WriteString("echo:" + line)
			if err := brw.Flush(); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()

	proxy, err := New(upstream.URL)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	frontend := httptest.NewServer(proxy)
	defer frontend.Close()

	addr := strings.TrimPrefix(frontend.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial frontend: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	reqRaw := "GET /v1/terminals/term-1/attach?offset=0 HTTP/1.1\r\n" +
		"Host: " + addr + "\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
	if _, err := io.WriteString(conn, reqRaw); err != nil {
		t.Fatalf("write upgrade request: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read upgrade response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status = %d, want 101", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		t.Fatalf("response Upgrade header = %q, want websocket", resp.Header.Get("Upgrade"))
	}

	// Verify bidirectional traffic across the hijacked 101 tunnel.
	for _, msg := range []string{"hello-pty\n", "resize-80x24\n"} {
		if _, err := io.WriteString(conn, msg); err != nil {
			t.Fatalf("write tunnel message %q: %v", msg, err)
		}
		got, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read tunnel reply for %q: %v", msg, err)
		}
		want := "echo:" + msg
		if got != want {
			t.Fatalf("tunnel reply = %q, want %q", got, want)
		}
	}
}

func TestProxy_UpstreamUnavailableReturns502(t *testing.T) {
	// Bind and immediately close a listener so the port is guaranteed unused.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedAddr := lis.Addr().String()
	_ = lis.Close()

	proxy, err := New("http://" + closedAddr)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	frontend := httptest.NewServer(proxy)
	defer frontend.Close()

	resp, err := http.Get(frontend.URL + "/v1/version")
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
}
