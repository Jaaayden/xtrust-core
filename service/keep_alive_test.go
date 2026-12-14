package service

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPKeepAliveDrainsBodyAndReusesConnection(t *testing.T) {
	requests := make(chan struct{}, 2)
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 4096)))
		requests <- struct{}{}
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	ticks := make(chan time.Time, 1)
	done := make(chan struct{})
	go func() {
		runHTTPKeepAlive(ctx, server.Client(), server.URL, ticks)
		close(done)
	}()

	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("first keepalive request did not arrive")
	}
	ticks <- time.Now()
	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("second keepalive request did not arrive")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("keepalive loop did not stop")
	}

	if got := connections.Load(); got != 1 {
		t.Fatalf("TCP connections for two keepalive requests = %d, want 1", got)
	}
}

func TestHTTPKeepAliveReportsTimeoutAndSuccessCallbacks(t *testing.T) {
	var call atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if call.Add(1) == 1 {
			time.Sleep(150 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	type result struct {
		ok         bool
		statusCode int
		hasErr     bool
	}
	results := make(chan result, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ticks := make(chan time.Time, 1)

	done := make(chan struct{})
	go func() {
		runHTTPKeepAliveWithOptions(ctx, server.Client(), server.URL, 40*time.Millisecond, ticks, KeepAliveCallbacks{
			OnResult: func(ok bool, statusCode int, _ time.Duration, err error) {
				results <- result{ok: ok, statusCode: statusCode, hasErr: err != nil}
			},
		})
		close(done)
	}()

	var first result
	select {
	case first = <-results:
	case <-time.After(time.Second):
		t.Fatal("expected timeout keepalive callback")
	}
	if first.ok || !first.hasErr {
		t.Fatalf("first result = %+v, want ok=false with error", first)
	}

	ticks <- time.Now()
	var second result
	select {
	case second = <-results:
	case <-time.After(time.Second):
		t.Fatal("expected success keepalive callback")
	}
	if !second.ok || second.statusCode != http.StatusOK || second.hasErr {
		t.Fatalf("second result = %+v, want ok=true statusCode=200", second)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("keepalive loop did not stop")
	}
}
