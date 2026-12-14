package service

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type staticResolver struct{}

func (staticResolver) Resolve(ctx context.Context, name string) (context.Context, net.IP, error) {
	return ctx, net.IPv4(10, 10, 10, 10), nil
}

func startTestSocks5Server(t *testing.T, healthy *atomic.Bool, dialed *atomic.Int32) string {
	t.Helper()
	srv := newSocks5Server(
		Socks5Options{
			HealthCheckDomain: "xtrust.health.invalid",
			HealthCheck:       func() bool { return healthy.Load() },
		},
		func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialed.Add(1)
			c1, c2 := net.Pipe()
			go func() {
				defer c2.Close()
				_, _ = io.WriteString(c2, "ECHO_OK")
			}()
			return &healthCheckPipeConn{Conn: c1}, nil
		},
		staticResolver{},
	)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		_ = srv.Serve(&tcpNoDelayListener{Listener: ln})
	}()
	return ln.Addr().String()
}

func socks5ConnectDomain(t *testing.T, proxyAddr, domain string, port uint16) (net.Conn, byte) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		t.Fatal(err)
	}
	methodResp := make([]byte, 2)
	if _, err := io.ReadFull(conn, methodResp); err != nil {
		t.Fatal(err)
	}
	if methodResp[0] != 0x05 || methodResp[1] != 0x00 {
		t.Fatalf("unexpected auth reply: %v", methodResp)
	}

	req := make([]byte, 0, 7+len(domain))
	req = append(req, 0x05, 0x01, 0x00, 0x03, byte(len(domain)))
	req = append(req, domain...)
	req = append(req, byte(port>>8), byte(port))
	if _, err := conn.Write(req); err != nil {
		t.Fatal(err)
	}

	hdr := make([]byte, 4)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		t.Fatal(err)
	}
	switch hdr[3] {
	case 0x01:
		_, err = io.ReadFull(conn, make([]byte, 6))
	case 0x03:
		ln := make([]byte, 1)
		_, err = io.ReadFull(conn, ln)
		if err == nil {
			_, err = io.ReadFull(conn, make([]byte, int(ln[0])+2))
		}
	case 0x04:
		_, err = io.ReadFull(conn, make([]byte, 18))
	}
	if err != nil {
		t.Fatal(err)
	}
	return conn, hdr[1]
}

func TestSocks5HealthCheckDomainBehavior(t *testing.T) {
	var healthy atomic.Bool
	var dialed atomic.Int32
	addr := startTestSocks5Server(t, &healthy, &dialed)

	// 1. Unhealthy -> SOCKS5 reply 0x05 (ConnectionRefused) without dialing upstream.
	conn, rep := socks5ConnectDomain(t, addr, "xtrust.health.invalid", 80)
	_ = conn.Close()
	if rep != 0x05 {
		t.Fatalf("unhealthy reply code = 0x%02x, want 0x05", rep)
	}
	if dialed.Load() != 0 {
		t.Fatalf("dialed = %d, want 0 for health check domain", dialed.Load())
	}

	// 2. Healthy -> SOCKS5 reply 0x00 and HTTP 204 response (case-insensitive + trailing dot).
	healthy.Store(true)
	conn, rep = socks5ConnectDomain(t, addr, "XTRUST.HEALTH.INVALID.", 80)
	defer conn.Close()
	if rep != 0x00 {
		t.Fatalf("healthy reply code = 0x%02x, want 0x00", rep)
	}
	if _, err := io.WriteString(conn, "HEAD / HTTP/1.1\r\nHost: xtrust.health.invalid\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	respBytes, err := io.ReadAll(bufio.NewReader(conn))
	if err != nil {
		t.Fatal(err)
	}
	respText := string(respBytes)
	if !strings.HasPrefix(respText, "HTTP/1.1 204 No Content\r\n") {
		t.Fatalf("unexpected health response: %q", respText)
	}
	if dialed.Load() != 0 {
		t.Fatalf("dialed = %d, want 0 for health check domain", dialed.Load())
	}

	// 3. TLS ClientHello on health check domain closes cleanly.
	connTLS, rep := socks5ConnectDomain(t, addr, "xtrust.health.invalid", 443)
	defer connTLS.Close()
	if rep != 0x00 {
		t.Fatalf("healthy TLS reply code = 0x%02x, want 0x00", rep)
	}
	if _, err := connTLS.Write([]byte{0x16, 0x03, 0x01, 0x00, 0x01, 0x00}); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 8)
	n, readErr := connTLS.Read(buf)
	if n != 0 || (!errors.Is(readErr, io.EOF) && readErr == nil) {
		t.Fatalf("expected clean close on TLS probe, got n=%d err=%v", n, readErr)
	}

	// 4. Normal domain delegates to dialFunc.
	connNormal, rep := socks5ConnectDomain(t, addr, "internal.example.com", 80)
	defer connNormal.Close()
	if rep != 0x00 {
		t.Fatalf("normal domain reply code = 0x%02x, want 0x00", rep)
	}
	payload, err := io.ReadAll(connNormal)
	if err != nil || string(payload) != "ECHO_OK" {
		t.Fatalf("normal domain payload = %q, err = %v", string(payload), err)
	}
	if dialed.Load() != 1 {
		t.Fatalf("dialed = %d, want 1", dialed.Load())
	}
}
