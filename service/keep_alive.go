package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/mythologyli/zju-connect/dial"
	"github.com/mythologyli/zju-connect/log"
	"github.com/mythologyli/zju-connect/resolve"
)

const (
	keepAliveRequestTimeout = 10 * time.Second
	keepAliveDrainLimit     = 32 << 10
)

type KeepAliveCallbacks struct {
	OnResult func(ok bool, statusCode int, latency time.Duration, err error)
}

func (c KeepAliveCallbacks) notify(ok bool, statusCode int, latency time.Duration, err error) {
	if c.OnResult != nil {
		c.OnResult(ok, statusCode, latency, err)
	}
}

func KeepAlive(ctx context.Context, resolver *resolve.Resolver, dialer *dial.Dialer, keepAliveURL string) {
	KeepAliveWithCallbacks(ctx, resolver, dialer, keepAliveURL, KeepAliveCallbacks{})
}

func KeepAliveWithCallbacks(ctx context.Context, resolver *resolve.Resolver, dialer *dial.Dialer, keepAliveURL string, callbacks KeepAliveCallbacks) {
	if keepAliveURL != "" {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.DialContext = dialer.Dial
		transport.ResponseHeaderTimeout = keepAliveRequestTimeout
		client := &http.Client{
			Transport: transport,
		}
		defer client.CloseIdleConnections()

		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		runHTTPKeepAliveWithOptions(ctx, client, keepAliveURL, keepAliveRequestTimeout, ticker.C, callbacks)
		return
	}

	remoteUDPResolver, err := resolver.RemoteUDPResolver()
	if err != nil {
		log.Printf("KeepAlive: %s", err)
	}

	remoteTCPResolver, err := resolver.RemoteTCPResolver()
	if err != nil {
		log.Printf("KeepAlive: %s", err)
	}

	if remoteUDPResolver == nil && remoteTCPResolver == nil {
		log.Printf("KeepAlive: No remote resolver available")
		return
	}

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		startedAt := time.Now()
		useTCP := false
		var lastErr error
		succeeded := false
		requestCtx, cancel := context.WithTimeout(ctx, keepAliveRequestTimeout)

		if remoteUDPResolver != nil {
			_, err := remoteUDPResolver.LookupIP(requestCtx, "ip4", "www.baidu.com")
			if err != nil {
				lastErr = err
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					log.DebugPrintf("KeepAlive using UDP error: %s", err)
				}
				useTCP = true
			} else {
				log.Printf("KeepAlive using UDP: OK")
				succeeded = true
			}
		} else {
			useTCP = true
		}

		if !succeeded && useTCP && remoteTCPResolver != nil {
			_, err := remoteTCPResolver.LookupIP(requestCtx, "ip4", "www.baidu.com")
			if err != nil {
				lastErr = err
				if ctx.Err() == nil {
					log.Printf("KeepAlive using TCP error: %s", err)
				}
			} else {
				log.Printf("KeepAlive using TCP: OK")
				succeeded = true
			}
		}
		cancel()

		if ctx.Err() != nil {
			return
		}
		latency := time.Since(startedAt)
		if succeeded {
			callbacks.notify(true, 0, latency, nil)
		} else {
			if lastErr == nil {
				lastErr = errors.New("keepalive dns lookup failed")
			}
			callbacks.notify(false, 0, latency, lastErr)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runHTTPKeepAlive(ctx context.Context, client *http.Client, keepAliveURL string, ticks <-chan time.Time) {
	runHTTPKeepAliveWithOptions(ctx, client, keepAliveURL, keepAliveRequestTimeout, ticks, KeepAliveCallbacks{})
}

func runHTTPKeepAliveWithOptions(
	ctx context.Context,
	client *http.Client,
	keepAliveURL string,
	requestTimeout time.Duration,
	ticks <-chan time.Time,
	callbacks KeepAliveCallbacks,
) {
	if requestTimeout <= 0 {
		requestTimeout = keepAliveRequestTimeout
	}
	for {
		if !executeHTTPKeepAlive(ctx, client, keepAliveURL, requestTimeout, callbacks) {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
	}
}

func executeHTTPKeepAlive(
	ctx context.Context,
	client *http.Client,
	keepAliveURL string,
	requestTimeout time.Duration,
	callbacks KeepAliveCallbacks,
) bool {
	startedAt := time.Now()
	requestCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, keepAliveURL, nil)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		log.Printf("KeepAlive: %s", err)
		callbacks.notify(false, 0, time.Since(startedAt), err)
		return true
	}

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		log.Printf("KeepAlive: %s", err)
		callbacks.notify(false, 0, time.Since(startedAt), err)
		return true
	}

	log.Printf("KeepAlive: OK, status code %d", resp.StatusCode)
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, keepAliveDrainLimit+1))
	_ = resp.Body.Close()
	callbacks.notify(true, resp.StatusCode, time.Since(startedAt), nil)
	return true
}
