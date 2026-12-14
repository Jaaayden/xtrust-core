package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/mythologyli/zju-connect/dial"
	"github.com/mythologyli/zju-connect/internal/hook_func"
	"github.com/mythologyli/zju-connect/log"
	"github.com/mythologyli/zju-connect/resolve"
	"github.com/things-go/go-socks5"
	"github.com/things-go/go-socks5/bufferpool"
)

const (
	healthCheckIdleTimeout      = 5 * time.Second
	healthCheckMaxRequestBytes  = 16 * 1024
	healthCheckHTTPNoContentMsg = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
)

type Socks5Options struct {
	BindAddr          string
	User              string
	Password          string
	HealthCheckDomain string
	HealthCheck       func() bool
}

func ServeSocks5(bindAddr string, dialer *dial.Dialer, resolver *resolve.Resolver, user string, password string) {
	ServeSocks5WithOptions(Socks5Options{
		BindAddr: bindAddr,
		User:     user,
		Password: password,
	}, dialer, resolver)
}

func ServeSocks5WithOptions(opts Socks5Options, dialer *dial.Dialer, resolver *resolve.Resolver) {
	server := newSocks5Server(opts, dialer.DialIPPort, resolver)

	log.Printf("SOCKS5 server listening on %s", opts.BindAddr)

	rawListener, err := net.Listen("tcp", opts.BindAddr)
	if err != nil {
		panic("SOCKS5 listen failed: " + err.Error())
	}
	listener := &tcpNoDelayListener{Listener: rawListener}

	hook_func.RegisterTerminalFunc("CloseSocks5Listener", func(ctx context.Context) error {
		log.Println("Closing SOCKS5 listener...")
		if err := listener.Close(); err != nil {
			return fmt.Errorf("close SOCKS5 listener failed: %w", err)
		}
		return nil
	})

	if err = server.Serve(listener); err != nil {
		if errors.Is(err, net.ErrClosed) {
			log.Println("SOCKS5 server closed")
		} else {
			log.Println("SOCKS5 listen failed: " + err.Error())
		}
	}
}

func newSocks5Server(
	opts Socks5Options,
	dialFunc func(ctx context.Context, network, addr string) (net.Conn, error),
	resolver socks5.NameResolver,
) *socks5.Server {
	var authMethods []socks5.Authenticator
	if opts.User != "" && opts.Password != "" {
		authMethods = append(authMethods, socks5.UserPassAuthenticator{
			Credentials: socks5.StaticCredentials{opts.User: opts.Password},
		})

		log.Println("Neither traffic nor credentials are encrypted in the SOCKS5 protocol!")
		log.Println("DO NOT deploy it to the public network. All consequences and responsibilities have nothing to do with the developer")
	} else {
		authMethods = append(authMethods, socks5.NoAuthAuthenticator{})
	}

	healthDomain := normalizeHealthCheckDomain(opts.HealthCheckDomain)
	if resolver == nil {
		resolver = socks5.DNSResolver{}
	}
	wrappedResolver := &healthCheckResolver{
		inner:        resolver,
		healthDomain: healthDomain,
	}

	return socks5.NewServer(
		socks5.WithAuthMethods(authMethods),
		socks5.WithResolver(wrappedResolver),
		socks5.WithBufferPool(bufferpool.NewPool(relayBufferSize)),
		socks5.WithDialAndRequest(func(ctx context.Context, network, addr string, request *socks5.Request) (net.Conn, error) {
			if healthDomain != "" && request != nil && request.RawDestAddr != nil && isHealthCheckDomain(request.RawDestAddr.FQDN, healthDomain) {
				if opts.HealthCheck != nil && !opts.HealthCheck() {
					return nil, errors.New("connection refused: vpn tunnel unhealthy")
				}
				return newHealthCheckConn(), nil
			}
			return dialFunc(ctx, network, addr)
		}),
		socks5.WithLogger(socks5.NewLogger(log.NewLogger("[SOCKS5] "))),
	)
}

func normalizeHealthCheckDomain(domain string) string {
	return strings.TrimRight(strings.ToLower(strings.TrimSpace(domain)), ".")
}

func isHealthCheckDomain(host, normalizedHealthDomain string) bool {
	if normalizedHealthDomain == "" {
		return false
	}
	return normalizeHealthCheckDomain(host) == normalizedHealthDomain
}

type healthCheckResolver struct {
	inner        socks5.NameResolver
	healthDomain string
}

func (r *healthCheckResolver) Resolve(ctx context.Context, name string) (context.Context, net.IP, error) {
	if isHealthCheckDomain(name, r.healthDomain) {
		return ctx, net.IPv4(127, 0, 0, 1), nil
	}
	return r.inner.Resolve(ctx, name)
}

type healthCheckPipeConn struct {
	net.Conn
}

func (c *healthCheckPipeConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 80}
}

func (c *healthCheckPipeConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 80}
}

func newHealthCheckConn() net.Conn {
	clientSide, serverSide := net.Pipe()
	go serveHealthCheckHTTP(serverSide)
	return &healthCheckPipeConn{Conn: clientSide}
}

func serveHealthCheckHTTP(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(healthCheckIdleTimeout))

	var reqBuf []byte
	chunk := make([]byte, 1024)
	for {
		n, err := conn.Read(chunk)
		if n > 0 {
			if len(reqBuf) == 0 && chunk[0] == 0x16 {
				return
			}
			if len(reqBuf)+n > healthCheckMaxRequestBytes {
				return
			}
			reqBuf = append(reqBuf, chunk[:n]...)
			if bytes.Contains(reqBuf, []byte("\r\n\r\n")) || bytes.Contains(reqBuf, []byte("\n\n")) {
				_, _ = conn.Write([]byte(healthCheckHTTPNoContentMsg))
				return
			}
		}
		if err != nil {
			return
		}
	}
}
