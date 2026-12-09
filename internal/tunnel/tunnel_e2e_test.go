package tunnel_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"wrtunnel/internal/signal"
	"wrtunnel/internal/tunnel"
)

// startEcho starts a TCP echo service and returns its address.
func startEcho(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(conn, conn)
				_ = conn.Close()
			}()
		}
	}()
	return ln.Addr().String()
}

// startSignaling starts an in-process signaling server with a fresh
// community and returns its base URL.
func startSignaling(t *testing.T) string {
	t.Helper()
	srv := signal.New(signal.Config{}, "test")
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)

	req, err := http.NewRequest(http.MethodPost, hs.URL+"/api/communities?community=e2e&password=pw", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create community: %s", resp.Status)
	}
	return "ws" + strings.TrimPrefix(hs.URL, "http") + "/ws"
}

func startTunnel(t *testing.T, server, community, password, exposeAddr string, forceRelay bool) (*tunnel.Tunnel, context.CancelFunc) {
	t.Helper()
	cfg := &tunnel.Config{
		Server:     server,
		Community:  community,
		Password:   password,
		Exposes:    []string{exposeAddr},
		ForceRelay: forceRelay,
		P2PTimeout: 5 * time.Second,
		RelayWait:  20 * time.Second,
		ICE:        []string{"none"}, // hermetic: never contact public STUN servers
		Logf:       func(f string, args ...any) { fmt.Printf("    "+f+"\n", args...) },
	}
	tr, err := tunnel.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = tr.Open(ctx) }()
	t.Cleanup(cancel)
	return tr, cancel
}

func startVisitor(t *testing.T, server, community, password string, forceRelay bool) *tunnel.Tunnel {
	t.Helper()
	cfg := &tunnel.Config{
		Server:     server,
		Community:  community,
		Password:   password,
		ForceRelay: forceRelay,
		P2PTimeout: 5 * time.Second,
		RelayWait:  20 * time.Second,
		ICE:        []string{"none"}, // hermetic: never contact public STUN servers
		Logf:       func(f string, args ...any) { fmt.Printf("    "+f+"\n", args...) },
	}
	tr, err := tunnel.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = tr.Open(ctx) }()
	t.Cleanup(cancel)
	return tr
}

func TestEndToEnd(t *testing.T) {
	for _, forceRelay := range []bool{false, true} {
		t.Run(map[bool]string{false: "p2p", true: "relay"}[forceRelay], func(t *testing.T) {
			serverURL := startSignaling(t)
			echoAddr := startEcho(t)
			_, port, _ := net.SplitHostPort(echoAddr)
			service, err := strconv.Atoi(port)
			if err != nil {
				t.Fatal(err)
			}

			expose, _ := startTunnel(t, serverURL, "e2e", "pw", echoAddr, forceRelay)
			visitor := startVisitor(t, serverURL, "e2e", "pw", forceRelay)

			// wait for the visitor to learn about the exposé peer
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if len(visitor.PeerServices(expose.Me())) > 0 {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if len(visitor.PeerServices(expose.Me())) == 0 {
				t.Fatal("visitor never learned about the exposé peer")
			}

			conn, err := visitor.OpenStream(expose.Me(), uint16(service), 20*time.Second)
			if err != nil {
				t.Fatalf("open stream: %v", err)
			}
			if _, err := conn.Write([]byte("ping\n")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 16)
			n, err := io.ReadFull(conn, buf[:5])
			if err != nil {
				t.Fatalf("read echo: %v", err)
			}
			if string(buf[:n]) != "ping\n" {
				t.Fatalf("echo mismatch: %q", buf[:n])
			}
			_ = conn.Close()
			t.Log("stream roundtrip OK")
		})
	}
}

// TestForwardAutoPeer verifies the shorthand "localPort:servicePort"
// forward spec with automatic peer discovery (single peer advertising
// the service).
func TestForwardAutoPeer(t *testing.T) {
	serverURL := startSignaling(t)
	echoAddr := startEcho(t)
	_, port, _ := net.SplitHostPort(echoAddr)
	service, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}

	expose, _ := startTunnel(t, serverURL, "e2e", "pw", echoAddr, false)

	visitor, err := tunnel.New(&tunnel.Config{
		Server:     serverURL,
		Community:  "e2e",
		Password:   "pw",
		RelayWait:  20 * time.Second,
		P2PTimeout: 5 * time.Second,
		ICE:        []string{"none"}, // hermetic: never contact public STUN servers
		Logf:       func(f string, args ...any) { fmt.Printf("    "+f+"\n", args...) },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = visitor.Open(ctx) }()
	t.Cleanup(cancel)

	fwdLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fwdAddr := fwdLn.Addr().String()
	_ = fwdLn.Close() // released immediately; ServeListener re-binds

	go func() {
		if err := visitor.ServeListener(ctx, tunnel.ForwardSpec{
			Listen:  fwdAddr,
			Peer:    "auto",
			Service: uint16(service),
		}); err != nil {
			t.Logf("ServeListener returned: %v", err)
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", fwdAddr, time.Second)
		if err == nil {
			if _, err := conn.Write([]byte("ping\n")); err == nil {
				buf := make([]byte, 8)
				_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
				n, err := io.ReadFull(conn, buf[:5])
				if err == nil && string(buf[:n]) == "ping\n" {
					_ = conn.Close()
					t.Log("auto-peer forward roundtrip OK")
					return
				}
			}
			if err != nil {
				t.Logf("read err: %v conn=%v", err, conn)
			}
			_ = conn.Close()
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("auto-peer forward never succeeded (peer was %s)", expose.Me())
}
