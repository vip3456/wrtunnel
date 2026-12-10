// Regression test for the multi-visitor isolation bug (v2.2.6):
//
// One expose client serving multiple visitors over relay. When one
// visitor disconnects, the server-side relay cleanup
// (removeRelayLink) tore down ALL relay links of the expose client —
// not just the failed one — killing every other visitor's bridge.

package tunnel_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"wrtunnel/internal/tunnel"
)

// readEcho reads exactly len(want) bytes within timeout (mux streams
// do not support SetDeadline).
func readEcho(conn io.Reader, want string, timeout time.Duration) error {
	type res struct {
		n   int
		err error
	}
	ch := make(chan res, 1)
	go func() {
		n, err := io.ReadFull(conn, make([]byte, len(want)))
		ch <- res{n, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return r.err
		}
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("read %q timed out after %s", want, timeout)
	}
}

// TestMultiVisitorRelayIsolation: two visitors share one expose over
// relay; visitor1 leaves; visitor2's established stream must survive.
func TestMultiVisitorRelayIsolation(t *testing.T) {
	serverURL := startSignaling(t)
	echoAddr := startEcho(t)
	_, port, _ := net.SplitHostPort(echoAddr)
	service, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}

	expose, _ := startTunnel(t, serverURL, "e2e", "pw", echoAddr, true) // forceRelay

	newVisitor := func() (*tunnel.Tunnel, context.CancelFunc) {
		cfg := &tunnel.Config{
			Server:     serverURL,
			Community:  "e2e",
			Password:   "pw",
			ForceRelay: true,
			RelayWait:  20 * time.Second,
			ICE:        []string{"none"},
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

	v1, cancel1 := newVisitor()
	v2, _ := newVisitor()

	waitLearned := func(tr *tunnel.Tunnel) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			if len(tr.PeerServices(expose.Me())) > 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("visitor never learned the expose peer")
	}
	waitLearned(v1)
	waitLearned(v2)

	openEcho := func(tr *tunnel.Tunnel, tag string) io.ReadWriteCloser {
		t.Helper()
		conn, err := tr.OpenStream(expose.Me(), uint16(service), 20*time.Second)
		if err != nil {
			t.Fatalf("open stream (%s): %v", tag, err)
		}
		if _, err := conn.Write([]byte(tag)); err != nil {
			t.Fatalf("write (%s): %v", tag, err)
		}
		if err := readEcho(conn, tag, 10*time.Second); err != nil {
			t.Fatalf("echo (%s): %v", tag, err)
		}
		return conn
	}

	s1 := openEcho(v1, "ping-v1")
	s2 := openEcho(v2, "ping-v2")
	t.Log("both visitors streaming over relay")

	// visitor1 leaves
	_ = s1.Close()
	cancel1()
	t.Log("visitor1 disconnected")

	// let the server-side teardown propagate (bridge close, relay pc
	// failure callbacks, expose-side link removal)
	time.Sleep(3 * time.Second)

	// visitor2's established stream must still work
	if _, err := s2.Write([]byte("still-alive")); err != nil {
		t.Fatalf("visitor2 stream broken after visitor1 left: %v", err)
	}
	if err := readEcho(s2, "still-alive", 10*time.Second); err != nil {
		t.Fatalf("visitor2 echo broken after visitor1 left: %v", err)
	}

	// and visitor2 must still be able to open new streams
	openEcho(v2, "ping-v2b")
	t.Log("visitor2 unaffected by visitor1's departure")
}

// TestMultiVisitorRelaySecondJoin: a second visitor joining later must
// also get its own relay bridge while the first one is active.
func TestMultiVisitorRelaySecondJoin(t *testing.T) {
	serverURL := startSignaling(t)
	echoAddr := startEcho(t)
	_, port, _ := net.SplitHostPort(echoAddr)
	service, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}

	expose, _ := startTunnel(t, serverURL, "e2e", "pw", echoAddr, true)

	cfg := func() *tunnel.Config {
		return &tunnel.Config{
			Server:     serverURL,
			Community:  "e2e",
			Password:   "pw",
			ForceRelay: true,
			RelayWait:  20 * time.Second,
			ICE:        []string{"none"},
			Logf:       func(f string, args ...any) { fmt.Printf("    "+f+"\n", args...) },
		}
	}

	start := func() *tunnel.Tunnel {
		tr, err := tunnel.New(cfg())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = tr.Open(ctx) }()
		t.Cleanup(cancel)
		return tr
	}

	v1 := start()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if len(v1.PeerServices(expose.Me())) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	conn1, err := v1.OpenStream(expose.Me(), uint16(service), 20*time.Second)
	if err != nil {
		t.Fatalf("visitor1 open stream: %v", err)
	}
	if _, err := conn1.Write([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := readEcho(conn1, "one", 10*time.Second); err != nil {
		t.Fatal(err)
	}

	// now the second visitor joins while the first is streaming
	v2 := start()
	deadline = time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if len(v2.PeerServices(expose.Me())) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	conn2, err := v2.OpenStream(expose.Me(), uint16(service), 20*time.Second)
	if err != nil {
		t.Fatalf("visitor2 open stream: %v", err)
	}
	if _, err := conn2.Write([]byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := readEcho(conn2, "two", 10*time.Second); err != nil {
		t.Fatalf("visitor2 echo: %v", err)
	}

	// and the first stream must still be alive
	if _, err := conn1.Write([]byte("one-more")); err != nil {
		t.Fatalf("visitor1 stream broken after visitor2 joined: %v", err)
	}
	if err := readEcho(conn1, "one-more", 10*time.Second); err != nil {
		t.Fatalf("visitor1 echo broken after visitor2 joined: %v", err)
	}
	t.Log("both visitors streaming concurrently")
}
