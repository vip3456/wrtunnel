package tunnel

import (
	"net"
	"testing"
	"time"
)

// dcPairChan is a minimal message-oriented test data channel (whole
// message per Read/Write, like pion's detached channels).
type dcPairChan struct {
	inbox  chan []byte
	peer   *dcPairChan
	done   chan struct{}
	closed bool
}

func (c *dcPairChan) Read(p []byte) (int, error) {
	select {
	case msg := <-c.inbox:
		if len(msg) > len(p) {
			n := copy(p, msg)
			return n, nil
		}
		return copy(p, msg), nil
	case <-c.done:
		return 0, net.ErrClosed
	}
}

func (c *dcPairChan) Write(b []byte) (int, error) {
	msg := make([]byte, len(b))
	copy(msg, b)
	select {
	case c.peer.inbox <- msg:
		return len(b), nil
	case <-c.peer.done:
		return 0, net.ErrClosed
	}
}

func (c *dcPairChan) Close() error {
	if !c.closed {
		c.closed = true
		close(c.done)
	}
	return nil
}

func udpDCPair() (*dcPairChan, *dcPairChan) {
	a := &dcPairChan{inbox: make(chan []byte, 1024), done: make(chan struct{})}
	b := &dcPairChan{inbox: make(chan []byte, 1024), done: make(chan struct{})}
	a.peer, b.peer = b, a
	return a, b
}

// TestUDPFrameRoundtrip covers the wire format.
func TestUDPFrameRoundtrip(t *testing.T) {
	for _, f := range []udpFrame{
		{Type: udpMsgOpen, Session: 42, Service: 53},
		{Type: udpMsgData, Session: 42, Payload: []byte("hello datagram")},
		{Type: udpMsgClose, Session: 99},
	} {
		got, err := decodeUDPFrame(encodeUDPFrame(f))
		if err != nil {
			t.Fatalf("decode %v: %v", f, err)
		}
		if got.Type != f.Type || got.Session != f.Session || got.Service != f.Service || string(got.Payload) != string(f.Payload) {
			t.Fatalf("roundtrip mismatch: %+v != %+v", got, f)
		}
	}
	if _, err := decodeUDPFrame([]byte{udpMsgData}); err == nil {
		t.Fatal("short frame must be rejected")
	}
}

// TestUDPLayerSessions wires two layers over fake channels with a real
// UDP echo service on the expose side and a real listener on the
// visitor side: a datagram sent by the visitor must come back echoed.
func TestUDPLayerSessions(t *testing.T) {
	// local UDP echo service (the "intranet" server)
	svc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := svc.ReadFromUDP(buf)
			if err != nil {
				return
			}
			_, _ = svc.WriteToUDP(buf[:n], from)
		}
	}()

	a1, a2 := udpDCPair()
	la := newUDPLayer(&link{log: t.Logf}, a1, nil) // visitor side
	lb := newUDPLayer(&link{log: t.Logf}, a2, func() map[uint16]string {
		return map[uint16]string{53: svc.LocalAddr().String()}
	}) // expose side
	go la.readLoop()
	go lb.readLoop()
	defer la.closeAll()
	defer lb.closeAll()

	// visitor-side shared listener (the local app's socket)
	ln, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	s, err := la.openSession(ln, ln.LocalAddr().(*net.UDPAddr), 53)
	if err != nil {
		t.Fatal(err)
	}
	if err := la.forwardTo(s, []byte("ping-udp")); err != nil {
		t.Fatal(err)
	}

	_ = ln.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 2048)
	n, _, err := ln.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("no echo: %v", err)
	}
	if string(buf[:n]) != "ping-udp" {
		t.Fatalf("echo mismatch: %q", buf[:n])
	}

	// a second datagram must reuse the same binding
	if err := la.forwardTo(s, []byte("ping-two")); err != nil {
		t.Fatal(err)
	}
	n, _, err = ln.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("no second echo: %v", err)
	}
	if string(buf[:n]) != "ping-two" {
		t.Fatalf("second echo mismatch: %q", buf[:n])
	}
}

// TestUDPExposeRejectsUnknownService verifies the expose side refuses
// to bind sessions for ports it does not expose.
func TestUDPExposeRejectsUnknownService(t *testing.T) {
	a1, a2 := udpDCPair()
	la := newUDPLayer(&link{log: t.Logf}, a1, nil)
	lb := newUDPLayer(&link{log: t.Logf}, a2, func() map[uint16]string {
		return map[uint16]string{53: "127.0.0.1:1"} // nothing on port 9999
	})
	go la.readLoop()
	go lb.readLoop()
	defer la.closeAll()
	defer lb.closeAll()

	// visitor asks for an unexposed service; the expose side answers
	// with a close frame and the session disappears on both sides
	s, err := la.openSession(nil, nil, 9999)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		la.mu.Lock()
		_, alive := la.sessions[s.id]
		lb.mu.Lock()
		_, bound := lb.sessions[s.id]
		lb.mu.Unlock()
		la.mu.Unlock()
		if !alive && !bound {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("session was not rejected")
}
