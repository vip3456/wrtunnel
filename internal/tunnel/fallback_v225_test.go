// Regression tests for the v2.2.5 automatic P2P→relay fallback fix.
//
// The reported bug: without -force-relay, a link that could not do P2P
// never reached relay. Two defects combined:
//  1. startRelay discarded the relay attempt whenever a P2P attempt was
//     still pending (l.pc != nil), so the relay-ok arrived but nothing
//     used it; the P2P attempt failed ~15s later and retried P2P forever.
//  2. once relay DID take over, the abandoned P2P attempt's late ICE
//     failure (~30s) tore down the working relay link, because the state
//     callback called noteFailure() unconditionally.
//
// These tests cover the link-level guards; the full flow is validated
// on a real cross-NAT deployment (loopback e2e cannot fail P2P while
// keeping the client↔server relay path alive).

package tunnel

import (
	"io"
	"net"
	"testing"

	"github.com/pion/webrtc/v3"
)

func newTestPC(t *testing.T) *webrtc.PeerConnection {
	t.Helper()
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	return pc
}

// newFailingLink builds a link with onFailure counted and the given pc
// claimed for P2P.
func newFailingLink(t *testing.T, pc *webrtc.PeerConnection) (*link, *int) {
	t.Helper()
	calls := 0
	l := newLink("peerB", func(string, ...any) {})
	l.onFailure = func() { calls++ }
	l.mu.Lock()
	l.pc = pc
	l.pcKind = "p2p"
	l.mu.Unlock()
	return l, &calls
}

func TestClaimRelayTakesOverPendingP2P(t *testing.T) {
	l, _ := newFailingLink(t, newTestPC(t))
	relayPC := newTestPC(t)

	busy, abandoned := l.claimRelay(relayPC)
	if busy {
		t.Fatal("relay was rejected while the P2P attempt was still pending")
	}
	if abandoned == nil {
		t.Fatal("pending P2P connection was not returned as abandoned")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pc != relayPC {
		t.Fatal("relay pc not claimed")
	}
	if l.pcKind != "relay" {
		t.Fatalf("pcKind = %q, want relay", l.pcKind)
	}
	if l.mode != "down" {
		t.Fatalf("mode = %q, want down (relay not active yet)", l.mode)
	}
}

func TestClaimRelayKeepsActiveP2P(t *testing.T) {
	l, calls := newFailingLink(t, newTestPC(t))
	l.mu.Lock()
	l.mode = "p2p" // P2P is up and running
	l.mu.Unlock()
	relayPC := newTestPC(t)

	busy, abandoned := l.claimRelay(relayPC)
	if !busy {
		t.Fatal("relay preempted a working P2P link")
	}
	if abandoned != nil {
		t.Fatal("active P2P connection must not be abandoned")
	}
	l.mu.Lock()
	current := l.pc
	l.mu.Unlock()
	if current == relayPC {
		t.Fatal("relay pc must not replace the active P2P pc")
	}
	if *calls != 0 {
		t.Fatal("claimRelay must not tear anything down")
	}
}

func TestClaimRelayKeepsPendingRelay(t *testing.T) {
	l, _ := newFailingLink(t, newTestPC(t))
	l.mu.Lock()
	l.pcKind = "relay" // a relay attempt is already negotiating
	l.mu.Unlock()
	secondRelayPC := newTestPC(t)

	busy, abandoned := l.claimRelay(secondRelayPC)
	if !busy {
		t.Fatal("a second relay attempt must not preempt the pending one")
	}
	if abandoned != nil {
		t.Fatal("pending relay connection must not be abandoned")
	}
}

func TestStaleP2PFailureSparesWorkingRelay(t *testing.T) {
	p2pPC := newTestPC(t)
	l, calls := newFailingLink(t, p2pPC)

	// relay takes over: the relay pc replaces the abandoned P2P pc
	relayPC := newTestPC(t)
	l.mu.Lock()
	l.pc = relayPC
	l.pcKind = "relay"
	l.mode = "relay"
	l.mu.Unlock()

	// the abandoned P2P attempt's late ICE failure must NOT tear the
	// working relay link down (the v2.2.4-and-earlier bug)
	l.noteFailureIfCurrent(p2pPC)
	l.mu.Lock()
	mode := l.mode
	l.mu.Unlock()
	if mode != "relay" {
		t.Fatalf("stale P2P failure tore the relay link down (mode %q)", mode)
	}
	if *calls != 0 {
		t.Fatal("stale P2P failure must not schedule a retry")
	}

	// a failure of the CURRENT connection must still tear the link down
	l.noteFailureIfCurrent(relayPC)
	if *calls != 1 {
		t.Fatalf("onFailure called %d times, want 1", *calls)
	}
	l.mu.Lock()
	mode = l.mode
	pcNil := l.pc == nil
	l.mu.Unlock()
	if mode != "down" {
		t.Fatalf("mode = %q, want down after the current connection failed", mode)
	}
	if !pcNil {
		t.Fatal("l.pc not cleared after the current connection failed")
	}
}

func TestActivateRejectsStalePC(t *testing.T) {
	p2pPC := newTestPC(t)
	l, _ := newFailingLink(t, p2pPC)

	// relay takes over, then the abandoned P2P channel opens late
	relayPC := newTestPC(t)
	l.mu.Lock()
	l.pc = relayPC
	l.pcKind = "relay"
	l.mu.Unlock()

	staleDC, _ := net.Pipe()
	liveDC, _ := net.Pipe()
	opener := func(stream uint32, service uint16) io.ReadWriteCloser { return nil }
	l.activate(p2pPC, "p2p", staleDC, opener)
	_ = staleDC.Close() // activate already closed it; close is idempotent here

	l.mu.Lock()
	mode := l.mode
	dc := l.dc
	mx := l.mux
	l.mu.Unlock()
	if mode != "down" {
		t.Fatalf("stale channel activated the link (mode %q)", mode)
	}
	if dc != nil || mx != nil {
		t.Fatal("stale channel was stored on the link")
	}

	// the current connection's channel must activate the link
	l.activate(relayPC, "relay", liveDC, opener)
	l.mu.Lock()
	mode = l.mode
	dc = l.dc
	l.mu.Unlock()
	if mode != "relay" {
		t.Fatalf("mode = %q, want relay after the live channel opened", mode)
	}
	if dc == nil {
		t.Fatal("live channel not stored")
	}
	l.mu.Lock()
	mx = l.mux
	l.mu.Unlock()
	if mx != nil {
		_ = mx.Close()
	}
}

func TestAttachUDPReplacesStaleLayer(t *testing.T) {
	p2pPC := newTestPC(t)
	l, _ := newFailingLink(t, p2pPC)

	// the abandoned P2P attempt's UDP channel attached before the
	// relay took over
	oldDC, _ := net.Pipe()
	l.attachUDP(p2pPC, oldDC, nil)

	// relay takes over
	relayPC := newTestPC(t)
	l.claimRelay(relayPC)

	// the relay's UDP channel must replace the stale layer, not be
	// dropped as a duplicate (otherwise relay UDP forwarding dies
	// silently)
	newDC, _ := net.Pipe()
	l.attachUDP(relayPC, newDC, nil)

	l.mu.Lock()
	udp := l.udp
	udpPC := l.udpPC
	l.mu.Unlock()
	if udp == nil {
		t.Fatal("relay UDP channel was dropped")
	}
	if udpPC != relayPC {
		t.Fatalf("udp layer still owned by the abandoned connection")
	}
}

func TestAttachUDPDuplicateSamePC(t *testing.T) {
	pc := newTestPC(t)
	l, _ := newFailingLink(t, pc)

	dc1, _ := net.Pipe()
	l.attachUDP(pc, dc1, nil)
	dc2, _ := net.Pipe()
	l.attachUDP(pc, dc2, nil) // duplicate from the same connection

	l.mu.Lock()
	udpPC := l.udpPC
	l.mu.Unlock()
	if udpPC != pc {
		t.Fatal("udp layer ownership lost")
	}
}
