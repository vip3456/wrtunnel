// Regression test for the v2.2.6 multi-visitor isolation bug:
//
// A server-side relay client (the expose side) holds one relay link per
// visitor. When ONE of its relay peer connections died (e.g. that
// visitor left), the OnConnectionStateChange callback called
// removeRelayLink(clientID), which tore down EVERY relay link and
// bridge of that client — one visitor's disconnect killed all other
// visitors' connections. The callback must only drop the link of the
// failed peer connection.

package signal

import (
	"testing"
	"time"
)

func TestRelayLinkFailureIsolation(t *testing.T) {
	srv, _ := newTestServer(t)
	cc := &clientConn{
		id:        "expose",
		community: "home",
		out:       make(chan []byte, 64),
		closeCh:   make(chan struct{}),
	}

	pc1, err := srv.newRelayPeerConnection(cc, "visitor1")
	if err != nil {
		t.Fatal(err)
	}
	pc2, err := srv.newRelayPeerConnection(cc, "visitor2")
	if err != nil {
		t.Fatal(err)
	}

	rc := srv.relayFor(cc)
	rc.mu.Lock()
	rc.links["visitor1"] = &relayLink{pc: pc1, peer: "visitor1"}
	rc.links["visitor2"] = &relayLink{pc: pc2, peer: "visitor2"}
	rc.mu.Unlock()

	// bridges for both pairs, as handleRelayOk creates them
	srv.mu.Lock()
	for _, peer := range []string{"visitor1", "visitor2"} {
		key := bridgeKey(cc.id, peer)
		srv.bridges[key] = &bridge{a: cc.id, b: peer, since: time.Now()}
		srv.bridgesUDP[key] = &bridge{a: cc.id, b: peer, since: time.Now()}
	}
	srv.mu.Unlock()

	// visitor1's relay peer connection dies (visitor1 left; its bridge
	// was closed and its pc failed). Closing the pc dispatches
	// PeerConnectionStateClosed, exactly the event the state callback
	// subscribes to.
	_ = pc1.Close()

	// the failing link is dropped (give the callback time to run)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rc.mu.Lock()
		_, v1Gone := rc.links["visitor1"]
		rc.mu.Unlock()
		if !v1Gone {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// visitor2's link and bridge must be intact
	rc.mu.Lock()
	v2 := rc.links["visitor2"]
	rc.mu.Unlock()
	if v2 == nil {
		t.Fatal("visitor2's relay link was torn down by visitor1's failure")
	}
	srv.mu.Lock()
	b2 := srv.bridges[bridgeKey(cc.id, "visitor2")]
	b2UDP := srv.bridgesUDP[bridgeKey(cc.id, "visitor2")]
	srv.mu.Unlock()
	if b2 == nil {
		t.Fatal("visitor2's TCP bridge was torn down by visitor1's failure")
	}
	if b2UDP == nil {
		t.Fatal("visitor2's UDP bridge was torn down by visitor1's failure")
	}
}
