package signal

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/pion/webrtc/v3"
	"wrtunnel/internal/wire"
)

// TestRelayCandidateCarriesPeer is a regression test for the v2.2.4 fix:
// the server's ICE candidates must carry the Peer field. Without it the
// client dropped every server candidate (relayLinkFor("") == nil), the
// client never learned the server's UDP endpoint, and relay ICE failed
// across any NAT (loopback still worked via peer-reflexive discovery).
func TestRelayCandidateCarriesPeer(t *testing.T) {
	srv, _ := newTestServer(t)
	cc := &clientConn{
		id:        "clientA",
		community: "home",
		out:       make(chan []byte, 64),
		closeCh:   make(chan struct{}),
	}

	pc, err := srv.newRelayPeerConnection(cc, "peerB")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pc.Close() }()

	// pion only gathers ICE candidates after a local description is set,
	// so drive the full offer/answer exchange: a real offerer creates an
	// offer, the server PC answers it, and candidates start trickling
	offerer, err := webrtc.NewAPI(webrtc.WithSettingEngine(webrtc.SettingEngine{})).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = offerer.Close() }()
	if _, err := offerer.CreateDataChannel("relay:peerB", nil); err != nil {
		t.Fatal(err)
	}
	offer, err := offerer.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := offerer.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	if err := pc.SetRemoteDescription(offer); err != nil {
		t.Fatal(err)
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}

	// candidates trickle after SetLocalDescription (host candidates only,
	// no STUN configured)
	deadline := time.After(5 * time.Second)
	sawCandidate := false
	for {
		select {
		case msg := <-cc.out:
			var sig relaySignal
			if err := json.Unmarshal(msg, &sig); err != nil {
				t.Fatalf("bad signal: %v", err)
			}
			if sig.Type != wire.TypeCandidate {
				continue
			}
			sawCandidate = true
			if sig.Peer != "peerB" {
				t.Fatalf("candidate signal missing Peer: %+v", sig)
			}
			if sig.To != "clientA" || sig.From != "server" {
				t.Fatalf("candidate signal wrong addressing: %+v", sig)
			}
			var init webrtc.ICECandidateInit
			if err := json.Unmarshal(sig.Payload, &init); err != nil {
				t.Fatalf("bad candidate payload: %v", err)
			}
			return
		case <-deadline:
			if !sawCandidate {
				t.Fatal("no candidate signal arrived within 5s")
			}
			t.Fatal("candidate arrived but Peer check loop exited unexpectedly")
		}
	}
}
