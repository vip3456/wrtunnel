package signal

import (
	"testing"
	"time"

	"github.com/pion/webrtc/v3"
)

// TestUDPDataChannelNegotiation verifies what the relay server (the
// answerer) actually sees for the unordered+unreliable data channel:
// Ordered() must be false and MaxRetransmits() must be non-nil (0), or
// the server-side validation would reject the UDP bridge channel.
func TestUDPDataChannelNegotiation(t *testing.T) {
	newAPI := func() *webrtc.API {
		se := webrtc.SettingEngine{}
		se.DetachDataChannels()
		return webrtc.NewAPI(webrtc.WithSettingEngine(se))
	}

	aAPI, bAPI := newAPI(), newAPI()
	aPC, err := aAPI.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	bPC, err := bAPI.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}

	type seen struct {
		label   string
		ordered bool
		retrans *uint16
	}
	incoming := make(chan seen, 4)
	bPC.OnDataChannel(func(dc *webrtc.DataChannel) {
		incoming <- seen{label: dc.Label(), ordered: dc.Ordered(), retrans: dc.MaxRetransmits()}
	})

	aPC.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		_ = bPC.AddICECandidate(c.ToJSON())
	})
	bPC.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		_ = aPC.AddICECandidate(c.ToJSON())
	})

	if _, err := aPC.CreateDataChannel("mux", nil); err != nil {
		t.Fatal(err)
	}
	unreliable := false
	noRetransmit := uint16(0)
	if _, err := aPC.CreateDataChannel("wrtunnel-udp:peer1", &webrtc.DataChannelInit{
		Ordered:        &unreliable,
		MaxRetransmits: &noRetransmit,
	}); err != nil {
		t.Fatal(err)
	}

	offer, err := aPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := aPC.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	if err := bPC.SetRemoteDescription(offer); err != nil {
		t.Fatal(err)
	}
	answer, err := bPC.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := bPC.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}
	if err := aPC.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(10 * time.Second)
	got := map[string]seen{}
	for len(got) < 2 {
		select {
		case s := <-incoming:
			got[s.label] = s
		case <-deadline:
			t.Fatalf("timeout waiting for data channels; got %v", got)
		}
	}
	udp, ok := got["wrtunnel-udp:peer1"]
	if !ok {
		t.Fatalf("udp channel not negotiated: %v", got)
	}
	if udp.ordered {
		t.Errorf("udp channel negotiated as ordered (retrans=%v)", udp.retrans)
	}
	if udp.retrans == nil {
		t.Errorf("udp channel negotiated without retransmission limit (ordered=%v)", udp.ordered)
	}
}
