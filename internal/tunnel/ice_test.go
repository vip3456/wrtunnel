package tunnel

import (
	"fmt"
	"testing"
)

// TestDefaultSTUNInjected verifies that a client without any --ice
// server gets the built-in STUN list: without server-reflexive
// candidates P2P is impossible and every link would silently degrade
// to relay.
func TestDefaultSTUNInjected(t *testing.T) {
	tr := &Tunnel{cfg: &Config{}}
	got := tr.iceServers()
	if len(got) != len(defaultSTUNServers) {
		t.Fatalf("expected %d default STUN servers, got %d (%+v)", len(defaultSTUNServers), len(got), got)
	}
	for i, srv := range got {
		if srv.URLs[0] != defaultSTUNServers[i] {
			t.Fatalf("default list changed at %d: %s != %s", i, srv.URLs[0], defaultSTUNServers[i])
		}
	}
}

// TestICENoneDisables verifies the explicit opt-out.
func TestICENoneDisables(t *testing.T) {
	tr := &Tunnel{cfg: &Config{ICE: []string{"none"}}}
	if got := tr.iceServers(); len(got) != 0 {
		t.Fatalf("--ice none should disable ICE servers, got %+v", got)
	}
}

// TestICEParseWarnings verifies that valid entries are parsed and
// malformed entries produce a loud warning instead of being silently
// ignored (which used to make P2P mysteriously degrade to relay).
func TestICEParseWarnings(t *testing.T) {
	var warns []string
	tr := &Tunnel{cfg: &Config{ICE: []string{
		"stun:stun.example.com:3478",           // valid
		"user:pass@turn:turn.example.com:3478", // valid
		"user:pass@turns:turn.example.com:443", // unsupported scheme
		"garbage",                              // no scheme at all
		"bad@turn:x",                           // malformed auth part
		"plainuser@turn:turn.example.com:3478", // auth without ":"
	}}}
	tr.cfg.Logf = func(f string, args ...any) { warns = append(warns, fmt.Sprintf(f, args...)) }

	got := tr.iceServers()
	if len(got) != 2 {
		t.Fatalf("expected 2 valid ICE servers, got %d (%+v)", len(got), got)
	}
	if got[0].URLs[0] != "stun:stun.example.com:3478" {
		t.Fatalf("stun server mis-parsed: %+v", got[0])
	}
	if got[1].Username != "user" || got[1].Credential != "pass" || got[1].URLs[0] != "turn:turn.example.com:3478" {
		t.Fatalf("turn server mis-parsed: %+v", got[1])
	}
	if len(warns) != 4 {
		t.Fatalf("expected 4 warnings for malformed entries, got %d: %v", len(warns), warns)
	}
}
