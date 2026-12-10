// Regression tests for the v2.2.3 review fixes (signaling side).

package signal

import (
	"io"
	"testing"
	"time"
)

// TestDoubleByeNoPanic verifies that a client sending two bye frames
// (or racing one against a community deletion) does not panic the
// server with a double close of the shutdown channel.
func TestDoubleByeNoPanic(t *testing.T) {
	_, hs := newTestServer(t)
	createCommunity(t, hs, "home", "pw")
	c := dialWS(t, hs, "home", "pw", "clientA")

	bye := []byte(`{"t":"bye"}`)
	for i := 0; i < 3; i++ {
		if err := c.WriteMessage(1, bye); err != nil {
			t.Fatalf("bye #%d: %v", i+1, err)
		}
	}
	// give the server time to process; a panic here fails the test run
	time.Sleep(300 * time.Millisecond)
}

// TestExpireStaleBridges verifies that bridge entries whose channels
// never fully paired are reclaimed by the janitor instead of holding a
// global-cap slot forever.
func TestExpireStaleBridges(t *testing.T) {
	srv, hs := newTestServer(t)
	t.Cleanup(hs.Close)

	stale := time.Now().Add(-2 * time.Hour)
	srv.mu.Lock()
	// an incomplete TCP bridge (only one side paired, long ago)
	srv.bridges["a|b"] = &bridge{a: "a", b: "b", since: stale}
	// an empty UDP bridge (created by relay-ok, no channels ever came)
	srv.bridgesUDP["c|d"] = &bridge{a: "c", b: "d", since: stale}
	// a fresh incomplete bridge must survive the sweep
	srv.bridges["e|f"] = &bridge{a: "e", b: "f", since: time.Now()}
	// a complete pair (both sides) must survive regardless of age
	srv.bridges["g|h"] = &bridge{a: "g", b: "h", since: stale, da: nopRWC{}, db: nopRWC{}}
	srv.mu.Unlock()

	srv.expireStaleBridges(time.Now())

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if _, ok := srv.bridges["a|b"]; ok {
		t.Fatal("stale incomplete TCP bridge not reclaimed")
	}
	if _, ok := srv.bridgesUDP["c|d"]; ok {
		t.Fatal("stale empty UDP bridge not reclaimed")
	}
	if _, ok := srv.bridges["e|f"]; !ok {
		t.Fatal("fresh incomplete bridge was reclaimed too early")
	}
	if _, ok := srv.bridges["g|h"]; !ok {
		t.Fatal("complete bridge was reclaimed")
	}
}

// nopRWC is a do-nothing channel stand-in for complete-bridge checks.
type nopRWC struct{}

func (nopRWC) Read(p []byte) (int, error)  { return 0, io.EOF }
func (nopRWC) Write(p []byte) (int, error) { return len(p), nil }
func (nopRWC) Close() error                { return nil }
