package panel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"wrtunnel/internal/tunnel"
)

func TestPanelServesStateAndHTML(t *testing.T) {
	snap := func() tunnel.Snapshot {
		return tunnel.Snapshot{
			ID:        "peer1",
			Server:    "ws://127.0.0.1:8898/ws",
			Community: "demo",
			Connected: true,
			Services:  map[uint16]string{8080: "127.0.0.1:8080"},
			Links: []tunnel.LinkInfo{{
				Peer: "peer2", Mode: "p2p", Since: time.Now(), BytesUp: 100, BytesDown: 200,
			}},
		}
	}
	events := func() []string { return []string{"[12:00:00] hello", "[12:00:01] world"} }
	srv := httptest.NewServer(New(snap, events))
	defer srv.Close()

	// page
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("page status = %d", resp.StatusCode)
	}
	buf := make([]byte, 64)
	n, _ := resp.Body.Read(buf)
	if !strings.Contains(string(buf[:n]), "<!DOCTYPE html>") {
		t.Fatalf("page body unexpected: %q", buf[:n])
	}

	// state API
	resp2, err := http.Get(srv.URL + "/api/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var got struct {
		State  tunnel.Snapshot `json:"state"`
		Events []string        `json:"events"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.State.ID != "peer1" || !got.State.Connected || got.State.Community != "demo" {
		t.Fatalf("unexpected state: %+v", got.State)
	}
	if len(got.State.Links) != 1 || got.State.Links[0].Peer != "peer2" || got.State.Links[0].BytesUp != 100 {
		t.Fatalf("unexpected links: %+v", got.State.Links)
	}
	if len(got.Events) != 2 || !strings.Contains(got.Events[1], "world") {
		t.Fatalf("unexpected events: %v", got.Events)
	}

	// unknown path
	resp3, err := http.Get(srv.URL + "/nope")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path status = %d, want 404", resp3.StatusCode)
	}
}
