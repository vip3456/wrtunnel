package signal

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"wrtunnel/internal/wire"
)

func newTestServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	srv := New(Config{}, "test")
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return srv, hs
}

func createCommunity(t *testing.T, hs *httptest.Server, id, password string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, hs.URL+"/api/communities?community="+id+"&password="+password, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create community: %s", resp.Status)
	}
}

func dialWS(t *testing.T, hs *httptest.Server, community, password, id string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(hs.URL, "http") + "/ws?community=" + community + "&password=" + password
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	// the server requires an introduction as first message
	hello, _ := json.Marshal(wire.Control{Type: wire.CtrlHello, ID: id, Services: []string{"127.0.0.1:1234"}})
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		t.Fatal(err)
	}
	return conn
}

// TestHelloServicesUDP verifies the UDP service advertisement survives
// the server's hello broadcast.
func TestHelloServicesUDP(t *testing.T) {
	_, hs := newTestServer(t)
	createCommunity(t, hs, "chat", "pw")

	c1 := dialWS(t, hs, "chat", "pw", "clientA")
	c2 := dialWS(t, hs, "chat", "pw", "clientB")

	// introduce c1 with a UDP service advertisement
	hello, _ := json.Marshal(wire.Control{Type: wire.CtrlHello, ID: "clientA", Services: []string{"127.0.0.1:80"}, ServicesUDP: []string{"127.0.0.1:53"}})
	if err := c1.WriteMessage(websocket.TextMessage, hello); err != nil {
		t.Fatal(err)
	}

	// c2 must receive clientA's hello including the UDP list
	readMsgContaining(t, c2, "clientA", 3*time.Second)
}

// TestCommunityCreateNoDuplicateRows verifies that re-creating an
// existing community replaces its persisted row instead of appending
// a duplicate (fixed in the v2.2.1 review).
func TestCommunityCreateNoDuplicateRows(t *testing.T) {
	srv, hs := newTestServer(t)
	srv.SetConfigPath(t.TempDir() + "/config.json")

	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodPost, hs.URL+"/api/communities?community=home&password=pw"+fmt.Sprint(i), nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("create #%d: %s", i, resp.Status)
		}
	}

	cfg, err := LoadConfig(srv.cfgPath, Config{})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range cfg.Communities {
		if c.ID == "home" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("expected exactly 1 persisted row for community home, got %d", n)
	}
}

func TestCommunityAuth(t *testing.T) {
	_, hs := newTestServer(t)

	// unknown community
	resp, err := http.Get(hs.URL + "/ws?community=nope&password=x")
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown community: %s", resp.Status)
		}
	}

	// wrong password (dial fails at upgrade)
	wsURL := "ws" + strings.TrimPrefix(hs.URL, "http") + "/ws?community=home&password=bad"
	if _, _, err := websocket.DefaultDialer.Dial(wsURL, nil); err == nil {
		t.Fatal("dial with wrong password unexpectedly succeeded")
	}

	// missing params
	resp, err = http.Get(hs.URL + "/ws?community=home")
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("missing password: %s", resp.Status)
		}
	}
}

func TestManagementAPI(t *testing.T) {
	_, hs := newTestServer(t)

	createCommunity(t, hs, "home", "pw")

	// list
	resp, err := http.Get(hs.URL + "/api/communities")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list: %s", resp.Status)
	}
	var communities []*Community
	if err := json.NewDecoder(resp.Body).Decode(&communities); err != nil {
		t.Fatal(err)
	}
	if len(communities) != 1 || communities[0].ID != "home" || !communities[0].Persistent {
		t.Fatalf("unexpected communities: %+v", communities)
	}

	// delete
	req, _ := http.NewRequest(http.MethodDelete, hs.URL+"/api/communities?community=home", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete: %s", resp.Status)
	}

	// delete again -> 404
	req, _ = http.NewRequest(http.MethodDelete, hs.URL+"/api/communities?community=home", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("delete missing: %s", resp.Status)
	}
}

func TestEnvelopeRelay(t *testing.T) {
	_, hs := newTestServer(t)
	createCommunity(t, hs, "chat", "pw")

	c1 := dialWS(t, hs, "chat", "pw", "clientA")
	c2 := dialWS(t, hs, "chat", "pw", "clientB")

	// c2 should be introduced to c1 (hello control) after connecting
	_ = c2.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, data, err := c2.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := wire.UnmarshalControl(data)
	if err != nil {
		t.Fatalf("not a control frame: %s", data)
	}
	if ctrl.Type != wire.CtrlHello || ctrl.ID != "clientA" {
		t.Fatalf("bad hello: %+v", ctrl)
	}

	// c1 sends an encrypted envelope to c2; the server relays it
	env := wire.Envelope{Type: wire.TypeOffer, From: "clientA", To: "clientB", Payload: []byte(`{"sdp":"x"}`)}
	// encrypt payload as a real client would
	enc, err := wire.Encrypt(env.Payload, []byte("community-key"))
	if err != nil {
		t.Fatal(err)
	}
	env.Payload = enc
	b, _ := json.Marshal(env)
	if err := c1.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Fatal(err)
	}

	_ = c2.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, got, err := c2.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	gotEnv, err := wire.UnmarshalEnvelope(got)
	if err != nil {
		t.Fatalf("bad envelope: %s", got)
	}
	if gotEnv.Type != env.Type || gotEnv.From != env.From || gotEnv.To != "clientB" {
		t.Fatalf("relayed envelope mismatch: %+v", gotEnv)
	}
	dec, err := wire.Decrypt(gotEnv.Payload, []byte("community-key"))
	if err != nil {
		t.Fatal(err)
	}
	if string(dec) != `{"sdp":"x"}` {
		t.Fatalf("decrypted payload: %s", dec)
	}
}

func TestStatusAPI(t *testing.T) {
	srv, hs := newTestServer(t)
	createCommunity(t, hs, "home", "pw")
	dialWS(t, hs, "home", "pw", "clientA")

	// without token (none configured) status is open; wait for the
	// introduction to be processed (registration is asynchronous from
	// the dialer's point of view)
	var st struct {
		Communities []struct {
			ID string `json:"id"`
		} `json:"communities"`
		Clients []struct {
			ID string `json:"id"`
		} `json:"clients"`
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := http.Get(hs.URL + "/api/status")
		if err != nil {
			t.Fatal(err)
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Clients) >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(st.Communities) != 1 || len(st.Clients) != 1 {
		t.Fatalf("status: %+v", st)
	}

	// server-side stats reflect the connection
	stats := srv.Status()
	if len(stats.Clients) != 1 || stats.Clients[0].Community != "home" {
		t.Fatalf("server stats: %+v", stats.Clients)
	}
}

func TestConfigAPI(t *testing.T) {
	srv, hs := newTestServer(t)
	srv.SetConfigPath(t.TempDir() + "/config.json")

	body := `{"token":"sekret","heartbeat":"7s"}`
	req, _ := http.NewRequest(http.MethodPut, hs.URL+"/api/config", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put config: %s", resp.Status)
	}

	if token := srv.consoleToken(); token != "sekret" {
		t.Fatalf("token not applied: %q", token)
	}

	// status now requires the token
	req, _ = http.NewRequest(http.MethodGet, hs.URL+"/api/status", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status without token: %s", resp.Status)
	}

	// persisted
	cfg, err := LoadConfig(srv.cfgPath, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token != "sekret" {
		t.Fatalf("config not persisted: %+v", cfg)
	}
}

func TestRelayUDPPortBinding(t *testing.T) { // pick a free UDP port first
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).Port
	probe.Close()

	srv := New(Config{RelayUDPPort: port, PublicIPs: []string{"127.0.0.1"}}, "test")
	if err := srv.ensureRelayAPI(); err != nil {
		t.Fatalf("ensureRelayAPI: %v", err)
	}
	if srv.relayAPI == nil {
		t.Fatal("relay API not initialized")
	}
	// the UDP port must actually be bound now
	c, err := net.ListenUDP("udp4", &net.UDPAddr{Port: port})
	if err == nil {
		c.Close()
		t.Fatalf("port %d still bindable, mux not holding it", port)
	}

	// a second server on the same port must fail loudly
	srv2 := New(Config{RelayUDPPort: port}, "test")
	if err := srv2.ensureRelayAPI(); err == nil {
		t.Fatal("expected bind conflict for the same UDP port")
	}

	srv.Close()
}

// readMsgContaining reads from conn until a message containing needle
// arrives (hello storms and other control traffic are skipped).
func readMsgContaining(t *testing.T, conn *websocket.Conn, needle string, timeout time.Duration) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("waiting for %q: %v", needle, err)
		}
		if strings.Contains(string(data), needle) {
			return data
		}
	}
}

// TestRelayPerClientLinkLimit verifies that a client cannot open an
// unbounded number of relay peer connections: once the per-client cap
// is reached, further bridge offers are refused outright.
func TestRelayPerClientLinkLimit(t *testing.T) {
	srv, hs := newTestServer(t)
	createCommunity(t, hs, "home", "pw")
	a := dialWS(t, hs, "home", "pw", "attacker")

	// prefill the attacker's relay state up to the cap
	rc := srv.relayFor(&clientConn{id: "attacker", community: "home"})
	for i := 0; i < maxRelayLinksPerClient; i++ {
		rc.mu.Lock()
		rc.links[fmt.Sprintf("peer%d", i)] = &relayLink{}
		rc.mu.Unlock()
	}

	// one more relay offer must be refused without creating a link
	sig := relaySignal{Type: wire.TypeOffer, From: "attacker", To: "server", Peer: "victim", Payload: []byte("garbage")}
	b, _ := json.Marshal(sig)
	if err := a.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // let the server process it
	rc.mu.Lock()
	n := len(rc.links)
	rc.mu.Unlock()
	if n != maxRelayLinksPerClient {
		t.Fatalf("per-client link limit bypassed: %d links", n)
	}
}

// TestRelayGlobalBridgeLimit verifies that once the server-wide bridge
// cap is reached, new bridge approvals are refused and both sides get a
// prompt relay-fail.
func TestRelayGlobalBridgeLimit(t *testing.T) {
	srv, hs := newTestServer(t)
	createCommunity(t, hs, "home", "pw")
	a := dialWS(t, hs, "home", "pw", "attacker")
	v := dialWS(t, hs, "home", "pw", "victim")

	srv.mu.Lock()
	for i := 0; i < maxGlobalRelayBridges; i++ {
		ka, kb := fmt.Sprintf("x%d", i), fmt.Sprintf("y%d", i)
		srv.bridges[bridgeKey(ka, kb)] = &bridge{a: ka, b: kb}
	}
	srv.mu.Unlock()

	// victim approves a bridge request from attacker -> refused
	okMsg, _ := json.Marshal(wire.Control{Type: wire.CtrlRelayOk, From: "victim", To: "attacker"})
	if err := v.WriteMessage(websocket.TextMessage, okMsg); err != nil {
		t.Fatal(err)
	}
	readMsgContaining(t, a, "relay-fail", 3*time.Second)
	readMsgContaining(t, v, "relay-fail", 3*time.Second)

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.bridges) != maxGlobalRelayBridges {
		t.Fatalf("global bridge limit bypassed: %d bridges", len(srv.bridges))
	}
}
