// Package signal implements the wrtunnel signaling server.
//
// It accepts WebSocket connections from clients grouped into password
// protected communities, relays end-to-end encrypted signaling
// envelopes between community members, and — when direct P2P fails —
// bridges client traffic through itself: the server acts as a WebRTC
// peer toward each client and pipes data channels between clients that
// requested a relay, so no separate TURN server is required.
package signal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/ice/v2"
	"github.com/pion/webrtc/v3"
	"wrtunnel/internal/console"
	"wrtunnel/internal/wire"
)

const (
	relayLabelPrefix = "relay:"
	udpChanPrefix    = "wrtunnel-udp" // must match tunnel.udpLabel
	maxReadMessage   = 2 << 20        // 2 MiB

	// Relay resource caps, in the spirit of RustDesk's AnswererSlot (16)
	// and PunchPool (32): a malicious or misbehaving community member
	// must not be able to exhaust server memory by flooding relay
	// requests or opening stray data channels.
	maxRelayLinksPerClient = 16  // concurrent relay peer connections per client
	maxGlobalRelayBridges  = 128 // concurrent relay bridges server-wide
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
}

// labelInSDP extracts the data channel label from an offer SDP.
var labelInSDP = regexp.MustCompile(`(?m)^a=label:(.+)$`)

// ErrCommunityNotFound is returned when a community does not exist.
var ErrCommunityNotFound = errors.New("community not found")

// Community is a password-protected group of peers.
type Community struct {
	ID         string `json:"id"`
	Password   string `json:"password,omitempty"`
	Persistent bool   `json:"persistent"`
	Key        string `json:"key,omitempty"` // E2E key shown to community owner
}

// Config is the persisted server configuration.
type Config struct {
	Listen        string      `json:"listen"`        // signaling + management API
	ConsoleListen string      `json:"consoleListen"` // web console (may be empty)
	APIPassword   string      `json:"apiPassword,omitempty"`
	Token         string      `json:"token,omitempty"`
	ICEServers    []string    `json:"iceServers,omitempty"`
	PublicIPs     []string    `json:"publicIps,omitempty"`    // NAT 1:1 mapping advertised to clients (for relay behind NAT)
	RelayUDPPort  int         `json:"relayUdpPort,omitempty"` // fixed UDP port for relay ICE; 0 = OS-assigned
	Heartbeat     Duration    `json:"heartbeat"`
	P2PTimeout    Duration    `json:"p2pTimeout"`
	RelayTimeout  Duration    `json:"relayTimeout"`
	Communities   []Community `json:"communities,omitempty"`
}

// Duration is a time.Duration that serializes as a Go duration string.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// relaySignal is plaintext signaling exchanged between a client and the
// server for relay peer connections. Unlike E2E envelopes it carries the
// remote peer id so the server can route candidates correctly.
type relaySignal struct {
	Type    string `json:"t"`
	From    string `json:"from"`
	To      string `json:"to"`
	Peer    string `json:"peer,omitempty"`
	Payload []byte `json:"payload,omitempty"`
}

type clientConn struct {
	id          string
	community   string
	ws          *websocket.Conn
	out         chan []byte
	closeCh     chan struct{}
	closeOnce   sync.Once
	services    []string
	servicesUDP []string
	since       time.Time
}

// close signals the write loop once; a client that sends bye twice (or
// races it against a community deletion) must not panic the server on
// a double close of the channel.
func (cc *clientConn) close() {
	cc.closeOnce.Do(func() { close(cc.closeCh) })
}

type relayLink struct {
	pc   *webrtc.PeerConnection
	peer string // remote peer id this relay connection is for
}

type relayClient struct {
	id        string
	community string
	mu        sync.Mutex
	links     map[string]*relayLink // peer -> link
}

type bridge struct {
	a, b      string
	da, db    io.ReadWriteCloser
	since     time.Time
	closed    atomic.Bool
	started   atomic.Bool // guards against double io.Copy startup (see startBridge)
	bytesUp   atomic.Uint64
	bytesDown atomic.Uint64
}

// Server is the signaling + relay server.
type Server struct {
	cfg     Config
	cfgMu   sync.RWMutex
	cfgPath string

	mu          sync.Mutex
	communities map[string]*Community
	conns       map[string]map[string]*clientConn // community -> clientID -> conn
	relays      map[string]*relayClient           // clientID -> relay state
	expect      map[string]map[string]time.Time   // community -> "a|b" -> deadline
	bridges     map[string]*bridge                // "a|b" -> TCP (mux) bridge
	bridgesUDP  map[string]*bridge                // "a|b" -> UDP (unreliable) bridge
	parked      map[string]io.ReadWriteCloser     // "a|b" -> TCP channel awaiting its peer
	parkedUDP   map[string]io.ReadWriteCloser     // "a|b" -> UDP channel awaiting its peer

	eventsMu  sync.Mutex
	events    []console.Event
	eventSubs map[chan console.Event]struct{}

	version string
	started time.Time
	httpSrv *http.Server
	ctx     context.Context

	relayOnce sync.Once
	relayAPI  *webrtc.API
	relayErr  error
}

// New creates a server with the given configuration.
func New(cfg Config, version string) *Server {
	s := &Server{
		cfg:         cfg,
		version:     version,
		started:     time.Now(),
		communities: make(map[string]*Community),
		conns:       make(map[string]map[string]*clientConn),
		relays:      make(map[string]*relayClient),
		expect:      make(map[string]map[string]time.Time),
		bridges:     make(map[string]*bridge),
		bridgesUDP:  make(map[string]*bridge),
		parked:      make(map[string]io.ReadWriteCloser),
		parkedUDP:   make(map[string]io.ReadWriteCloser),
		eventSubs:   make(map[chan console.Event]struct{}),
	}
	for i := range cfg.Communities {
		c := cfg.Communities[i]
		s.communities[c.ID] = &c
	}
	return s
}

// SetConfigPath records where the configuration should be persisted.
func (s *Server) SetConfigPath(path string) {
	s.mu.Lock()
	s.cfgPath = path
	s.mu.Unlock()
}

// LoadConfig reads persisted configuration from path and merges it over
// the given defaults.
func LoadConfig(path string, defaults Config) (Config, error) {
	cfg := defaults
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return defaults, err
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return defaults, fmt.Errorf("parsing %s: %w", path, err)
	}
	return cfg, nil
}

// SaveConfig persists the current configuration atomically.
func (s *Server) SaveConfig(path string) error {
	s.cfgMu.RLock()
	cfg := s.cfg
	s.cfgMu.RUnlock()
	if path == "" {
		return nil
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Handler returns the HTTP handler (also used by tests with httptest).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handleWS)
	mux.HandleFunc("/api/communities", s.handleManagement)
	mux.HandleFunc("/api/config", s.handleConfigAPI)
	mux.HandleFunc("/api/status", s.handleStatus)
	mux.HandleFunc("/api/events", s.handleEvents)
	mux.Handle("/", console.New(s))
	return mux
}

// Open starts listening.
func (s *Server) Open(ctx context.Context) error {
	s.ctx = ctx
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return err
	}
	if err := s.ensureRelayAPI(); err != nil {
		_ = ln.Close()
		return err
	}
	switch {
	case s.cfg.RelayUDPPort > 0 && len(s.cfg.PublicIPs) > 0:
		s.logInfo("relay: fixed UDP port %d, advertised public addresses %v", s.cfg.RelayUDPPort, s.cfg.PublicIPs)
	case s.cfg.RelayUDPPort > 0:
		s.logInfo("relay: fixed UDP port %d", s.cfg.RelayUDPPort)
	case len(s.cfg.PublicIPs) > 0:
		s.logInfo("relay: advertised public addresses %v (UDP port is OS-assigned; consider --relay-udp-port)", s.cfg.PublicIPs)
	default:
		s.logInfo("relay: built-in bridging enabled (UDP port OS-assigned; set --relay-udp-port and --public-ip when deployed behind NAT)")
	}
	s.httpSrv = &http.Server{Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.httpSrv.Shutdown(shutdownCtx)
	}()
	go s.janitor()
	s.logInfo("listening for clients on %s", s.cfg.Listen)
	if s.cfg.ConsoleListen != "" {
		if err := s.openConsole(ctx); err != nil {
			return err
		}
	}
	go func() {
		if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logError("serve: %v", err)
		}
	}()
	return nil
}

func (s *Server) openConsole(ctx context.Context) error {
	token := s.consoleToken()
	if token == "" {
		return errors.New("console enabled but no token configured; set --token")
	}
	ln, err := net.Listen("tcp", s.cfg.ConsoleListen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	host, _, _ := net.SplitHostPort(s.cfg.ConsoleListen)
	if host == "" {
		host = "127.0.0.1"
	}
	s.logInfo("web console listening on http://%s (token: %s)", host, token)
	go func() { _ = srv.Serve(ln) }()
	return nil
}

func (s *Server) consoleToken() string {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg.Token
}

// Close shuts the server down.
func (s *Server) Close() error {
	if s.httpSrv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpSrv.Shutdown(ctx)
}

// ---- communities ----

func (s *Server) upsertCommunity(c *Community) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.communities[c.ID] = c
}

func (s *Server) getCommunity(id string) (*Community, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.communities[id]
	return c, ok
}

func (s *Server) listCommunities() []*Community {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Community, 0, len(s.communities))
	for _, c := range s.communities {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Server) deleteCommunity(id string) error {
	s.mu.Lock()
	_, ok := s.communities[id]
	if !ok {
		s.mu.Unlock()
		return ErrCommunityNotFound
	}
	delete(s.communities, id)
	conns := s.conns[id]
	delete(s.conns, id)
	delete(s.expect, id)
	s.mu.Unlock()

	for _, cc := range conns {
		select {
		case cc.out <- []byte(`{"t":"bye"}`):
		default:
		}
		close(cc.closeCh)
		_ = cc.ws.Close()
	}
	s.removeCommunityBridges(conns)
	s.publish(console.Event{Time: time.Now(), Kind: "community-deleted", Community: id})
	return nil
}

func (s *Server) removeCommunityBridges(conns map[string]*clientConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var victims []string
	// both the TCP (mux) and UDP bridge tables must be scanned: a link
	// whose TCP bridge already ended can still have a live UDP bridge
	for _, bridges := range []map[string]*bridge{s.bridges, s.bridgesUDP} {
		for key, b := range bridges {
			if _, ok := conns[b.a]; ok {
				victims = append(victims, key)
				continue
			}
			if _, ok := conns[b.b]; ok {
				victims = append(victims, key)
			}
		}
	}
	for _, key := range victims {
		s.closeBridgeLocked(key)
	}
}

// ---- WebSocket ----

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	community := r.URL.Query().Get("community")
	password := r.URL.Query().Get("password")
	if community == "" || password == "" {
		http.Error(w, "community and password are required", http.StatusBadRequest)
		return
	}
	c, ok := s.getCommunity(community)
	if !ok {
		http.Error(w, "community not found", http.StatusNotFound)
		return
	}
	if c.Password != password {
		http.Error(w, "wrong password", http.StatusUnauthorized)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	// the first message must be an introduction claiming a client id
	heartbeat := s.heartbeat()
	_ = ws.SetReadDeadline(time.Now().Add(heartbeat))
	_, data, err := ws.ReadMessage()
	if err != nil {
		s.logDebug("introduction read from new client failed: %v", err)
		_ = ws.Close()
		return
	}
	if !wire.IsControl(data) {
		s.logDebug("new client did not introduce itself")
		_ = ws.Close()
		return
	}
	ctrl, err := wire.UnmarshalControl(data)
	if err != nil || ctrl.Type != wire.CtrlHello || ctrl.ID == "" {
		s.logDebug("new client sent an invalid introduction")
		_ = ws.Close()
		return
	}

	cc := &clientConn{
		id:        ctrl.ID,
		community: community,
		ws:        ws,
		out:       make(chan []byte, 64),
		closeCh:   make(chan struct{}),
		since:     time.Now(),
	}

	s.mu.Lock()
	if _, alive := s.communities[community]; !alive {
		// the community was deleted between the initial auth check and
		// this registration: do not resurrect it
		s.mu.Unlock()
		_ = ws.Close()
		return
	}
	if s.conns[community] == nil {
		s.conns[community] = make(map[string]*clientConn)
	}
	if _, taken := s.conns[community][cc.id]; taken {
		s.mu.Unlock()
		s.logDebug("client id %s already taken in %s", cc.id, community)
		_ = ws.Close()
		return
	}
	// compute the member list BEFORE registering, so the newcomer is
	// not introduced to itself
	members := s.communityMembersLocked(community)
	s.conns[community][cc.id] = cc
	cc.services = ctrl.Services
	cc.servicesUDP = ctrl.ServicesUDP
	s.mu.Unlock()

	// introduce the newcomer to every existing member
	for _, id := range members {
		if m := s.memberConn(community, id); m != nil {
			msg, _ := json.Marshal(wire.Control{Type: wire.CtrlHello, ID: id, Services: m.services, ServicesUDP: m.servicesUDP})
			select {
			case cc.out <- msg:
			default:
				s.logDebug("outbound queue full while introducing %s to %s", cc.id, id)
			}
		}
	}

	// introduce the newcomer to everyone else
	helloMsg, _ := json.Marshal(wire.Control{Type: wire.CtrlHello, ID: cc.id, Services: cc.services, ServicesUDP: cc.servicesUDP})
	s.broadcastExcept(community, cc.id, helloMsg)

	s.logEvent("client-joined", community, cc.id)
	s.publish(console.Event{Time: time.Now(), Kind: "client-joined", Community: community, Client: cc.id})

	defer func() {
		s.removeClient(cc)
		_ = ws.Close()
	}()

	writeErr := make(chan error, 1)
	go func() {
		for {
			select {
			case msg, ok := <-cc.out:
				if !ok {
					return
				}
				if err := ws.WriteMessage(websocket.TextMessage, msg); err != nil {
					writeErr <- err
					return
				}
			case <-cc.closeCh:
				return
			}
		}
	}()

	_ = ws.SetReadDeadline(time.Now().Add(heartbeat))
	ws.SetPongHandler(func(string) error {
		_ = ws.SetReadDeadline(time.Now().Add(heartbeat))
		return nil
	})

	pings := time.NewTicker(heartbeat / 2)
	defer pings.Stop()

	errs := make(chan error, 1)
	go func() {
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				errs <- err
				return
			}
			if len(data) > maxReadMessage {
				continue
			}
			s.handleClientMessage(cc, data)
		}
	}()

	for {
		select {
		case <-cc.closeCh:
			return
		case err := <-errs:
			if err != nil && !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				s.logDebug("read from %s failed: %v", cc.id, err)
			}
			return
		case <-pings.C:
			_ = ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(heartbeat))
		}
	}
}

func (s *Server) expireStaleBridges(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	timeout := s.relayTimeout()
	var dead []string
	// a bridge entry whose channels never fully paired holds a slot in
	// the global cap forever: nothing else closes it (no io.Copy is
	// running), so the janitor reclaims it after the relay timeout
	for _, bridges := range []map[string]*bridge{s.bridges, s.bridgesUDP} {
		for key, b := range bridges {
			if (b.da == nil || b.db == nil) && now.Sub(b.since) > timeout {
				dead = append(dead, key)
			}
		}
	}
	for _, key := range dead {
		s.closeBridgeLocked(key)
	}
}

func (s *Server) memberConn(community, id string) *clientConn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns[community][id]
}

func (s *Server) communityMembersLocked(community string) []string {
	ids := make([]string, 0, len(s.conns[community]))
	for id := range s.conns[community] {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (s *Server) removeClient(cc *clientConn) {
	s.mu.Lock()
	conns := s.conns[cc.community]
	if conns != nil {
		delete(conns, cc.id)
		if len(conns) == 0 {
			delete(s.conns, cc.community)
		}
	}
	if rc := s.relays[cc.id]; rc != nil {
		rc.mu.Lock()
		for peer, l := range rc.links {
			if l.pc != nil {
				_ = l.pc.Close()
			}
			// fail the bridge for this peer unconditionally: the gate on
			// s.bridges here previously leaked live UDP bridges (and
			// parked channels) whenever the TCP bridge had already ended
			// but the UDP bridge of the same link was still up
			s.closeBridgeLocked(bridgeKey(cc.id, peer))
		}
		rc.links = make(map[string]*relayLink)
		rc.mu.Unlock()
		delete(s.relays, cc.id)
	}
	// fail pending expectations involving this client
	for key := range s.expect[cc.community] {
		parts := strings.SplitN(key, "|", 2)
		if len(parts) == 2 && (parts[0] == cc.id || parts[1] == cc.id) {
			delete(s.expect[cc.community], key)
			other := parts[1]
			if parts[0] == cc.id {
				other = parts[0]
			}
			if oc := s.conns[cc.community][other]; oc != nil {
				select {
				case oc.out <- []byte(`{"t":"relay-fail"}`):
				default:
				}
			}
		}
	}
	s.mu.Unlock()

	s.broadcastExcept(cc.community, cc.id, []byte(`{"t":"bye"}`))
	s.logEvent("client-left", cc.community, cc.id)
	s.publish(console.Event{Time: time.Now(), Kind: "client-left", Community: cc.community, Client: cc.id})
}

// handleClientMessage dispatches one message from a client.
func (s *Server) handleClientMessage(cc *clientConn, data []byte) {
	if wire.IsControl(data) {
		ctrl, err := wire.UnmarshalControl(data)
		if err != nil {
			s.logDebug("malformed control frame from %s", cc.id)
			return
		}
		switch ctrl.Type {
		case wire.CtrlHello:
			s.mu.Lock()
			cc.services = ctrl.Services
			cc.servicesUDP = ctrl.ServicesUDP
			s.mu.Unlock()
		case wire.CtrlRelayReq:
			s.handleRelayRequest(cc, ctrl.To)
		case wire.CtrlRelayOk:
			s.handleRelayOk(cc, ctrl)
		case wire.CtrlBye:
			cc.close()
		}
		return
	}

	// relay signaling toward the server itself (plaintext)
	if bytes := data; isRelayToServer(bytes) {
		var sig relaySignal
		if err := json.Unmarshal(bytes, &sig); err != nil {
			return
		}
		s.handleRelaySignal(cc, sig)
		return
	}

	// end-to-end envelope, opaque to the server
	var env wire.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		s.logDebug("unrecognized message from %s", cc.id)
		return
	}
	if env.To == "" || env.To == "server" {
		s.logDebug("undeliverable envelope from %s", cc.id)
		return
	}
	s.deliverEnvelope(cc, env)
}

// isRelayToServer reports whether an unencrypted message is relay
// signaling addressed to the server.
func isRelayToServer(data []byte) bool {
	var sig relaySignal
	if err := json.Unmarshal(data, &sig); err != nil {
		return false
	}
	return sig.To == "server" && (sig.Type == wire.TypeOffer || sig.Type == wire.TypeAnswer || sig.Type == wire.TypeCandidate)
}

func (s *Server) deliverEnvelope(from *clientConn, env wire.Envelope) {
	to := s.memberConn(from.community, env.To)
	if to == nil {
		return
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return
	}
	select {
	case to.out <- payload:
	default:
		s.logDebug("dropping message for %s: outbound queue full", env.To)
	}
}

func (s *Server) broadcastExcept(community, exceptID string, msg []byte) {
	s.mu.Lock()
	recipients := make([]*clientConn, 0, len(s.conns[community]))
	for id, cc := range s.conns[community] {
		if id != exceptID {
			recipients = append(recipients, cc)
		}
	}
	s.mu.Unlock()
	for _, cc := range recipients {
		select {
		case cc.out <- msg:
		default:
		}
	}
}

// ---- relay bridging ----

// handleRelayRequest coordinates a relay bridge between cc and the peer
// with the given id.
func (s *Server) handleRelayRequest(cc *clientConn, to string) {
	if to == "" || to == cc.id {
		return
	}
	target := s.memberConn(cc.community, to)
	if target == nil {
		return
	}
	s.mu.Lock()
	deadline := time.Now().Add(s.relayTimeout())
	if s.expect[cc.community] == nil {
		s.expect[cc.community] = make(map[string]time.Time)
	}
	s.expect[cc.community][bridgeKey(cc.id, to)] = deadline
	s.mu.Unlock()

	payload, _ := json.Marshal(wire.Control{Type: wire.CtrlRelayReq, From: cc.id, To: to})
	select {
	case target.out <- payload:
	default:
	}
}

// handleRelayOk is called when a client accepts a bridge request; the
// server then approves the bridge for both sides.
func (s *Server) handleRelayOk(cc *clientConn, ctrl wire.Control) {
	other := ctrl.To
	if other == "" || other == cc.id {
		return
	}
	s.mu.Lock()
	key := bridgeKey(other, cc.id)
	delete(s.expect[cc.community], key)
	// create the bridge entry if this is the approving side
	if _, ok := s.bridges[key]; !ok {
		if len(s.bridges) >= maxGlobalRelayBridges {
			target := s.conns[cc.community][other]
			s.mu.Unlock()
			s.logError("relay: global bridge limit (%d) reached; refusing bridge %s", maxGlobalRelayBridges, key)
			// fail both sides promptly so they can retry later
			if target != nil {
				select {
				case target.out <- []byte(`{"t":"relay-fail"}`):
				default:
				}
			}
			select {
			case cc.out <- []byte(`{"t":"relay-fail"}`):
			default:
			}
			return
		}
		s.bridges[key] = &bridge{
			a:     other,
			b:     cc.id,
			since: time.Now(),
		}
		// the UDP (unreliable) channel of the same link pairs against
		// the same key; its channels arrive independently
		s.bridgesUDP[key] = &bridge{
			a:     other,
			b:     cc.id,
			since: time.Now(),
		}
		// adopt a channel that may have arrived before the bridge existed
		if dc, ok := s.parked[key]; ok {
			b := s.bridges[key]
			b.da = dc
			delete(s.parked, key)
		}
		if dc, ok := s.parkedUDP[key]; ok {
			b := s.bridgesUDP[key]
			b.da = dc
			delete(s.parkedUDP, key)
		}
	}
	target := s.conns[cc.community][other]
	s.mu.Unlock()
	if target == nil {
		return
	}

	// approve the bridge for the requester: it learns that the acceptor
	// agreed, so it should open its relay channel toward the server
	payload, _ := json.Marshal(wire.Control{Type: wire.CtrlRelayOk, From: cc.id, To: other})
	select {
	case target.out <- payload:
	default:
	}
	// remind the acceptor to open its side toward the server
	payload2, _ := json.Marshal(wire.Control{Type: wire.CtrlRelayOk, From: other, To: cc.id})
	select {
	case cc.out <- payload2:
	default:
	}
}

// handleRelaySignal handles plaintext offer/answer/candidate messages
// from a client for a relay peer connection.
func (s *Server) handleRelaySignal(cc *clientConn, sig relaySignal) {
	switch sig.Type {
	case wire.TypeOffer:
		s.relayAnswer(cc, sig)
	case wire.TypeCandidate:
		s.relayCandidate(cc, sig)
	}
}

func (s *Server) relayAnswer(cc *clientConn, sig relaySignal) {
	peer := sig.Peer
	if peer == "" {
		peer = peerFromSDP(string(sig.Payload))
	}
	if peer == "" {
		s.logDebug("relay: offer for %s has no peer label", cc.id)
		return
	}
	rc := s.relayFor(cc)
	link := s.relayLink(rc, peer)
	if link == nil {
		rc.mu.Lock()
		full := len(rc.links) >= maxRelayLinksPerClient
		rc.mu.Unlock()
		if full {
			s.logError("relay: %s exceeded the per-client link limit (%d); refusing bridge for peer %s", cc.id, maxRelayLinksPerClient, peer)
			return
		}
		pc, err := s.newRelayPeerConnection(cc, peer)
		if err != nil {
			s.logError("relay: creating pc for %s: %v", cc.id, err)
			return
		}
		link = &relayLink{pc: pc, peer: peer}
		rc.mu.Lock()
		rc.links[peer] = link
		rc.mu.Unlock()
	}

	var offer webrtc.SessionDescription
	if err := json.Unmarshal(sig.Payload, &offer); err != nil {
		return
	}
	if err := link.pc.SetRemoteDescription(offer); err != nil {
		s.logError("relay: remote description for %s: %v", cc.id, err)
		return
	}
	answer, err := link.pc.CreateAnswer(nil)
	if err != nil {
		s.logError("relay: answer for %s: %v", cc.id, err)
		return
	}
	if err := link.pc.SetLocalDescription(answer); err != nil {
		s.logError("relay: local description for %s: %v", cc.id, err)
		return
	}
	payload, _ := json.Marshal(answer)
	out, _ := json.Marshal(relaySignal{Type: wire.TypeAnswer, From: "server", To: cc.id, Peer: peer, Payload: payload})
	select {
	case cc.out <- out:
	default:
	}
}

func (s *Server) relayCandidate(cc *clientConn, sig relaySignal) {
	rc := s.relayFor(cc)
	link := s.relayLink(rc, sig.Peer)
	if link == nil {
		return
	}
	var init webrtc.ICECandidateInit
	if err := json.Unmarshal(sig.Payload, &init); err != nil {
		return
	}
	if err := link.pc.AddICECandidate(init); err != nil {
		s.logDebug("relay: adding candidate for %s: %v", cc.id, err)
	}
}

func (s *Server) relayFor(cc *clientConn) *relayClient {
	s.mu.Lock()
	rc := s.relays[cc.id]
	if rc == nil {
		rc = &relayClient{
			id:        cc.id,
			community: cc.community,
			links:     make(map[string]*relayLink),
		}
		s.relays[cc.id] = rc
	}
	s.mu.Unlock()
	return rc
}

func (s *Server) relayLink(rc *relayClient, peer string) *relayLink {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.links[peer]
}

// relayAPI creates peer connections whose data channels can be detached
// (required for bridging raw bytes between clients). When RelayUDPPort
// or PublicIPs are configured, the ICE side is pinned so that relays
// work behind NAT and through firewalls with a single UDP port.
func (s *Server) ensureRelayAPI() error {
	s.relayOnce.Do(func() {
		se := webrtc.SettingEngine{}
		se.DetachDataChannels()
		if s.cfg.RelayUDPPort > 0 {
			conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: s.cfg.RelayUDPPort})
			if err != nil {
				s.relayErr = fmt.Errorf("relay udp port %d: %w", s.cfg.RelayUDPPort, err)
				return
			}
			se.SetICEUDPMux(ice.NewUDPMuxDefault(ice.UDPMuxParams{UDPConn: conn}))
		}
		if len(s.cfg.PublicIPs) > 0 {
			se.SetNAT1To1IPs(s.cfg.PublicIPs, webrtc.ICECandidateTypeHost)
		}
		s.relayAPI = webrtc.NewAPI(webrtc.WithSettingEngine(se))
	})
	return s.relayErr
}

func (s *Server) newRelayPeerConnection(cc *clientConn, peer string) (*webrtc.PeerConnection, error) {
	if err := s.ensureRelayAPI(); err != nil {
		return nil, err
	}
	iceServers := s.iceServers()
	pc, err := s.relayAPI.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers})
	if err != nil {
		return nil, err
	}
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		payload, _ := json.Marshal(c.ToJSON())
		// Peer MUST be set: the client locates its relay link by sig.Peer,
		// and without it every server candidate was silently dropped. The
		// client then never learned the server's <ip>:8890 candidate, never
		// sent a check there, and address-restricted client NATs blocked
		// the server's own checks as well — relay ICE could then only work
		// on loopback (peer-reflexive discovery) and failed across real
		// networks (fixed in v2.2.4).
		out, _ := json.Marshal(relaySignal{Type: wire.TypeCandidate, From: "server", To: cc.id, Peer: peer, Payload: payload})
		select {
		case cc.out <- out:
		default:
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		// Disconnected is transient (consent renewal, Wi-Fi roaming);
		// dropping the link there would churn healthy bridges. Only
		// Failed/Closed are terminal.
		switch state {
		case webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed:
			s.removeRelayLink(cc.id)
		case webrtc.PeerConnectionStateDisconnected:
			s.logDebug("relay: pc for %s disconnected (transient); keeping link", cc.id)
		}
	})
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		s.logDebug("relay: data channel %q from %s", dc.Label(), cc.id)
		if strings.HasPrefix(dc.Label(), udpChanPrefix) {
			// the UDP bridge channel must be unordered and unreliable
			if dc.Ordered() || dc.MaxRetransmits() == nil {
				s.logDebug("relay: rejecting data channel %q from %s: udp channel must be unordered+unreliable", dc.Label(), cc.id)
				_ = dc.Close()
				return
			}
		} else {
			// mux bridging assumes ordered, reliable delivery
			if !dc.Ordered() || dc.MaxPacketLifeTime() != nil || dc.MaxRetransmits() != nil {
				s.logDebug("relay: rejecting data channel %q from %s: bridging requires ordered+reliable delivery", dc.Label(), cc.id)
				_ = dc.Close()
				return
			}
		}
		go func() {
			open := make(chan struct{})
			dc.OnOpen(func() { close(open) })
			select {
			case <-open:
			case <-time.After(10 * time.Second):
				s.logError("relay: data channel %q from %s never opened", dc.Label(), cc.id)
				return
			}
			s.onRelayChannelOpen(cc, dc)
		}()
	})
	return pc, nil
}

func (s *Server) removeRelayLink(clientID string) {
	s.mu.Lock()
	rc := s.relays[clientID]
	s.mu.Unlock()
	if rc == nil {
		return
	}
	rc.mu.Lock()
	peers := make([]string, 0, len(rc.links))
	for peer := range rc.links {
		peers = append(peers, peer)
	}
	rc.mu.Unlock()
	for _, peer := range peers {
		s.dropRelayLink(clientID, peer)
	}
}

func (s *Server) dropRelayLink(clientID, peer string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rc := s.relays[clientID]
	if rc != nil {
		rc.mu.Lock()
		if l := rc.links[peer]; l != nil {
			_ = l.pc.Close()
			delete(rc.links, peer)
		}
		rc.mu.Unlock()
	}
	key := bridgeKey(clientID, peer)
	s.closeBridgeLocked(key)
	delete(s.parked, key)
	delete(s.parkedUDP, key)
}

// onRelayChannelOpen pairs an opened relay data channel with its peer.
// Both the TCP (mux) and the UDP (unreliable) channel of a link are
// paired independently, by channel label.
func (s *Server) onRelayChannelOpen(cc *clientConn, dc *webrtc.DataChannel) {
	s.logDebug("relay: channel open %q from %s", dc.Label(), cc.id)
	var prefix string
	if strings.HasPrefix(dc.Label(), udpChanPrefix) {
		prefix = udpChanPrefix
	} else if strings.HasPrefix(dc.Label(), relayLabelPrefix) {
		prefix = relayLabelPrefix
	} else {
		return
	}
	peer := strings.TrimPrefix(dc.Label(), prefix)
	peer = strings.TrimPrefix(peer, ":") // udp labels carry a separator
	if peer == "" {
		return
	}

	detached, err := dc.Detach()
	if err != nil {
		s.logError("relay: detaching channel for %s: %v", cc.id, err)
		return
	}

	s.mu.Lock()
	key := bridgeKey(cc.id, peer)
	var bridges map[string]*bridge
	var parked map[string]io.ReadWriteCloser
	if prefix == udpChanPrefix {
		bridges, parked = s.bridgesUDP, s.parkedUDP
	} else {
		bridges, parked = s.bridges, s.parked
	}
	b, ok := bridges[key]
	s.logDebug("relay: pairing %s channel for %s (key=%s, bridge exists=%v)", map[bool]string{true: "udp", false: "tcp"}[prefix == udpChanPrefix], cc.id, key, ok)
	if !ok {
		// park until the other side arrives (or the expectation expires)
		if len(parked) >= maxGlobalRelayBridges {
			s.mu.Unlock()
			_ = detached.Close()
			s.logError("relay: parked-channel limit (%d) reached; dropping stray channel from %s", maxGlobalRelayBridges, cc.id)
			return
		}
		parked[key] = detached
		s.mu.Unlock()
		return
	}
	if b.da == nil {
		b.da = detached
	} else {
		b.db = detached
	}
	s.logDebug("relay: paired %s channel %q from %s (da=%v db=%v)", map[bool]string{true: "udp", false: "tcp"}[prefix == udpChanPrefix], dc.Label(), cc.id, b.da != nil, b.db != nil)
	s.mu.Unlock()

	if b.da != nil && b.db != nil {
		s.startBridge(key, prefix == udpChanPrefix)
	}
}

func (s *Server) startBridge(key string, isUDP bool) {
	s.mu.Lock()
	bridges := s.bridges
	if isUDP {
		bridges = s.bridgesUDP
	}
	b, ok := bridges[key]
	if ok && (b.da == nil || b.db == nil) {
		ok = false
	}
	// the pairing check in onRelayChannelOpen runs outside the lock, so
	// both channel callbacks can observe the completed pair and race
	// into here; a second start would duplicate every byte four ways
	if ok && !b.started.CompareAndSwap(false, true) {
		ok = false
	}
	s.mu.Unlock()
	if !ok {
		return
	}
	kind := "tcp"
	if isUDP {
		kind = "udp"
	}
	s.logEvent("bridge-started", "", fmt.Sprintf("%s <-> %s (%s)", b.a, b.b, kind))
	s.publish(console.Event{Time: time.Now(), Kind: "bridge-started", A: b.a, B: b.b})
	done := make(chan struct{}, 2)
	go func() {
		n, _ := io.Copy(b.db, b.da)
		b.bytesUp.Add(uint64(n))
		_ = b.db.Close()
		done <- struct{}{}
	}()
	go func() {
		n, _ := io.Copy(b.da, b.db)
		b.bytesDown.Add(uint64(n))
		_ = b.da.Close()
		done <- struct{}{}
	}()
	go func() {
		<-done
		<-done
		s.mu.Lock()
		s.closeBridgeLocked(bridgeKey(b.a, b.b))
		s.mu.Unlock()
		s.publish(console.Event{Time: time.Now(), Kind: "bridge-stopped", A: b.a, B: b.b})
	}()
}

func (s *Server) closeBridgeLocked(key string) {
	for _, m := range []map[string]*bridge{s.bridges, s.bridgesUDP} {
		b, ok := m[key]
		if !ok {
			continue
		}
		if b.closed.Swap(true) {
			continue
		}
		delete(m, key)
		if b.da != nil {
			_ = b.da.Close()
		}
		if b.db != nil {
			_ = b.db.Close()
		}
	}
	delete(s.parked, key)
	delete(s.parkedUDP, key)
}

// janitor expires stale relay expectations.
func (s *Server) janitor() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			now := time.Now()
			s.mu.Lock()
			for community, expects := range s.expect {
				for key, deadline := range expects {
					if now.After(deadline) {
						delete(expects, key)
						parts := strings.SplitN(key, "|", 2)
						for _, id := range parts {
							if oc := s.conns[community][id]; oc != nil {
								select {
								case oc.out <- []byte(`{"t":"relay-fail"}`):
								default:
								}
							}
						}
						// also drop channels parked for this bridge: with the
						// expectation expired they will never pair, and letting
						// them linger leaks a data channel per abandoned bridge
						for _, parked := range []map[string]io.ReadWriteCloser{s.parked, s.parkedUDP} {
							if dc, ok := parked[key]; ok {
								delete(parked, key)
								_ = dc.Close()
							}
						}
					}
				}
				if len(expects) == 0 {
					delete(s.expect, community)
				}
			}
			s.mu.Unlock()
			// takes s.mu itself; must run outside the lock above
			s.expireStaleBridges(now)
		}
	}
}

func bridgeKey(a, b string) string {
	if a < b {
		return a + "|" + b
	}
	return b + "|" + a
}

// peerFromSDP extracts the data channel label from an offer SDP.
func peerFromSDP(sdp string) string {
	m := labelInSDP.FindStringSubmatch(sdp)
	if len(m) < 2 {
		return ""
	}
	label := strings.TrimSpace(m[1])
	if strings.HasPrefix(label, relayLabelPrefix) {
		return strings.TrimPrefix(label, relayLabelPrefix)
	}
	return ""
}

// ---- console API ----

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if !s.consoleAuthorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.Status())
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if !s.consoleAuthorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan console.Event, 16)
	s.subscribeEvents(ch)
	defer s.unsubscribeEvents(ch)

	// replay recent events
	for _, ev := range s.Events() {
		if b, err := json.Marshal(ev); err == nil {
			fmt.Fprintf(w, "data: %s\n\n", b)
		}
	}
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
		}
	}
}

func (s *Server) handleConfigAPI(w http.ResponseWriter, r *http.Request) {
	if !s.consoleAuthorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.ConfigSnapshot())
	case http.MethodPut:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.UpdateConfig(body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) consoleAuthorized(r *http.Request) bool {
	token := s.consoleToken()
	if token == "" {
		return true
	}
	if got := r.Header.Get("X-WRT-Token"); got == token {
		return true
	}
	return r.URL.Query().Get("token") == token
}

func (s *Server) subscribeEvents(ch chan console.Event) {
	s.eventsMu.Lock()
	s.eventSubs[ch] = struct{}{}
	s.eventsMu.Unlock()
}

func (s *Server) unsubscribeEvents(ch chan console.Event) {
	s.eventsMu.Lock()
	delete(s.eventSubs, ch)
	s.eventsMu.Unlock()
}

// ---- stats ----

func (s *Server) Status() console.Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	communities := make([]console.Community, 0, len(s.communities))
	for _, c := range s.communities {
		communities = append(communities, console.Community{
			ID:         c.ID,
			Clients:    len(s.conns[c.ID]),
			Persistent: c.Persistent,
			Key:        c.Key,
		})
	}
	sort.Slice(communities, func(i, j int) bool { return communities[i].ID < communities[j].ID })

	clients := make([]console.Client, 0)
	for community, conns := range s.conns {
		for id, cc := range conns {
			clients = append(clients, console.Client{
				Community: community,
				ID:        id,
				Services:  cc.services,
				Since:     cc.since,
			})
		}
	}
	sort.Slice(clients, func(i, j int) bool {
		if clients[i].Community != clients[j].Community {
			return clients[i].Community < clients[j].Community
		}
		return clients[i].ID < clients[j].ID
	})

	links := make([]console.Link, 0, len(s.bridges)+len(s.bridgesUDP))
	for _, b := range s.bridges {
		links = append(links, console.Link{
			A:         b.a,
			B:         b.b,
			Mode:      "relay",
			BytesUp:   b.bytesUp.Load(),
			BytesDown: b.bytesDown.Load(),
			Since:     b.since,
		})
	}
	// UDP bridges are reported with a distinct mode so the console can
	// tell the two bridge kinds apart
	for _, b := range s.bridgesUDP {
		links = append(links, console.Link{
			A:         b.a,
			B:         b.b,
			Mode:      "relay-udp",
			BytesUp:   b.bytesUp.Load(),
			BytesDown: b.bytesDown.Load(),
			Since:     b.since,
		})
	}
	sort.Slice(links, func(i, j int) bool { return links[i].Since.After(links[j].Since) })

	return console.Status{
		Version:     s.version,
		Uptime:      time.Since(s.started).Round(time.Second),
		Listen:      s.cfg.Listen,
		Communities: communities,
		Clients:     clients,
		Links:       links,
	}
}

func (s *Server) Events() []console.Event {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()
	out := make([]console.Event, len(s.events))
	copy(out, s.events)
	return out
}

func (s *Server) publish(ev console.Event) {
	s.eventsMu.Lock()
	if len(s.events) > 200 {
		s.events = s.events[1:]
	}
	s.events = append(s.events, ev)
	subs := make([]chan console.Event, 0, len(s.eventSubs))
	for ch := range s.eventSubs {
		subs = append(subs, ch)
	}
	s.eventsMu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *Server) logEvent(kind, community, client string) {
	s.logInfo("%s: %s (%s)", kind, client, community)
}

func (s *Server) logInfo(msg string, args ...any) {
	slog.Info("wrtunnel: " + fmt.Sprintf(msg, args...))
}

func (s *Server) logDebug(msg string, args ...any) {
	slog.Debug("wrtunnel: " + fmt.Sprintf(msg, args...))
}

func (s *Server) logError(msg string, args ...any) {
	slog.Error("wrtunnel: " + fmt.Sprintf(msg, args...))
}

func (s *Server) heartbeat() time.Duration {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if s.cfg.Heartbeat > 0 {
		return time.Duration(s.cfg.Heartbeat)
	}
	return 10 * time.Second
}

func (s *Server) relayTimeout() time.Duration {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if s.cfg.RelayTimeout > 0 {
		return time.Duration(s.cfg.RelayTimeout)
	}
	return 30 * time.Second
}

func (s *Server) iceServers() []webrtc.ICEServer {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	var out []webrtc.ICEServer
	for _, ice := range s.cfg.ICEServers {
		if strings.HasPrefix(ice, "stun:") {
			out = append(out, webrtc.ICEServer{URLs: []string{ice}})
			continue
		}
		if i := strings.Index(ice, "@"); i > 0 {
			auth := ice[:i]
			rest := ice[i+1:]
			parts := strings.SplitN(auth, ":", 2)
			if len(parts) == 2 && strings.HasPrefix(rest, "turn:") {
				out = append(out, webrtc.ICEServer{
					URLs:           []string{rest},
					Username:       parts[0],
					Credential:     parts[1],
					CredentialType: webrtc.ICECredentialTypePassword,
				})
			}
		}
	}
	return out
}

// ---- management API ----

func (s *Server) handleManagement(w http.ResponseWriter, r *http.Request) {
	if !s.checkAPIAuth(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodGet:
		communities := s.listCommunities()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(communities)
	case http.MethodPost:
		community := r.URL.Query().Get("community")
		password := r.URL.Query().Get("password")
		if community == "" || password == "" {
			http.Error(w, "community and password are required", http.StatusBadRequest)
			return
		}
		c := &Community{ID: community, Password: password, Persistent: true, Key: wire.RandomID(24)}
		s.upsertCommunity(c)
		s.cfgMu.Lock()
		// replace instead of append: repeated creates of the same id
		// must not pile up duplicate rows in the persisted config
		replaced := false
		for i := range s.cfg.Communities {
			if s.cfg.Communities[i].ID == community {
				s.cfg.Communities[i] = *c
				replaced = true
				break
			}
		}
		if !replaced {
			s.cfg.Communities = append(s.cfg.Communities, *c)
		}
		s.cfgMu.Unlock()
		_ = s.SaveConfig(s.cfgPath)
		s.logEvent("community-created", community, "")
		s.publish(console.Event{Time: time.Now(), Kind: "community-created", Community: community})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(c)
	case http.MethodDelete:
		community := r.URL.Query().Get("community")
		if err := s.deleteCommunity(community); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		s.cfgMu.Lock()
		communities := make([]Community, 0, len(s.cfg.Communities))
		for _, c := range s.cfg.Communities {
			if c.ID != community {
				communities = append(communities, c)
			}
		}
		s.cfg.Communities = communities
		s.cfgMu.Unlock()
		_ = s.SaveConfig(s.cfgPath)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) checkAPIAuth(r *http.Request) bool {
	s.cfgMu.RLock()
	pass := s.cfg.APIPassword
	s.cfgMu.RUnlock()
	if pass == "" {
		return true
	}
	u, p, ok := r.BasicAuth()
	return ok && u == "admin" && p == pass
}

// UpdateConfig merges a partial JSON config body.
func (s *Server) UpdateConfig(body []byte) error {
	var partial Config
	if err := json.Unmarshal(body, &partial); err != nil {
		return err
	}
	s.cfgMu.Lock()
	if partial.Listen != "" {
		s.cfg.Listen = partial.Listen
	}
	if partial.ConsoleListen != "" {
		s.cfg.ConsoleListen = partial.ConsoleListen
	}
	if partial.APIPassword != "" {
		s.cfg.APIPassword = partial.APIPassword
	}
	if partial.Token != "" {
		s.cfg.Token = partial.Token
	}
	if partial.Heartbeat != 0 {
		s.cfg.Heartbeat = partial.Heartbeat
	}
	if partial.P2PTimeout != 0 {
		s.cfg.P2PTimeout = partial.P2PTimeout
	}
	if partial.RelayTimeout != 0 {
		s.cfg.RelayTimeout = partial.RelayTimeout
	}
	if partial.ICEServers != nil {
		s.cfg.ICEServers = partial.ICEServers
	}
	s.cfgMu.Unlock()
	return s.SaveConfig(s.cfgPath)
}

// ConfigSnapshot returns the current configuration.
func (s *Server) ConfigSnapshot() Config {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}
