// Package tunnel implements the wrtunnel client: it connects to the
// signaling server, establishes WebRTC peer connections toward every
// other community member (P2P direct via ICE/STUN), and falls back to
// a relayed connection through the server when direct connectivity
// cannot be established.
//
// Each peer connection carries a single multiplexed data channel on
// which many TCP streams are tunneled: clients behind NAT expose local
// TCP services to the community, and visitors dial those services
// through a local listener.
package tunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v3"
	"wrtunnel/internal/mux"
	"wrtunnel/internal/wire"
)

const (
	defaultP2PTimeout   = 15 * time.Second
	defaultRelayTimeout = 30 * time.Second
	reconnectDelay      = 3 * time.Second
	p2pRetryInterval    = 30 * time.Second
	retryAfterFailure   = 5 * time.Second
)

// Config configures a client tunnel.
type Config struct {
	Server     string               // signaling server URL, e.g. ws://host:1337/ws
	Community  string               // community id
	Password   string               // community password
	Key        string               // end-to-end key; if empty, Password is used
	Exposes    []string             // local TCP addresses to expose, e.g. 127.0.0.1:8080
	ExposesUDP []string             // local UDP addresses to expose, e.g. 127.0.0.1:53
	ICE        []string             // STUN/TURN servers
	ForceRelay bool                 // skip P2P and always relay through the server
	P2PTimeout time.Duration        // wait for direct connectivity before relaying
	RelayWait  time.Duration        // overall wait for a working link
	Logf       func(string, ...any) // informational events (default output)
	Debugf     func(string, ...any) // verbose diagnostics (--verbose)
	AutoCreate bool                 // create the community via the management API if it is missing
}

func (c *Config) logf(format string, args ...any) {
	if c.Logf != nil {
		c.Logf(format, args...)
	}
}

func (c *Config) dbgf(format string, args ...any) {
	if c.Debugf != nil {
		c.Debugf(format, args...)
	}
}

// ForwardSpec describes a local visitor listener.
type ForwardSpec struct {
	Listen  string // local listener address, e.g. 127.0.0.1:9000
	Peer    string // remote peer id to forward to
	Service uint16 // service port exposed by the remote peer
}

// A Tunnel is a client connection to a signaling server.
type Tunnel struct {
	cfg         *Config
	me          string
	key         []byte
	api         *webrtc.API
	services    map[uint16]string // service port -> local address (TCP)
	servicesUDP map[uint16]string // service port -> local address (UDP)

	wsMu  sync.Mutex
	ws    *websocket.Conn
	wsOut chan []byte

	mu              sync.Mutex
	links           map[string]*link
	peerServices    map[string][]string
	peerServicesUDP map[string][]string
	relayReqAt      map[string]time.Time
}

// link is one peer connection (direct or relayed).
type link struct {
	peer string
	log  func(string, ...any)

	mu         sync.Mutex
	mode       string // "p2p" | "relay" | "down"
	dc         io.ReadWriteCloser
	mux        *mux.Mux
	udp        *udpLayer
	pc         *webrtc.PeerConnection
	pcKind     string                 // "p2p" | "relay": which attempt owns pc ("" when none)
	udpPC      *webrtc.PeerConnection // connection the udp layer belongs to
	haveRemote bool
	candidates []webrtc.ICECandidateInit
	openCh     chan struct{}
	lastP2P    time.Time
	once       sync.Once
	onFailure  func()

	activatedAt time.Time // when the current data channel came up
	bytesUp     int64     // atomic: data sent toward the peer
	bytesDown   int64     // atomic: data received from the peer
}

// udpLayer returns the link's UDP session layer (nil until the
// unreliable data channel is up).
func (l *link) udpLayer() *udpLayer {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.udp
}

// attachUDP hands the link its unreliable data channel and starts the
// session dispatcher on it. The UDP channel's open event may fire
// before the mux channel's (order is not guaranteed), so this must not
// depend on the link being active. The channel must belong to the
// link's current peer connection: a layer from an abandoned connection
// (relay took over a still-negotiating P2P attempt) is replaced so the
// live connection's UDP channel is not dropped as a duplicate.
func (l *link) attachUDP(pc *webrtc.PeerConnection, dc io.ReadWriteCloser, services func() map[uint16]string) {
	l.mu.Lock()
	if l.udp != nil {
		if l.udpPC == pc {
			l.mu.Unlock()
			_ = dc.Close()
			return
		}
		// stale layer owned by the abandoned connection
		l.udp.closeAll()
	}
	layer := newUDPLayer(l, dc, services)
	l.udp = layer
	l.udpPC = pc
	l.mu.Unlock()
	go layer.readLoop()
	go layer.reaper()
}

func newLink(peer string, log func(string, ...any)) *link {
	return &link{
		peer:   peer,
		log:    log,
		mode:   "down",
		openCh: make(chan struct{}),
	}
}

// scheduleRetry re-establishes a link after a failure: it retries P2P
// at most once per p2pRetryInterval, then keeps relaying.
func (t *Tunnel) scheduleRetry(peer string) {
	go func() {
		time.Sleep(retryAfterFailure)
		l := t.linkFor(peer)
		if l == nil {
			return
		}
		// l.mode/l.lastP2P are guarded by l.mu everywhere else; the
		// unlocked reads here raced with noteFailure/startP2P
		l.mu.Lock()
		down := l.mode == "down"
		sinceP2P := time.Since(l.lastP2P)
		l.mu.Unlock()
		if !down {
			return
		}
		if !t.cfg.ForceRelay && sinceP2P > p2pRetryInterval {
			t.startP2P(peer)
			return
		}
		t.requestRelay(peer)
	}()
}

// New creates a client tunnel.
func New(cfg *Config) (*Tunnel, error) {
	if cfg.Server == "" || cfg.Community == "" || cfg.Password == "" {
		return nil, errors.New("server, community and password are required")
	}
	if cfg.P2PTimeout == 0 {
		cfg.P2PTimeout = defaultP2PTimeout
	}
	if cfg.RelayWait == 0 {
		cfg.RelayWait = defaultRelayTimeout
	}
	key := cfg.Key
	if key == "" {
		key = cfg.Password // convenience default; use --key for separation
	}
	se := webrtc.SettingEngine{}
	se.DetachDataChannels()
	t := &Tunnel{
		cfg:             cfg,
		me:              wire.RandomID(16),
		key:             []byte(key),
		api:             webrtc.NewAPI(webrtc.WithSettingEngine(se)),
		services:        make(map[uint16]string),
		servicesUDP:     make(map[uint16]string),
		links:           make(map[string]*link),
		peerServices:    make(map[string][]string),
		peerServicesUDP: make(map[string][]string),
		relayReqAt:      make(map[string]time.Time),
	}
	for _, addr := range cfg.Exposes {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid expose address %q: %w", addr, err)
		}
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return nil, fmt.Errorf("invalid expose port in %q", addr)
		}
		if _, dup := t.services[uint16(p)]; dup {
			return nil, fmt.Errorf("service port %d exposed twice", p)
		}
		t.services[uint16(p)] = addr
	}
	for _, addr := range cfg.ExposesUDP {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid udp expose address %q: %w", addr, err)
		}
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return nil, fmt.Errorf("invalid udp expose port in %q", addr)
		}
		if _, dup := t.servicesUDP[uint16(p)]; dup {
			return nil, fmt.Errorf("udp service port %d exposed twice", p)
		}
		if _, dup := t.services[uint16(p)]; dup {
			return nil, fmt.Errorf("service port %d cannot be exposed as both TCP and UDP", p)
		}
		t.servicesUDP[uint16(p)] = addr
	}
	return t, nil
}

// PeerServices returns the services advertised by a peer.
func (t *Tunnel) PeerServices(peer string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.peerServices[peer]
}

// UDPPeerServices returns the UDP services advertised by a peer.
func (t *Tunnel) UDPPeerServices(peer string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.peerServicesUDP[peer]
}

// Me returns the client id assigned by this process.
func (t *Tunnel) Me() string { return t.me }

// Services returns the advertised service ports and their local addresses.
func (t *Tunnel) Services() map[uint16]string {
	out := make(map[uint16]string, len(t.services))
	for k, v := range t.services {
		out[k] = v
	}
	return out
}

// LinkInfo is a snapshot of one peer link for the local web panel.
type LinkInfo struct {
	Peer      string    `json:"peer"`
	Mode      string    `json:"mode"`
	Since     time.Time `json:"since"`
	BytesUp   int64     `json:"bytesUp"`
	BytesDown int64     `json:"bytesDown"`
}

// Snapshot is a read-only view of the tunnel state.
type Snapshot struct {
	ID           string              `json:"id"`
	Server       string              `json:"server"`
	Community    string              `json:"community"`
	Connected    bool                `json:"connected"`
	ForceRelay   bool                `json:"forceRelay"`
	Services     map[uint16]string   `json:"services"`
	PeerServices map[string][]string `json:"peerServices"`
	Links        []LinkInfo          `json:"links"`
}

// Snapshot returns the current client state for the local web panel.
func (t *Tunnel) Snapshot() Snapshot {
	s := Snapshot{
		ID:         t.me,
		Server:     t.cfg.Server,
		Community:  t.cfg.Community,
		ForceRelay: t.cfg.ForceRelay,
		Services:   t.Services(),
	}

	t.wsMu.Lock()
	s.Connected = t.ws != nil
	t.wsMu.Unlock()

	t.mu.Lock()
	for peer, svcs := range t.peerServices {
		if s.PeerServices == nil {
			s.PeerServices = make(map[string][]string, len(t.peerServices))
		}
		s.PeerServices[peer] = append([]string(nil), svcs...)
	}
	for _, l := range t.links {
		l.mu.Lock()
		mode, since := l.mode, l.activatedAt
		l.mu.Unlock()
		s.Links = append(s.Links, LinkInfo{
			Peer:      l.peer,
			Mode:      mode,
			Since:     since,
			BytesUp:   atomic.LoadInt64(&l.bytesUp),
			BytesDown: atomic.LoadInt64(&l.bytesDown),
		})
	}
	t.mu.Unlock()
	sort.Slice(s.Links, func(i, j int) bool { return s.Links[i].Peer < s.Links[j].Peer })
	return s
}

// Open connects to the signaling server and runs until ctx is canceled.
func (t *Tunnel) Open(ctx context.Context) error {
	services := make([]string, 0, len(t.services))
	for _, addr := range t.services {
		services = append(services, addr)
	}
	servicesUDP := make([]string, 0, len(t.servicesUDP))
	for _, addr := range t.servicesUDP {
		servicesUDP = append(servicesUDP, addr)
	}

	delay := reconnectDelay
	for {
		started := time.Now()
		if err := t.runSession(ctx, services, servicesUDP); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if time.Since(started) > 30*time.Second {
				delay = reconnectDelay // a long-lived session: start over
			}
			if t.cfg.AutoCreate && errors.Is(err, errCommunityNotFound) {
				if cerr := t.createCommunity(); cerr != nil {
					t.cfg.logf("auto-create failed (is --api-password set on the server?): %v", cerr)
				} else {
					t.cfg.logf("auto-create: community %q created on the server; retrying immediately", t.cfg.Community)
					delay = 0
				}
			}
			if delay > 0 {
				t.cfg.logf("disconnected from server: %v; reconnecting in %s", err, delay)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			if delay < 30*time.Second {
				delay *= 2
				if delay > 30*time.Second {
					delay = 30 * time.Second
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (t *Tunnel) runSession(ctx context.Context, services, servicesUDP []string) error {
	u, err := url.Parse(t.cfg.Server)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("community", t.cfg.Community)
	q.Set("password", t.cfg.Password)
	u.RawQuery = q.Encode()

	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, resp, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		return explainDialError(u, resp, err)
	}
	defer conn.Close()

	t.wsMu.Lock()
	t.ws = conn
	t.wsOut = make(chan []byte, 128)
	t.wsMu.Unlock()

	// writer goroutine; it must exit when the session ends, not only
	// when the whole tunnel shuts down — otherwise every reconnect leaks
	// one goroutine blocked on the old channel forever.
	writerErr := make(chan error, 1)
	writerDone := make(chan struct{})
	go func() {
		out := t.wsOut
		for {
			select {
			case msg := <-out:
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					writerErr <- err
					return
				}
			case <-writerDone:
				return
			}
		}
	}()
	defer close(writerDone)

	// introduce ourselves
	hello, _ := json.Marshal(wire.Control{Type: wire.CtrlHello, ID: t.me, Services: services, ServicesUDP: servicesUDP})
	t.sendRaw(hello)

	heartbeat := 10 * time.Second
	_ = conn.SetReadDeadline(time.Now().Add(heartbeat))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(heartbeat))
		return nil
	})
	pings := time.NewTicker(heartbeat / 2)
	defer pings.Stop()

	errs := make(chan error, 1)
	go func() {
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				errs <- err
				return
			}
			if len(data) > 2<<20 {
				continue
			}
			t.handleMessage(data)
		}
	}()

	t.cfg.logf("connected to signaling server %s (community %s, id %s)", u.Host, t.cfg.Community, t.me)

	for {
		select {
		case <-ctx.Done():
			t.sendRaw([]byte(`{"t":"bye"}`))
			// t.wsOut is intentionally NOT closed: late callbacks (ICE
			// candidates from links that are still tearing down) may
			// still call sendRaw, and a send to a closed channel would
			// panic the process. The writer goroutine exits via
			// writerDone (deferred below); the channel itself is simply
			// abandoned and garbage-collected.
			return ctx.Err()
		case err := <-writerErr:
			return err
		case err := <-errs:
			return err
		case <-pings.C:
			_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(heartbeat))
		}
	}
}

// sendRaw queues an unencrypted message (control frames and relay
// signaling are plaintext by design).
func (t *Tunnel) sendRaw(msg []byte) {
	t.wsMu.Lock()
	defer t.wsMu.Unlock()
	if t.wsOut != nil {
		select {
		case t.wsOut <- msg:
		default:
		}
	}
}

// sendControl queues a control frame.
func (t *Tunnel) sendControl(c wire.Control) {
	b, err := json.Marshal(c)
	if err != nil {
		return
	}
	t.sendRaw(b)
}

// sendEnvelope encrypts and queues an E2E envelope toward a peer.
func (t *Tunnel) sendEnvelope(env wire.Envelope) {
	env.From = t.me
	payload, err := wire.Encrypt(env.Payload, t.key)
	if err != nil {
		t.cfg.logf("encrypting message for %s: %v", env.To, err)
		return
	}
	env.Payload = payload
	b, err := json.Marshal(env)
	if err != nil {
		return
	}
	t.sendRaw(b)
}

// sendRelaySignal queues plaintext relay signaling toward the server.
func (t *Tunnel) sendRelaySignal(sig relaySignal) {
	sig.From = t.me
	sig.To = "server"
	b, err := json.Marshal(sig)
	if err != nil {
		return
	}
	t.sendRaw(b)
}

// relaySignal mirrors signal.RelaySignal without an import cycle.
type relaySignal struct {
	Type    string `json:"t"`
	From    string `json:"from"`
	To      string `json:"to"`
	Peer    string `json:"peer,omitempty"`
	Payload []byte `json:"payload,omitempty"`
}

// handleMessage dispatches one incoming server message.
func (t *Tunnel) handleMessage(data []byte) {
	if wire.IsControl(data) {
		ctrl, err := wire.UnmarshalControl(data)
		if err != nil {
			return
		}
		switch ctrl.Type {
		case wire.CtrlHello:
			if ctrl.ID == "" || ctrl.ID == t.me {
				return
			}
			t.helloPeer(ctrl.ID, ctrl.Services, ctrl.ServicesUDP)
		case wire.CtrlRelayReq:
			// auto-accept bridge requests from other community members
			t.sendControl(wire.Control{Type: wire.CtrlRelayOk, From: t.me, To: ctrl.From})
		case wire.CtrlRelayOk:
			t.startRelay(ctrl.From)
		case wire.CtrlRelayFail:
			if l := t.linkFor(ctrl.From); l != nil {
				l.noteFailure()
			}
		case wire.CtrlBye:
			t.cfg.logf("peer %s left", ctrl.ID)
			t.removeLink(ctrl.ID)
		}
		return
	}

	// relay signaling from the server itself (plaintext, sent "from"
	// the server) must not be treated as an encrypted peer envelope
	var probe wire.Envelope
	if err := json.Unmarshal(data, &probe); err == nil && probe.From == "server" {
		var sig relaySignal
		if err := json.Unmarshal(data, &sig); err != nil {
			return
		}
		switch sig.Type {
		case wire.TypeAnswer:
			t.onRelayAnswer(sig)
		case wire.TypeCandidate:
			t.onRelayCandidate(sig)
		}
		return
	}

	var env wire.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return
	}
	if env.To != t.me {
		return
	}
	payload, err := wire.Decrypt(env.Payload, t.key)
	if err != nil {
		t.cfg.logf("ignoring undecryptable message from %s", env.From)
		return
	}
	switch env.Type {
	case wire.TypeOffer:
		t.onOffer(env.From, payload)
	case wire.TypeAnswer:
		t.onAnswer(env.From, payload)
	case wire.TypeCandidate:
		t.onCandidate(env.From, payload)
	}
}

// helloPeer is notified that a peer joined (or is already present).
func (t *Tunnel) helloPeer(peer string, services, servicesUDP []string) {
	t.mu.Lock()
	_, known := t.peerServices[peer]
	t.peerServices[peer] = services
	t.peerServicesUDP[peer] = servicesUDP
	_, exists := t.links[peer]
	t.mu.Unlock()
	if !known {
		t.cfg.logf("peer %s joined community (services: %s, udp: %s)", peer, strings.Join(services, ", "), strings.Join(servicesUDP, ", "))
	} else {
		t.cfg.dbgf("peer %s re-announced (services: %s, udp: %s)", peer, strings.Join(services, ", "), strings.Join(servicesUDP, ", "))
	}

	if exists {
		return
	}
	if t.cfg.ForceRelay {
		// ask the server to bridge us with the peer; its relay-ok
		// will trigger the actual data channel setup
		t.requestRelay(peer)
		return
	}
	// deterministic initiation: the peer with the smaller id offers,
	// the other side answers, so we never glare
	if t.me < peer {
		t.startP2P(peer)
	}
}

// ---- peer connection lifecycle ----

// onRelayAnswer applies the server's answer to our relay peer connection.
func (t *Tunnel) onRelayAnswer(sig relaySignal) {
	l := t.relayLinkFor(sig.Peer)
	if l == nil {
		return
	}
	var answer webrtc.SessionDescription
	if err := json.Unmarshal(sig.Payload, &answer); err != nil {
		return
	}
	// l.pc is mutated under l.mu (noteFailure, claimRelay); reading it
	// unlocked raced with shutdown and could dereference nil
	l.mu.Lock()
	pc := l.pc
	l.mu.Unlock()
	if pc == nil {
		return
	}
	if err := pc.SetRemoteDescription(answer); err != nil {
		t.cfg.logf("relay: remote answer: %v", err)
		return
	}
}

// onRelayCandidate applies a server ICE candidate to our relay connection.
func (t *Tunnel) onRelayCandidate(sig relaySignal) {
	l := t.relayLinkFor(sig.Peer)
	if l == nil {
		return
	}
	var init webrtc.ICECandidateInit
	if err := json.Unmarshal(sig.Payload, &init); err != nil {
		return
	}
	// see onRelayAnswer: read l.pc under l.mu
	l.mu.Lock()
	pc := l.pc
	l.mu.Unlock()
	if pc == nil {
		return
	}
	if err := pc.AddICECandidate(init); err != nil {
		t.cfg.logf("relay: adding candidate: %v", err)
	}
}

func (t *Tunnel) relayLinkFor(peer string) *link {
	l := t.linkFor(peer)
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pc == nil {
		return nil
	}
	return l
}

// defaultSTUNServers is the built-in STUN list, modeled after
// RustDesk's defaults: Cloudflare and Google for general use, plus two
// resolvers reachable on 443/UDP for networks that only allow port 443.
// Without any STUN server there are no server-reflexive candidates, so
// P2P cannot be established and every link degrades to relay; that is
// why the client injects these when no --ice server is configured.
var defaultSTUNServers = []string{
	"stun:stun.cloudflare.com:3478",
	"stun:stun.l.google.com:19302",
	"stun:stun.antisip.com:3478",
	"stun:stun.nextcloud.com:443",
}

func (t *Tunnel) iceServers() []webrtc.ICEServer {
	list := t.cfg.ICE
	switch {
	case len(list) == 0:
		list = defaultSTUNServers // P2P needs at least one STUN server
	case len(list) == 1 && strings.EqualFold(strings.TrimSpace(list[0]), "none"):
		return nil // explicit opt-out (e.g. loopback-only setups)
	}
	var out []webrtc.ICEServer
	for _, ice := range list {
		switch {
		case strings.HasPrefix(ice, "stun:"):
			out = append(out, webrtc.ICEServer{URLs: []string{ice}})
		case strings.HasPrefix(ice, "turns:"):
			t.cfg.logf("warning: ICE server %q uses the unsupported turns: scheme (want stun:host:port or user:pass@turn:host:port); ignoring", ice)
		default:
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
					continue
				}
			}
			// silently ignoring a malformed entry is painful to debug:
			// P2P mysteriously degrades to relay
			t.cfg.logf("warning: unrecognized ICE server %q (want stun:host:port or user:pass@turn:host:port); ignoring", ice)
		}
	}
	return out
}

// startP2P initiates a direct peer connection toward peer.
func (t *Tunnel) startP2P(peer string) {
	pc, err := t.api.NewPeerConnection(webrtc.Configuration{ICEServers: t.iceServers()})
	if err != nil {
		return
	}

	// claim the link under the tunnel lock, but check and set l.pc
	// under the link lock: noteFailure/shutdownLocked mutate l.pc under
	// l.mu, so touching it under t.mu alone is a data race
	t.mu.Lock()
	l, ok := t.links[peer]
	if !ok {
		l = t.newLink(peer)
		l.onFailure = func() { t.scheduleRetry(peer) }
		t.links[peer] = l
	}
	l.mu.Lock()
	busy := l.pc != nil
	if !busy {
		l.lastP2P = time.Now()
		l.pc = pc
		l.pcKind = "p2p"
	}
	l.mu.Unlock()
	t.mu.Unlock()
	if busy {
		_ = pc.Close()
		return
	}

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			t.cfg.dbgf("p2p %s: candidate gathering complete", peer)
			return
		}
		t.cfg.dbgf("p2p %s: local candidate %s %s:%d (%s)", peer, c.Protocol, c.Address, c.Port, c.Typ)
		payload, _ := json.Marshal(c.ToJSON())
		t.sendEnvelope(wire.Envelope{Type: wire.TypeCandidate, To: peer, Payload: payload})
	})
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		t.cfg.dbgf("p2p %s: connection state: %s", peer, s)
		switch s {
		case webrtc.PeerConnectionStateConnected:
		case webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed:
			// only a failure of the link's CURRENT connection may tear
			// the link down: after a relay takeover the abandoned P2P
			// attempt keeps ICE running until its own ~30s timeout and
			// treating that stale failure as a link failure killed the
			// working relay (see noteFailureIfCurrent)
			l.noteFailureIfCurrent(pc)
		case webrtc.PeerConnectionStateDisconnected:
			// Disconnected is transient (ICE consent lapses for a few
			// seconds on Wi-Fi roaming, network blips); tearing the link
			// down here would churn healthy connections. RustDesk treats
			// it the same way: only Failed/Closed are terminal.
			t.cfg.dbgf("p2p %s: connection disconnected (transient); keeping link", peer)
		}
	})

	dc, err := pc.CreateDataChannel("mux", nil)
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	dc.OnOpen(func() {
		detached, err := dc.Detach()
		if err != nil {
			t.cfg.logf("detaching data channel: %v", err)
			return
		}
		l.activate(pc, "p2p", detached, t.openerFor())
	})
	dc.OnClose(func() { l.noteFailureIfCurrent(pc) })

	// second, unordered+unreliable channel for UDP datagrams
	unreliable := false
	noRetransmit := uint16(0)
	udc, err := pc.CreateDataChannel(udpLabel, &webrtc.DataChannelInit{
		Ordered:        &unreliable,
		MaxRetransmits: &noRetransmit,
	})
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	udc.OnOpen(func() {
		detached, err := udc.Detach()
		if err != nil {
			t.cfg.logf("detaching udp channel: %v", err)
			return
		}
		l.attachUDP(pc, detached, t.udpOpenerFor())
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.dropLink(peer, err)
		return
	}
	payload, _ := json.Marshal(offer)
	t.sendEnvelope(wire.Envelope{Type: wire.TypeOffer, To: peer, Payload: payload})

	t.cfg.logf("p2p offer sent to %s", peer)

	relay := len(t.iceServers())
	t.cfg.dbgf("starting P2P offer to %s (ICE servers: %d)", peer, relay)

	// escalate to relay if direct connectivity does not establish
	time.AfterFunc(t.cfg.P2PTimeout, func() {
		l := t.linkFor(peer)
		if l == nil {
			return
		}
		l.mu.Lock()
		down := l.mode == "down"
		l.mu.Unlock()
		if down {
			t.cfg.logf("no P2P with %s after %s; requesting relay", peer, t.cfg.P2PTimeout)
			t.requestRelay(peer)
		}
	})
}

// onOffer handles an incoming offer (we are the answerer).
func (t *Tunnel) onOffer(peer string, payload []byte) {
	t.mu.Lock()
	l, ok := t.links[peer]
	if !ok {
		l = t.newLink(peer)
		t.links[peer] = l
	}
	t.mu.Unlock()

	// claim the answerer slot under l.mu: l.pc is mutated under l.mu
	// everywhere (noteFailure, startP2P), so reading it here without
	// the lock raced with them; the double check also keeps two
	// concurrent duplicate offers from leaking a peer connection
	l.mu.Lock()
	if l.pc != nil {
		l.mu.Unlock()
		// already have a connection; ignore a duplicate offer
		return
	}
	l.mu.Unlock()
	pc, err := t.api.NewPeerConnection(webrtc.Configuration{ICEServers: t.iceServers()})
	if err != nil {
		return
	}
	l.mu.Lock()
	if l.pc != nil {
		l.mu.Unlock()
		_ = pc.Close()
		return
	}
	l.pc = pc
	l.pcKind = "p2p"
	l.mu.Unlock()
	// a failed answer attempt must not leave a half-initialized pc
	// behind: it would block every future offer for this peer and the
	// link would sit "down" forever (no ICE runs, so no failure
	// callback ever fires)
	failAnswer := func() {
		l.mu.Lock()
		if l.pc == pc {
			_ = pc.Close()
			l.pc = nil
			l.pcKind = ""
		}
		l.mu.Unlock()
	}

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			t.cfg.dbgf("p2p %s: candidate gathering complete", peer)
			return
		}
		t.cfg.dbgf("p2p %s: local candidate %s %s:%d (%s)", peer, c.Protocol, c.Address, c.Port, c.Typ)
		payload, _ := json.Marshal(c.ToJSON())
		t.sendEnvelope(wire.Envelope{Type: wire.TypeCandidate, To: peer, Payload: payload})
	})
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		t.cfg.dbgf("p2p %s: connection state: %s", peer, s)
		switch s {
		case webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed:
			l.noteFailure()
		case webrtc.PeerConnectionStateDisconnected:
			// transient; see the note in startP2P
			t.cfg.dbgf("p2p %s: connection disconnected (transient); keeping link", peer)
		}
	})
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		if strings.HasPrefix(dc.Label(), udpLabel) {
			// the UDP channel must be unordered and unreliable (the peer
			// sets MaxRetransmits to 0); anything else would silently
			// queue datagrams behind retransmissions
			if dc.Ordered() || dc.MaxRetransmits() == nil {
				t.cfg.logf("rejecting data channel %q from %s: udp channel must be unordered+unreliable", dc.Label(), peer)
				_ = dc.Close()
				return
			}
			dc.OnOpen(func() {
				detached, err := dc.Detach()
				if err != nil {
					t.cfg.logf("detaching udp channel: %v", err)
					return
				}
				l.attachUDP(pc, detached, t.udpOpenerFor())
			})
			return
		}
		// The mux assumes ordered, reliable delivery; a channel
		// negotiated with maxRetransmits/maxPacketLifetime would silently
		// corrupt tunneled TCP streams (same validation RustDesk applies
		// to its port-forward channel).
		if !dc.Ordered() || dc.MaxPacketLifeTime() != nil || dc.MaxRetransmits() != nil {
			t.cfg.logf("rejecting data channel %q from %s: mux requires ordered+reliable delivery", dc.Label(), peer)
			_ = dc.Close()
			return
		}
		dc.OnOpen(func() {
			detached, err := dc.Detach()
			if err != nil {
				t.cfg.logf("detaching data channel: %v", err)
				return
			}
			l.activate(pc, "p2p", detached, t.openerFor())
		})
		dc.OnClose(func() { l.noteFailureIfCurrent(pc) })
	})

	var offer webrtc.SessionDescription
	if err := json.Unmarshal(payload, &offer); err != nil {
		failAnswer()
		return
	}
	if err := pc.SetRemoteDescription(offer); err != nil {
		t.cfg.dbgf("p2p %s: remote offer: %v", peer, err)
		failAnswer()
		return
	}
	t.cfg.dbgf("p2p %s: answering offer", peer)
	l.setHaveRemote()

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		failAnswer()
		return
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		failAnswer()
		return
	}
	apayload, _ := json.Marshal(answer)
	t.sendEnvelope(wire.Envelope{Type: wire.TypeAnswer, To: peer, Payload: apayload})
}

// onAnswer handles an incoming answer.
func (t *Tunnel) onAnswer(peer string, payload []byte) {
	l := t.linkFor(peer)
	if l == nil || l.pc == nil {
		return
	}
	var answer webrtc.SessionDescription
	if err := json.Unmarshal(payload, &answer); err != nil {
		return
	}
	if err := l.pc.SetRemoteDescription(answer); err != nil {
		t.cfg.logf("setting remote answer from %s: %v", peer, err)
		return
	}
	l.setHaveRemote()
}

// onCandidate handles an incoming ICE candidate.
func (t *Tunnel) onCandidate(peer string, payload []byte) {
	l := t.linkFor(peer)
	if l == nil {
		return
	}
	var init webrtc.ICECandidateInit
	if err := json.Unmarshal(payload, &init); err != nil {
		return
	}
	if err := l.addCandidate(init); err != nil {
		t.cfg.logf("adding candidate from %s: %v", peer, err)
	}
}

// requestRelay asks the server to bridge us with peer. A link may not
// exist yet — the relay-ok reply creates it. Re-requests are suppressed
// for a short while to avoid hello storms.
func (t *Tunnel) requestRelay(peer string) {
	t.mu.Lock()
	if last, ok := t.relayReqAt[peer]; ok && time.Since(last) < 5*time.Second {
		t.mu.Unlock()
		return
	}
	t.relayReqAt[peer] = time.Now()
	t.mu.Unlock()
	t.cfg.logf("requesting relay bridge to %s via server", peer)
	t.sendControl(wire.Control{Type: wire.CtrlRelayReq, To: peer})
}

// claimRelay records pc as the link's relay peer connection. While a
// P2P attempt is still negotiating (mode "down") the relay takes over
// and the abandoned connection is returned for the caller to close:
// discarding the relay instead (the pre-v2.2.5 behavior) killed the
// automatic fallback — the pending P2P only failed ~15s later, its
// retry went straight back to P2P, and no attempt ever reached the
// working relay. An active P2P link (mode "p2p") is kept: a working
// direct connection beats a relay. A pending relay is kept too (one
// relay attempt is never preempted by another).
func (l *link) claimRelay(pc *webrtc.PeerConnection) (busy bool, abandoned *webrtc.PeerConnection) {
	l.mu.Lock()
	defer l.mu.Unlock()
	busy = l.pc != nil
	if busy && l.mode == "down" && l.pcKind == "p2p" {
		abandoned = l.pc
		busy = false
		if l.udp != nil && l.udpPC == abandoned {
			// a UDP layer from the abandoned attempt is dead weight
			l.udp.closeAll()
			l.udp = nil
			l.udpPC = nil
		}
	}
	if !busy {
		l.pc = pc
		l.pcKind = "relay"
	}
	return busy, abandoned
}

// startRelay opens a data channel toward the server for peer.
func (t *Tunnel) startRelay(peer string) {
	pc, err := t.api.NewPeerConnection(webrtc.Configuration{ICEServers: t.iceServers()})
	if err != nil {
		return
	}

	// claim the link under the tunnel lock; l.pc itself is checked and
	// set under the link lock (see startP2P)
	t.mu.Lock()
	l, ok := t.links[peer]
	if !ok {
		l = t.newLink(peer)
		l.onFailure = func() { t.scheduleRetry(peer) }
		t.links[peer] = l
	}
	busy, abandoned := l.claimRelay(pc)
	t.mu.Unlock()
	if abandoned != nil {
		// close the abandoned P2P attempt outside the link lock; its
		// stale failure callback only closes it again (see
		// noteFailureIfCurrent) and must not tear down this relay
		_ = abandoned.Close()
	}
	if busy {
		_ = pc.Close()
		return
	}

	t.cfg.logf("opening relay channel to server for %s", peer)
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			t.cfg.dbgf("relay %s: candidate gathering complete", peer)
			return
		}
		t.cfg.dbgf("relay %s: local candidate %s %s:%d (%s)", peer, c.Protocol, c.Address, c.Port, c.Typ)
		payload, _ := json.Marshal(c.ToJSON())
		t.sendRelaySignal(relaySignal{Type: wire.TypeCandidate, Peer: peer, Payload: payload})
	})
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		t.cfg.dbgf("relay %s: connection state: %s", peer, s)
		switch s {
		case webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed:
			// stale-pc guard; see the note in startP2P
			l.noteFailureIfCurrent(pc)
		case webrtc.PeerConnectionStateDisconnected:
			// transient; see the note in startP2P
			t.cfg.dbgf("relay %s: connection disconnected (transient); keeping link", peer)
		}
	})

	dc, err := pc.CreateDataChannel("relay:"+peer, nil)
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	dc.OnOpen(func() {
		detached, err := dc.Detach()
		if err != nil {
			t.cfg.logf("detaching relay channel: %v", err)
			return
		}
		l.activate(pc, "relay", detached, t.openerFor())
	})
	dc.OnClose(func() { l.noteFailureIfCurrent(pc) })

	// second, unordered+unreliable channel for UDP datagrams
	unreliable := false
	noRetransmit := uint16(0)
	udc, err := pc.CreateDataChannel(udpLabel+":"+peer, &webrtc.DataChannelInit{
		Ordered:        &unreliable,
		MaxRetransmits: &noRetransmit,
	})
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	udc.OnOpen(func() {
		detached, err := udc.Detach()
		if err != nil {
			t.cfg.logf("detaching udp relay channel: %v", err)
			return
		}
		l.attachUDP(pc, detached, t.udpOpenerFor())
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.dropLink(peer, err)
		return
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.dropLink(peer, err)
		return
	}
	payload, _ := json.Marshal(offer)
	t.sendRelaySignal(relaySignal{Type: wire.TypeOffer, Peer: peer, Payload: payload})
	t.cfg.dbgf("relay %s: offer sent to server", peer)
}

// activate switches a link to an active data channel. The channel
// must belong to the link's current peer connection: after a relay
// takeover the abandoned P2P attempt's channels may still fire open
// events, and activating one would run the live link over a connection
// that is about to close.
func (l *link) activate(pc *webrtc.PeerConnection, mode string, dc io.ReadWriteCloser, opener mux.OpenOpener) {
	l.mu.Lock()
	if l.pc != pc || l.mode != "down" {
		// already active (or transitioning); ignore a stale open and
		// close the abandoned channel so it does not linger open until
		// the peer connection is garbage-collected
		l.mu.Unlock()
		_ = dc.Close()
		return
	}
	l.mode = mode
	l.dc = newDCCounter(dc, &l.bytesUp, &l.bytesDown)
	l.activatedAt = time.Now()
	l.mux = mux.New(l.dc, opener)
	l.mu.Unlock()

	if l.log != nil {
		l.log("link to %s UP via %s", l.peer, mode)
	}
	l.once.Do(func() { close(l.openCh) })
}

// dcCounter counts bytes flowing over a data channel per link. It also
// forwards the bufferedAmount control surface of the underlying pion
// channel: without the forwarding, the mux flow gate (v2.2.2) would see
// only an io.ReadWriteCloser and silently degrade to no flow control in
// production (the mux tests passed because they bypass this wrapper).
type dcCounter struct {
	inner io.ReadWriteCloser
	up    *int64
	down  *int64

	baRep bufferedAmountReporter // nil when unsupported
	baCtl bufferedAmountController
}

// bufferedAmountReporter/controller mirror the pion detached-channel
// surface (structurally typed, so the tunnel package does not import
// pion's datachannel package).
type bufferedAmountReporter interface {
	BufferedAmount() uint64
}

type bufferedAmountController interface {
	SetBufferedAmountLowThreshold(th uint64)
	OnBufferedAmountLow(f func())
}

func newDCCounter(inner io.ReadWriteCloser, up, down *int64) *dcCounter {
	c := &dcCounter{inner: inner, up: up, down: down}
	c.baRep, _ = inner.(bufferedAmountReporter)
	c.baCtl, _ = inner.(bufferedAmountController)
	return c
}

func (c *dcCounter) Read(p []byte) (int, error) {
	n, err := c.inner.Read(p)
	if n > 0 {
		atomic.AddInt64(c.down, int64(n))
	}
	return n, err
}

func (c *dcCounter) Write(p []byte) (int, error) {
	n, err := c.inner.Write(p)
	if n > 0 {
		atomic.AddInt64(c.up, int64(n))
	}
	return n, err
}

func (c *dcCounter) Close() error { return c.inner.Close() }

// hasBufferedAmountSurface reports whether the wrapped channel actually
// supports bufferedAmount flow control.
func (c *dcCounter) hasBufferedAmountSurface() bool {
	return c.baRep != nil && c.baCtl != nil
}

func (c *dcCounter) BufferedAmount() uint64 {
	if c.baRep != nil {
		return c.baRep.BufferedAmount()
	}
	return 0
}

func (c *dcCounter) SetBufferedAmountLowThreshold(th uint64) {
	if c.baCtl != nil {
		c.baCtl.SetBufferedAmountLowThreshold(th)
	}
}

func (c *dcCounter) OnBufferedAmountLow(f func()) {
	if c.baCtl != nil {
		c.baCtl.OnBufferedAmountLow(f)
	}
}

// noteFailure marks the link down and schedules a retry.
func (l *link) noteFailure() {
	l.mu.Lock()
	if l.mode == "down" {
		l.mu.Unlock()
		return
	}
	wasMode := l.mode
	l.mode = "down"
	l.shutdownLocked()
	retry := l.onFailure
	l.mu.Unlock()

	if l.log != nil {
		l.log("link to %s DOWN (was %s); retrying in %s", l.peer, wasMode, retryAfterFailure)
	}
	if retry != nil {
		retry()
	}
}

// noteFailureIfCurrent tears the link down only when pc is still the
// link's active peer connection. After a relay takeover the abandoned
// P2P attempt keeps running until its own ICE timeout fires (~30s);
// treating that stale failure as a link failure killed the working
// relay link and sent the retry loop back to P2P forever — without
// -force-relay the fallback never survived. A stale PC is just closed.
func (l *link) noteFailureIfCurrent(pc *webrtc.PeerConnection) {
	l.mu.Lock()
	stale := l.pc != pc
	l.mu.Unlock()
	if stale {
		_ = pc.Close()
		return
	}
	l.noteFailure()
}

// shutdownLocked closes every resource of the link: data channels, mux,
// UDP session layer and the peer connection. The caller holds l.mu (or
// has otherwise exclusive access to the link).
func (l *link) shutdownLocked() {
	if l.dc != nil {
		_ = l.dc.Close()
	}
	if l.mux != nil {
		_ = l.mux.Close()
	}
	if l.udp != nil {
		l.udp.closeAll()
		l.udp = nil
	}
	l.dc = nil
	l.mux = nil
	if l.pc != nil {
		_ = l.pc.Close()
		l.pc = nil
	}
	l.pcKind = ""
	l.udpPC = nil
}

// shutdown tears the link down without scheduling a retry.
func (l *link) shutdown() {
	l.mu.Lock()
	l.mode = "down"
	l.shutdownLocked()
	l.mu.Unlock()
}

func (l *link) setHaveRemote() {
	l.mu.Lock()
	l.haveRemote = true
	l.candidates = nil
	l.mu.Unlock()
}

func (l *link) addCandidate(init webrtc.ICECandidateInit) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.haveRemote || l.pc == nil {
		l.candidates = append(l.candidates, init)
		return nil
	}
	return l.pc.AddICECandidate(init)
}

func (t *Tunnel) newLink(peer string) *link {
	return newLink(peer, t.cfg.logf)
}

// linkFor returns the link for a peer (nil-safe).
func (t *Tunnel) linkFor(peer string) *link {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.links[peer]
}

func (t *Tunnel) removeLink(peer string) {
	t.mu.Lock()
	l, ok := t.links[peer]
	if ok {
		delete(t.links, peer)
	}
	t.mu.Unlock()
	if !ok {
		return
	}
	// tear everything down: leaving the peer connection open would leak
	// the PC, its data channels and the mux until ICE times out
	l.shutdown()
}

func (t *Tunnel) dropLink(peer string, err error) {
	t.cfg.logf("connection to %s failed: %v", peer, err)
	t.removeLink(peer)
}

// udpOpenerFor returns the expose-side UDP service whitelist used by
// the session layer when an open frame arrives.
func (t *Tunnel) udpOpenerFor() func() map[uint16]string {
	return func() map[uint16]string { return t.servicesUDP }
}

// openerFor builds the mux opener for expose mode: incoming streams dial
// the local service identified by the stream's service port.
func (t *Tunnel) openerFor() mux.OpenOpener {
	return func(stream uint32, service uint16) io.ReadWriteCloser {
		addr, ok := t.services[service]
		if !ok {
			t.cfg.logf("refusing stream %d from peer: unknown service port %d", stream, service)
			return nil
		}
		t.cfg.logf("incoming stream %d for service %d -> dialing %s", stream, service, addr)
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.cfg.logf("dialing %s for stream %d failed: %v", addr, stream, err)
			return nil
		}
		return newCountingConn(conn, fmt.Sprintf("stream %d -> %s", stream, addr), t.cfg.logf)
	}
}

// OpenStream opens a visitor stream toward the peer's service.
func (t *Tunnel) OpenStream(peer string, service uint16, timeout time.Duration) (*mux.Stream, error) {
	l := t.linkFor(peer)
	if l == nil {
		// the peer introduction (and, for relays, the bridge approval)
		// may still be in flight; wait briefly for the link to appear
		deadline := time.Now().Add(2 * time.Second)
		for l == nil && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
			l = t.linkFor(peer)
		}
		if l == nil {
			return nil, fmt.Errorf("unknown peer %s", peer)
		}
	}
	select {
	case <-l.openCh:
	case <-time.After(timeout):
		return nil, fmt.Errorf("no link to %s within %s", peer, timeout)
	}
	l.mu.Lock()
	mode, mux := l.mode, l.mux
	l.mu.Unlock()
	if mode == "down" || mux == nil {
		return nil, fmt.Errorf("link to %s is down", peer)
	}
	if mode == "relay" {
		t.cfg.logf("opening stream to %s (service %d) via relay", peer, service)
	} else {
		t.cfg.logf("opening stream to %s (service %d) via p2p", peer, service)
	}
	return mux.Open(service)
}

// ServeListener accepts local connections and forwards them as streams
// toward the given peer's service (visitor mode). It blocks until the
// listener is closed or ctx is canceled.
//
// spec.Peer may be "auto": the peer exposing spec.Service is discovered
// at accept time; if exactly one peer advertises the service, it is used.
func (t *Tunnel) ServeListener(ctx context.Context, spec ForwardSpec) error {
	ln, err := net.Listen("tcp", spec.Listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	t.cfg.logf("forwarding %s -> %s service %d", spec.Listen, spec.Peer, spec.Service)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go func() {
			peer := spec.Peer
			if peer == "auto" {
				p, err := t.resolveServicePeer(spec.Service)
				if err != nil {
					t.cfg.logf("forward: %v", err)
					_ = conn.Close()
					return
				}
				peer = p
			}
			cc := newCountingConn(conn, "forward "+conn.RemoteAddr().String(), t.cfg.logf)
			t.cfg.logf("accepted %s -> forward to %s service %d", conn.RemoteAddr(), peer, spec.Service)
			defer cc.Close()
			stream, err := t.OpenStream(peer, spec.Service, t.cfg.RelayWait)
			if err != nil {
				t.cfg.logf("forward to %s failed: %v", peer, err)
				return
			}
			mux.Pipe(cc, stream)
		}()
	}
}

// resolveServicePeer finds the peer exposing the given service port.
// It waits briefly for introductions, then requires exactly one match.
func (t *Tunnel) resolveServicePeer(service uint16) (string, error) {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var candidates []string
		t.mu.Lock()
		for peer, svcs := range t.peerServices {
			for _, s := range svcs {
				if _, port, err := net.SplitHostPort(s); err == nil {
					if p, err := strconv.Atoi(port); err == nil && uint16(p) == service {
						candidates = append(candidates, peer)
						break
					}
				}
			}
		}
		t.mu.Unlock()
		switch len(candidates) {
		case 1:
			return candidates[0], nil
		case 0:
			time.Sleep(200 * time.Millisecond)
		default:
			sort.Strings(candidates)
			return "", fmt.Errorf("multiple peers expose service %d (%s); specify the peer id explicitly", service, strings.Join(candidates, ", "))
		}
	}
	return "", fmt.Errorf("no peer exposes service %d yet", service)
}

// countingConn wraps a net.Conn and reports a transfer summary (bytes
// in each direction and the duration) once when it is closed.
type countingConn struct {
	net.Conn
	started time.Time
	label   string

	mu      sync.Mutex
	sent    int64
	recv    int64
	logged  bool
	onClose func(label string, sent, recv int64, dur time.Duration)
}

func newCountingConn(c net.Conn, label string, logf func(string, ...any)) *countingConn {
	return &countingConn{
		Conn:    c,
		started: time.Now(),
		label:   label,
		onClose: func(l string, sent, recv int64, dur time.Duration) {
			logf("%s closed: sent %s, received %s, duration %s", l, humanBytes(sent), humanBytes(recv), dur.Round(time.Millisecond))
		},
	}
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		c.recv += int64(n)
		c.mu.Unlock()
	}
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.mu.Lock()
		c.sent += int64(n)
		c.mu.Unlock()
	}
	return n, err
}

func (c *countingConn) Close() error {
	err := c.Conn.Close()
	c.mu.Lock()
	f, done := c.onClose, c.logged
	c.logged = true
	sent, recv, dur, label := c.sent, c.recv, time.Since(c.started), c.label
	c.mu.Unlock()
	if f != nil && !done {
		f(label, sent, recv, dur)
	}
	return err
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// explainDialError turns an opaque WebSocket handshake failure into an
// actionable message: it reports what the server actually answered and
// the usual causes (wrong path, console port, reverse proxy).
func explainDialError(u *url.URL, resp *http.Response, err error) error {
	if resp == nil {
		if strings.Contains(err.Error(), "bad handshake") {
			return fmt.Errorf("websocket handshake with %s failed: %w (hint: the signaling endpoint usually looks like ws://host:8898/ws)", u.Host, err)
		}
		return fmt.Errorf("dialing %s: %w", u.Host, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_ = resp.Body.Close()
	snippet := strings.TrimSpace(string(body))
	if len(snippet) > 160 {
		snippet = snippet[:160] + "..."
	}

	hint := ""
	ctype := resp.Header.Get("Content-Type")
	lower := strings.ToLower(snippet)
	missing := false
	switch {
	case strings.Contains(lower, "community not found"):
		hint = "community does not exist on this server: it is normally auto-created unless --auto-create=false is set; otherwise create it via the web console or POST /api/communities, and check the --community name for typos"
		missing = true
	case strings.Contains(lower, "wrong password"):
		hint = "wrong password: --password must match the one used when the community was created"
	case resp.StatusCode == http.StatusNotFound:
		hint = "endpoint not found: the server URL must be ws://<signaling-host>:<signaling-port>/ws; the console port (default 8899) has no /ws endpoint and --listen is the signaling port (default 8898)"
	case resp.StatusCode == http.StatusBadRequest:
		hint = "the server rejected the HTTP upgrade; make sure the URL points at the signaling port (default :8898), not the console port"
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		hint = "the server refused the connection (proxy or auth in front of the signaling port?)"
	case strings.Contains(ctype, "text/html"):
		hint = "got an HTML page instead of a WebSocket upgrade: you are probably talking to the web console (default 127.0.0.1:8899) or another HTTP service; the signaling endpoint is ws://<host>:8898/ws"
	case resp.StatusCode != http.StatusSwitchingProtocols:
		hint = "unexpected answer to the WebSocket upgrade request"
	}
	if hint == "" {
		return fmt.Errorf("websocket handshake with %s failed: server replied %s", u.Host, resp.Status)
	}
	err = fmt.Errorf("websocket handshake with %s failed: server replied %s; hint: %s (body: %q)", u.Host, resp.Status, hint, snippet)
	if missing {
		err = fmt.Errorf("%w: %w", errCommunityNotFound, err)
	}
	return err
}

// errCommunityNotFound marks a handshake rejection caused by a missing
// community (matched with errors.Is by the auto-create logic).
var errCommunityNotFound = errors.New("community missing on server")

// createCommunity asks the server's management API to create the
// community with this client's credentials. It is idempotent (upsert).
func (t *Tunnel) createCommunity() error {
	u, err := url.Parse(t.cfg.Server)
	if err != nil {
		return err
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	default:
		u.Scheme = "http"
	}
	u.Path = "/api/communities"
	q := u.Query()
	q.Set("community", t.cfg.Community)
	q.Set("password", t.cfg.Password)
	u.RawQuery = q.Encode()
	req, err := http.NewRequest(http.MethodPost, u.String(), nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 128))
		return fmt.Errorf("%s (%s)", resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}
