package tunnel

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// UDP forwarding rides on a second, unordered and unreliable data
// channel alongside the ordered/reliable mux channel. SCTP message
// boundaries are preserved, so each datagram is one message; no mux
// framing or ordering is involved. Session semantics (NAT-like binding
// per client address, idle expiry) are implemented here instead.

const (
	udpLabel = "wrtunnel-udp" // data channel label; relay channels carry ":<peer>"

	udpMsgData  = 1 // payload = one datagram
	udpMsgOpen  = 2 // payload = empty; service identifies the target port
	udpMsgClose = 3 // payload = empty

	udpHeaderLen  = 7 // 1 type + 4 session + 2 service
	udpMaxPayload = 60000
	udpIdleAfter  = 60 * time.Second
)

// udpFrame is one message on the UDP data channel.
type udpFrame struct {
	Type    byte
	Session uint32
	Service uint16
	Payload []byte
}

func encodeUDPFrame(f udpFrame) []byte {
	buf := make([]byte, udpHeaderLen+len(f.Payload))
	buf[0] = f.Type
	binary.BigEndian.PutUint32(buf[1:5], f.Session)
	binary.BigEndian.PutUint16(buf[5:7], f.Service)
	copy(buf[udpHeaderLen:], f.Payload)
	return buf
}

func decodeUDPFrame(b []byte) (udpFrame, error) {
	if len(b) < udpHeaderLen {
		return udpFrame{}, errors.New("udp frame too short")
	}
	return udpFrame{
		Type:    b[0],
		Session: binary.BigEndian.Uint32(b[1:5]),
		Service: binary.BigEndian.Uint16(b[5:7]),
		Payload: b[udpHeaderLen:],
	}, nil
}

// udpSession is one NAT-like binding. Either side of the link can hold
// it: a visitor session remembers the local client address (frames are
// written back via the shared listener socket), an expose session owns
// a connected socket toward the local UDP service.
type udpSession struct {
	id     uint32
	ln     *net.UDPConn // visitor side: shared listener socket
	addr   *net.UDPAddr // visitor side: client address
	conn   net.Conn     // expose side: connected socket toward the service
	byAddr string       // visitor side: addr.String() key
	last   atomic.Int64 // unix nano of last activity
}

// udpLayer multiplexes UDP sessions over one unreliable data channel.
// Both sides run the same logic: sessions may be created locally
// (visitor datagrams) or remotely (open frames), and data frames are
// routed purely by session id.
type udpLayer struct {
	l        *link
	dc       io.ReadWriteCloser
	mu       sync.Mutex
	sessions map[uint32]*udpSession
	byClient map[string]*udpSession
	services func() map[uint16]string // expose-side whitelist (ports -> local addr)
	closed   bool
}

func newUDPLayer(l *link, dc io.ReadWriteCloser, services func() map[uint16]string) *udpLayer {
	return &udpLayer{
		l:        l,
		dc:       dc,
		sessions: make(map[uint32]*udpSession),
		byClient: make(map[string]*udpSession),
		services: services,
	}
}

// readLoop dispatches inbound frames until the channel closes.
func (u *udpLayer) readLoop() {
	buf := make([]byte, udpHeaderLen+udpMaxPayload)
	for {
		n, err := u.dc.Read(buf)
		if err != nil {
			u.closeAll()
			return
		}
		f, err := decodeUDPFrame(buf[:n])
		if err != nil {
			continue // garbage on an unreliable channel: drop
		}
		u.handleFrame(f)
	}
}

func (u *udpLayer) send(f udpFrame) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return net.ErrClosed
	}
	_, err := u.dc.Write(encodeUDPFrame(f))
	return err
}

// openSession registers a visitor-side session and announces it.
func (u *udpLayer) openSession(ln *net.UDPConn, addr *net.UDPAddr, service uint16) (*udpSession, error) {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil, net.ErrClosed
	}
	// the binding key must include the listener (and therefore the
	// target service): one client socket can send to several local
	// forward listeners, and keying by address alone routed datagrams
	// to whichever service happened to create the first session
	key := fmt.Sprintf("%p|%s", ln, addr)
	if existing, ok := u.byClient[key]; ok {
		existing.last.Store(time.Now().UnixNano())
		u.mu.Unlock()
		return existing, nil
	}
	s := &udpSession{
		id:     randSessionID(),
		ln:     ln,
		addr:   addr,
		byAddr: key,
	}
	s.last.Store(time.Now().UnixNano())
	u.sessions[s.id] = s
	u.byClient[s.byAddr] = s
	u.mu.Unlock()
	err := u.send(udpFrame{Type: udpMsgOpen, Session: s.id, Service: service})
	if err != nil {
		u.closeSession(s.id)
		return nil, err
	}
	return s, nil
}

// forwardTo writes a datagram toward the remote service for a session.
func (u *udpLayer) forwardTo(s *udpSession, payload []byte) error {
	s.last.Store(time.Now().UnixNano())
	return u.send(udpFrame{Type: udpMsgData, Session: s.id, Payload: payload})
}

func (u *udpLayer) handleFrame(f udpFrame) {
	switch f.Type {
	case udpMsgOpen:
		// expose side: bind a socket to the requested local service
		if u.services == nil {
			return
		}
		addr, ok := u.services()[f.Service]
		if !ok {
			u.l.log("udp: refusing session %d: unknown service port %d", f.Session, f.Service)
			_ = u.send(udpFrame{Type: udpMsgClose, Session: f.Session})
			return
		}
		conn, err := net.DialUDP("udp", nil, mustResolveUDP(addr))
		if err != nil {
			u.l.log("udp: dialing %s for session %d failed: %v", addr, f.Session, err)
			_ = u.send(udpFrame{Type: udpMsgClose, Session: f.Session})
			return
		}
		u.mu.Lock()
		if u.closed {
			u.mu.Unlock()
			_ = conn.Close()
			return
		}
		if _, dup := u.sessions[f.Session]; dup {
			u.mu.Unlock()
			_ = conn.Close()
			return
		}
		s := &udpSession{id: f.Session, conn: conn}
		s.last.Store(time.Now().UnixNano())
		u.sessions[f.Session] = s
		u.mu.Unlock()
		go u.serviceReadLoop(s)
	case udpMsgData:
		u.mu.Lock()
		s := u.sessions[f.Session]
		u.mu.Unlock()
		if s == nil {
			return
		}
		s.last.Store(time.Now().UnixNano())
		if s.conn != nil {
			if _, err := s.conn.Write(f.Payload); err != nil {
				u.closeSession(s.id)
			}
		} else if s.ln != nil {
			if _, err := s.ln.WriteToUDP(f.Payload, s.addr); err != nil {
				u.closeSession(s.id)
			}
		}
	case udpMsgClose:
		u.closeSession(f.Session)
	}
}

// serviceReadLoop pumps replies from the local UDP service back through
// the channel. An idle timeout reclaims NAT-like bindings.
func (u *udpLayer) serviceReadLoop(s *udpSession) {
	defer u.closeSession(s.id)
	buf := make([]byte, udpMaxPayload)
	for {
		_ = s.conn.SetReadDeadline(time.Now().Add(udpIdleAfter))
		n, err := s.conn.Read(buf)
		if err != nil {
			return // timeout, close or error: reclaim the binding
		}
		if n > udpMaxPayload {
			continue
		}
		s.last.Store(time.Now().UnixNano())
		if err := u.send(udpFrame{Type: udpMsgData, Session: s.id, Payload: buf[:n]}); err != nil {
			return
		}
	}
}

// closeSession drops a binding and notifies the peer.
func (u *udpLayer) closeSession(id uint32) {
	u.mu.Lock()
	s, ok := u.sessions[id]
	if ok {
		delete(u.sessions, id)
		if s.byAddr != "" {
			delete(u.byClient, s.byAddr)
		}
	}
	u.mu.Unlock()
	if !ok {
		return
	}
	if s.conn != nil {
		_ = s.conn.Close()
	}
	_ = u.send(udpFrame{Type: udpMsgClose, Session: id})
}

// reaper expires idle visitor-side bindings (the expose side reclaims
// via its read deadline).
func (u *udpLayer) reaper() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for range t.C {
		u.mu.Lock()
		if u.closed {
			u.mu.Unlock()
			return
		}
		var expired []*udpSession
		now := time.Now().UnixNano()
		for _, s := range u.sessions {
			if now-s.last.Load() > int64(udpIdleAfter) {
				expired = append(expired, s)
			}
		}
		u.mu.Unlock()
		for _, s := range expired {
			u.closeSession(s.id)
		}
	}
}

func (u *udpLayer) closeAll() {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return
	}
	u.closed = true
	sessions := u.sessions
	u.sessions = make(map[uint32]*udpSession)
	u.byClient = make(map[string]*udpSession)
	u.mu.Unlock()
	for _, s := range sessions {
		if s.conn != nil {
			_ = s.conn.Close()
		}
	}
	_ = u.dc.Close()
}

func randSessionID() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return uint32(time.Now().UnixNano())
	}
	return binary.BigEndian.Uint32(b[:])
}

func mustResolveUDP(addr string) *net.UDPAddr {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		// validated at config time; this should never happen
		return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
	}
	return udpAddr
}

// ServeUDPForward accepts datagrams on a local UDP listener and forwards
// them toward the given peer's UDP service (visitor mode). It blocks
// until the listener is closed or ctx is canceled.
//
// spec.Peer may be "auto": the peer exposing spec.Service over UDP is
// discovered at startup; if exactly one peer advertises it, it is used.
// Peer resolution is lazy: forwarders start before the signaling
// session is established, so the first datagram triggers discovery and
// the result is cached.
func (t *Tunnel) ServeUDPForward(ctx context.Context, spec ForwardSpec) error {
	udpAddr, err := net.ResolveUDPAddr("udp", spec.Listen)
	if err != nil {
		return err
	}
	ln, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return err
	}
	defer ln.Close()
	t.cfg.logf("udp forwarding %s -> %s service %d", spec.Listen, spec.Peer, spec.Service)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var peerResolved string
	resolve := func() (*udpLayer, error) {
		if peerResolved == "" {
			if spec.Peer != "auto" {
				peerResolved = spec.Peer
			} else {
				p, err := t.resolveUDPPeer(spec.Service)
				if err != nil {
					return nil, err
				}
				peerResolved = p
			}
		}
		l := t.linkFor(peerResolved)
		if l == nil {
			peer := peerResolved
			peerResolved = "" // peer may have left; re-resolve next time
			return nil, fmt.Errorf("unknown peer %s", peer)
		}
		if layer := l.udpLayer(); layer != nil {
			return layer, nil
		}
		// link exists but the unreliable channel is not up yet
		deadline := time.Now().Add(t.cfg.RelayWait)
		for time.Now().Before(deadline) {
			if layer := l.udpLayer(); layer != nil {
				return layer, nil
			}
			time.Sleep(50 * time.Millisecond)
		}
		return nil, fmt.Errorf("no udp channel to %s within %s", peerResolved, t.cfg.RelayWait)
	}

	buf := make([]byte, udpMaxPayload)
	for {
		n, from, err := ln.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if n > udpMaxPayload {
			t.cfg.logf("udp forward: dropping %d byte datagram from %s (exceeds %d)", n, from, udpMaxPayload)
			continue
		}
		layer, err := resolve()
		if err != nil {
			t.cfg.logf("udp forward: %v (datagram from %s dropped)", err, from)
			continue
		}
		s, err := layer.openSession(ln, from, spec.Service)
		if err != nil {
			t.cfg.logf("udp forward to %s failed: %v", peerResolved, err)
			continue
		}
		if err := layer.forwardTo(s, buf[:n]); err != nil {
			t.cfg.logf("udp forward to %s failed: %v", peerResolved, err)
		}
	}
}

// resolveUDPPeer finds the peer exposing the given UDP service port.
func (t *Tunnel) resolveUDPPeer(service uint16) (string, error) {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var candidates []string
		t.mu.Lock()
		for peer, svcs := range t.peerServicesUDP {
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
			return "", fmt.Errorf("multiple peers expose udp service %d (%s); specify the peer id explicitly", service, candidates)
		}
	}
	return "", fmt.Errorf("no peer exposes udp service %d yet", service)
}
