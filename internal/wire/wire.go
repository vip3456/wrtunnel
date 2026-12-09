// Package wire implements the signaling protocol used between wrtunnel
// clients and the signaling server, as well as the end-to-end encrypted
// envelope format relayed between peers.
//
// The protocol is inspired by github.com/pojntfx/weron: clients connect to
// the signaling server over WebSocket, introduce themselves, and then
// exchange WebRTC SDP offers/answers and ICE candidates through the server.
// All peer-to-peer signaling payloads are encrypted with the community key
// (AES-256-GCM), so the server never sees them.
//
// On top of the encrypted envelopes, a small set of plaintext control
// frames (prefixed with a reserved "t" value) is used for server-side
// bookkeeping: hello (introduction + service advertisement), peers
// (membership updates), relay-req / relay-ok (relay bridge coordination)
// and bye (graceful leave).
package wire

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"time"
)

// Envelope types carried end-to-end encrypted between peers.
const (
	TypeOffer     = "offer"
	TypeAnswer    = "answer"
	TypeCandidate = "candidate"
)

// Control frame types understood by the signaling server.
const (
	CtrlHello     = "hello"
	CtrlPeers     = "peers"
	CtrlRelayReq  = "relay-req"
	CtrlRelayOk   = "relay-ok"
	CtrlRelayFail = "relay-fail"
	CtrlBye       = "bye"
)

var controlTypes = map[string]bool{
	CtrlHello:     true,
	CtrlPeers:     true,
	CtrlRelayReq:  true,
	CtrlRelayOk:   true,
	CtrlRelayFail: true,
	CtrlBye:       true,
}

// ErrMalformed is returned when a message cannot be parsed.
var ErrMalformed = errors.New("malformed message")

// Envelope is the end-to-end encrypted signaling message exchanged
// between two peers via the server.
type Envelope struct {
	Type    string `json:"t"`
	From    string `json:"from"`
	To      string `json:"to"`
	Payload []byte `json:"payload,omitempty"`
}

// Marshal serializes the envelope as JSON.
func (e Envelope) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

// UnmarshalEnvelope parses an envelope from JSON.
func UnmarshalEnvelope(b []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return e, err
	}
	if e.Type == "" {
		return e, ErrMalformed
	}
	return e, nil
}

// Control is a plaintext control frame addressed to the server.
type Control struct {
	Type        string   `json:"t"`
	ID          string   `json:"id,omitempty"`
	To          string   `json:"to,omitempty"`
	From        string   `json:"from,omitempty"`
	Peers       []string `json:"peers,omitempty"`
	Services    []string `json:"services,omitempty"`
	ServicesUDP []string `json:"servicesUdp,omitempty"` // ignored by older peers
}

// IsControl reports whether b looks like a plaintext control frame.
// Both envelopes and control frames are JSON objects whose first key is
// "t"; control frames use a reserved set of values, envelopes use
// offer/answer/candidate, so the prefixes never collide.
func IsControl(b []byte) bool {
	const prefix = `{"t":"`
	if !bytes.HasPrefix(b, []byte(prefix)) {
		return false
	}
	rest := b[len(prefix):]
	i := bytes.IndexByte(rest, '"')
	if i < 0 {
		return false
	}
	return controlTypes[string(rest[:i])]
}

// UnmarshalControl parses a control frame.
func UnmarshalControl(b []byte) (Control, error) {
	var c Control
	if err := json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	if !controlTypes[c.Type] {
		return c, ErrMalformed
	}
	return c, nil
}

// RandomID returns a random lowercase-hex id of n characters. It is the
// shared id generator for client ids, community keys and tokens.
func RandomID(n int) string {
	const hexDigits = "0123456789abcdef"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		for i := range b {
			b[i] = byte(time.Now().UnixNano() >> uint(i) & 0xff)
		}
	}
	out := make([]byte, n)
	for i, v := range b {
		out[i] = hexDigits[v%16]
	}
	return string(out)
}
