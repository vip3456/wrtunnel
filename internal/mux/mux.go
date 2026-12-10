// Package mux implements a small multiplexing protocol that carries many
// independent byte streams over a single WebRTC data channel.
//
// Frame layout (all integers big-endian):
//
//	+--------+--------+----------------+--------+----------------------+
//	| length | type   | stream id      | service| payload              |
//	| 4 B    | 1 B    | 4 B             | 2 B    | length - 7 bytes     |
//	+--------+--------+----------------+--------+----------------------+
//
// Types: 1 = open (initiator picks the stream id and service port),
// 2 = data, 3 = close. A stream is bidirectional; either side may send
// data. The peer that receives an open frame is responsible for creating
// the corresponding stream (e.g. dialing the local TCP service).
package mux

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

const (
	FrameOpen   = 1
	FrameData   = 2
	FrameClose  = 3
	frameHeader = 11                     // 4 len + 1 type + 4 stream + 2 service
	maxFrame    = 16384                  // stay within a single SCTP message
	maxPayload  = maxFrame - frameHeader // largest payload per data frame
)

var (
	ErrFrameTooLarge = errors.New("mux: frame too large")
	ErrUnknownStream = errors.New("mux: unknown stream")
)

// Frame is a decoded mux frame.
type Frame struct {
	Type    byte
	Stream  uint32
	Service uint16
	Payload []byte
}

// ReadFrame reads exactly one frame from r. The underlying reader must
// yield whole frames per Read call (pion data channels deliver one SCTP
// message per Read, and fail with io.ErrShortBuffer if the caller's
// buffer is smaller than the message), so buf must be able to hold a
// full frame.
func ReadFrame(r io.Reader, buf []byte) (Frame, error) {
	if len(buf) < frameHeader {
		return Frame{}, errors.New("read buffer too small")
	}
	n, err := io.ReadAtLeast(r, buf, frameHeader)
	if err != nil {
		return Frame{}, err
	}
	size := binary.BigEndian.Uint32(buf[0:4])
	if size < frameHeader || size > maxFrame || int(size) != n {
		return Frame{}, ErrFrameTooLarge
	}
	return Frame{
		Type:    buf[4],
		Stream:  binary.BigEndian.Uint32(buf[5:9]),
		Service: binary.BigEndian.Uint16(buf[9:11]),
		Payload: buf[frameHeader:n],
	}, nil
}

// WriteFrame writes one frame to w.
func WriteFrame(w io.Writer, f Frame) error {
	n := frameHeader + len(f.Payload)
	buf := make([]byte, n)
	binary.BigEndian.PutUint32(buf[0:4], uint32(n))
	buf[4] = f.Type
	binary.BigEndian.PutUint32(buf[5:9], f.Stream)
	binary.BigEndian.PutUint16(buf[9:11], f.Service)
	copy(buf[frameHeader:], f.Payload)
	_, err := w.Write(buf)
	return err
}

// OpenOpener is called when an open frame for a new stream arrives. It
// must return the local endpoint for the stream (typically a TCP conn),
// or nil to reject the stream (a close frame is then sent back
// automatically).
type OpenOpener func(stream uint32, service uint16) io.ReadWriteCloser

// Mux multiplexes streams over a single channel.
type Mux struct {
	mu       sync.Mutex
	closed   bool
	closedCh chan struct{} // closed on shutdown; wakes flowGate waiters
	dc       io.ReadWriteCloser
	wmu      sync.Mutex // serializes writes to the underlying channel
	gate     *flowGate  // nil when the channel lacks bufferedAmount control
	streams  map[uint32]*stream
	opener   OpenOpener
}

// New creates a mux over dc. opener handles incoming open frames; if
// opener is nil, incoming open frames are rejected.
func New(dc io.ReadWriteCloser, opener OpenOpener) *Mux {
	m := &Mux{
		dc:       dc,
		closedCh: make(chan struct{}),
		gate:     newFlowGate(dc),
		streams:  make(map[uint32]*stream),
		opener:   opener,
	}
	go m.readLoop()
	return m
}

func (m *Mux) readLoop() {
	buf := make([]byte, maxFrame)
	for {
		f, err := ReadFrame(m.dc, buf)
		if err != nil {
			m.closeAll()
			return
		}
		m.handle(f)
	}
}

func (m *Mux) handle(f Frame) {
	switch f.Type {
	case FrameData:
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return
		}
		s, ok := m.streams[f.Stream]
		closed := ok && s.closed
		m.mu.Unlock()
		if !ok || closed {
			return
		}
		// Deliver without holding the mux lock. SCTP data channels are
		// ordered and reliable, so dropping a frame would silently
		// corrupt the tunneled TCP stream; instead the read loop waits
		// for the consumer (borrowed from RustDesk's port-forward mux,
		// which never discards payload either). The wait is released by
		// s.done when the stream closes — including when its consumer
		// dies — so it cannot deadlock. The trade-off is head-of-line
		// blocking across streams sharing the data channel: backpressure
		// instead of silent data loss.
		//
		// The payload must be copied: ReadFrame reuses the read-loop
		// buffer, so queueing the slice directly would alias frames that
		// the next read overwrites.
		payload := make([]byte, len(f.Payload))
		copy(payload, f.Payload)
		select {
		case s.in <- payload:
		case <-s.done:
			// the stream closed while we were waiting
		}
	case FrameOpen, FrameClose:
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.closed {
			return
		}
		switch f.Type {
		case FrameOpen:
			if m.opener != nil {
				// a duplicate open for a live stream would overwrite the
				// map entry and orphan the old stream: reject instead
				if _, dup := m.streams[f.Stream]; dup {
					m.writeFrameLocked(Frame{Type: FrameClose, Stream: f.Stream})
					return
				}
				conn := m.opener(f.Stream, f.Service)
				if conn == nil {
					m.writeFrameLocked(Frame{Type: FrameClose, Stream: f.Stream})
					return
				}
				s := newStream(m, f.Stream, conn)
				m.streams[f.Stream] = s
				// local -> remote: read from the local endpoint,
				// forward as data frames
				go func() {
					_, _ = io.Copy(s, conn)
					_ = s.Close()
				}()
			}
		case FrameClose:
			if s, ok := m.streams[f.Stream]; ok {
				s.closeLocked()
			}
		}
	}
}

func (m *Mux) writeFrameLocked(f Frame) error {
	if m.closed {
		return net.ErrClosed
	}
	m.wmu.Lock()
	defer m.wmu.Unlock()
	return WriteFrame(m.dc, f)
}

// writeFrameUnsafe writes without checking m.closed (the caller has
// already checked) but still serializes via wmu. Data-path writes pass
// through the flow gate first: while the SCTP send queue is above the
// high water mark (slow peer, unACKed data) the writer stalls so the
// queue stays bounded instead of growing without limit. Control frames
// (writeFrameLocked) skip the gate: they are tiny and blocking the read
// loop on them would stall inbound delivery.
func (m *Mux) writeFrameUnsafe(f Frame) error {
	m.wmu.Lock()
	defer m.wmu.Unlock()
	m.gate.wait(m.closedCh)
	return WriteFrame(m.dc, f)
}

// isClosed reports whether the mux is closed.
func (m *Mux) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

// FlowGateActive reports whether SCTP send-queue flow control is
// attached to the underlying channel (diagnostics and tests).
func (m *Mux) FlowGateActive() bool {
	return m.gate != nil
}

// Open opens a new outbound stream for the given service port and
// returns it. The returned stream implements io.ReadWriteCloser.
func (m *Mux) Open(service uint16) (*stream, error) {
	// pick and register the id under a single lock hold: releasing the
	// lock between the collision check and the registration let two
	// concurrent Opens race into the same id
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, net.ErrClosed
	}
	var id uint32
	for {
		id = randStreamID()
		if _, ok := m.streams[id]; !ok {
			break
		}
	}
	s := newStream(m, id, nil)
	m.streams[id] = s
	if err := m.writeFrameLocked(Frame{Type: FrameOpen, Stream: id, Service: service}); err != nil {
		delete(m.streams, id)
		return nil, err
	}
	return s, nil
}

// closeAll closes every stream and marks the mux closed.
func (m *Mux) closeAll() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.closedCh) // releases flowGate waiters without m.mu
	}
	for _, s := range m.streams {
		s.closeLocked()
	}
	m.streams = make(map[uint32]*stream)
	m.mu.Unlock()
	m.gate.wake()
}

// Close closes the mux and its underlying channel.
func (m *Mux) Close() error {
	m.closeAll()
	if m.dc != nil {
		return m.dc.Close()
	}
	return nil
}

// Stream is an alias exported for use outside the package.
type Stream = stream

// stream is one multiplexed connection, e.g. a tunneled TCP stream.
// It implements io.ReadWriteCloser so either side can pipe a TCP conn
// through it with plain io.Copy.
type stream struct {
	mux    *Mux
	id     uint32
	closed bool
	in     chan []byte
	dst    io.Writer // peer side: destination for inbound data (local conn)
	done   chan struct{}

	// remainder buffers what a previous Read could not fit into the
	// caller's p; without it, tail bytes would be silently dropped for
	// readers with small buffers (e.g. bufio with 512 B vs frames of up
	// to ~16 KiB).
	rem   []byte
	remMu sync.Mutex
}

func newStream(m *Mux, id uint32, dst io.Writer) *stream {
	s := &stream{
		mux:  m,
		id:   id,
		in:   make(chan []byte, 64),
		dst:  dst,
		done: make(chan struct{}),
	}
	if dst != nil {
		// responder side: forward inbound payloads to the local endpoint
		go s.reader()
	}
	return s
}

// reader forwards inbound payload data to the local endpoint. It closes
// the endpoint when the stream ends so resources are always released,
// and closes the stream itself: a dead consumer must not leave the mux
// read loop blocked forever on a full inbound queue.
func (s *stream) reader() {
	defer func() {
		if c, ok := s.dst.(io.Closer); ok {
			_ = c.Close()
		}
		_ = s.Close()
	}()
	for {
		select {
		case p, ok := <-s.in:
			if !ok {
				return
			}
			if _, err := s.dst.Write(p); err != nil {
				return
			}
		case <-s.done:
			// flush frames already queued before shutting down
			for {
				select {
				case p, ok := <-s.in:
					if !ok {
						return
					}
					if _, err := s.dst.Write(p); err != nil {
						return
					}
				default:
					return
				}
			}
		}
	}
}

// Write sends data to the remote side of the stream. It does NOT hold
// the mux lock while writing: frame emission is serialized only by the
// write mutex, so a slow stream cannot stall the others (no head-of-line
// blocking on the mux level).
//
// Payloads larger than one frame are split: the peer's read loop reads
// into a maxFrame-sized buffer, and an oversized single frame would
// abort it (io.ErrShortBuffer), killing the whole data channel. Callers
// like io.Copy hand us 32 KiB buffers, which exceeded the 16 KiB frame
// limit — any transfer larger than one frame used to break the link.
func (s *stream) Write(p []byte) (int, error) {
	if s.mux.isClosed() {
		return 0, net.ErrClosed
	}
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > maxPayload {
			n = maxPayload
		}
		if err := s.mux.writeFrameUnsafe(Frame{Type: FrameData, Stream: s.id, Payload: p[:n]}); err != nil {
			return total, err
		}
		total += n
		p = p[n:]
	}
	return total, nil
}

// Read reads data arriving from the remote side. Buffered payloads are
// always flushed before EOF when the stream closes, so a close frame
// that arrives after data frames (the normal SCTP ordering) never loses
// data. A payload larger than p is buffered and served by subsequent
// Read calls instead of being truncated.
func (s *stream) Read(p []byte) (int, error) {
	s.remMu.Lock()
	if len(s.rem) > 0 {
		n := copy(p, s.rem)
		s.rem = s.rem[n:]
		s.remMu.Unlock()
		return n, nil
	}
	s.remMu.Unlock()
	for {
		var data []byte
		select {
		case d, ok := <-s.in:
			if !ok {
				return 0, io.EOF
			}
			data = d
		case <-s.done:
			// drain anything still queued, then report EOF
			select {
			case d, ok := <-s.in:
				if !ok {
					return 0, io.EOF
				}
				data = d
			default:
				return 0, io.EOF
			}
		}
		n := copy(p, data)
		s.remMu.Lock()
		s.rem = data[n:]
		s.remMu.Unlock()
		return n, nil
	}
}

// ID returns the stream identifier (useful in tests and diagnostics).
func (s *stream) ID() uint32 { return s.id }

// closeLocked closes the stream without acquiring the mux lock (the
// caller must hold it). s.in is never closed: frame delivery may be
// blocked on this channel and would panic on a send to a closed
// channel; s.done is the shutdown signal instead.
func (s *stream) closeLocked() {
	if s.closed {
		return
	}
	s.closed = true
	close(s.done)
	_ = s.mux.writeFrameLocked(Frame{Type: FrameClose, Stream: s.id})
	delete(s.mux.streams, s.id)
}

// Close closes the stream, sending a close frame to the peer.
func (s *stream) Close() error {
	s.mux.mu.Lock()
	defer s.mux.mu.Unlock()
	s.closeLocked()
	return nil
}

// Pipe copies bytes between a local net.Conn and a stream until either
// side closes.
func Pipe(conn net.Conn, s *stream) {
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(s, conn) // local -> remote
		_ = s.Close()
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(conn, s) // remote -> local
		_ = conn.Close()
		done <- struct{}{}
	}()
	<-done
}

// randStreamID derives a random stream id; the id only needs to avoid
// collisions within a short-lived session.
func randStreamID() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return uint32(time.Now().UnixNano())
	}
	return binary.BigEndian.Uint32(b[:])
}
