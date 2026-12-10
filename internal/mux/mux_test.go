package mux

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestFrameRoundtrip(t *testing.T) {
	a, b := net.Pipe()
	go func() {
		buf := make([]byte, maxFrame)
		f, err := ReadFrame(a, buf)
		if err != nil {
			t.Error(err)
			return
		}
		if f.Type != FrameData || f.Stream != 42 || f.Service != 8080 || !bytes.Equal(f.Payload, []byte("hello")) {
			t.Errorf("bad frame: %+v", f)
		}
	}()
	if err := WriteFrame(b, Frame{Type: FrameData, Stream: 42, Service: 8080, Payload: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
}

// TestMuxStream verifies that data written by an initiator reaches the
// local endpoint returned by the opener and that replies travel back.
func TestMuxStream(t *testing.T) {
	// data channel: client end a1, server end a2
	a1, a2 := net.Pipe()
	defer a1.Close()
	defer a2.Close()

	// local service: reads once, replies with pong
	s1, s2 := net.Pipe()
	go func() {
		buf := make([]byte, 16)
		_, _ = s2.Read(buf)
		_, _ = s2.Write([]byte("pong"))
	}()
	defer s1.Close()
	defer s2.Close()

	// server side mux: opener hands out the local service
	finished := make(chan struct{})
	go func() {
		m := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
			if service != 8080 {
				t.Errorf("unexpected service %d", service)
				return nil
			}
			return s1
		})
		defer m.Close()
		<-finished
	}()

	// client side mux
	m := New(a1, nil)
	s, err := m.Open(8080)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(s, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "pong" {
		t.Fatalf("got %q, want %q", buf, "pong")
	}
	close(finished)
	_ = s.Close()
	_ = m.Close()
}

// dcChan is a test data channel that buffers whole messages (like pion's
// detached data channels, which deliver one SCTP message per Read).
// Writes go to the peer's inbox; Close signals EOF on this end.
type dcChan struct {
	inbox  chan []byte
	peer   *dcChan
	done   chan struct{}
	closed sync.Once
}

func (c *dcChan) Read(p []byte) (int, error) {
	select {
	case msg := <-c.inbox:
		if len(msg) > len(p) {
			return 0, io.ErrShortBuffer
		}
		return copy(p, msg), nil
	case <-c.done:
		return 0, io.EOF
	}
}

func (c *dcChan) Write(b []byte) (int, error) {
	msg := make([]byte, len(b))
	copy(msg, b)
	select {
	case c.peer.inbox <- msg:
		return len(b), nil
	case <-c.peer.done:
		return 0, io.EOF
	}
}

func (c *dcChan) Close() error {
	c.closed.Do(func() { close(c.done) })
	return nil
}

func dcChanPair() (*dcChan, *dcChan) {
	a := &dcChan{inbox: make(chan []byte, 8192), done: make(chan struct{})}
	b := &dcChan{inbox: make(chan []byte, 8192), done: make(chan struct{})}
	a.peer, b.peer = b, a
	return a, b
}

// TestMuxLargeWriteSplitsFrames verifies that a Write larger than one
// frame (io.Copy hands us 32 KiB buffers; the frame limit is 16 KiB) is
// split into multiple frames instead of killing the peer's read loop.
func TestMuxLargeWriteSplitsFrames(t *testing.T) {
	a1, a2 := dcChanPair()

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	m2 := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
		return p1
	})
	defer m2.Close()

	const total = 1 << 20 // 1 MiB
	payload := make([]byte, total)
	_, _ = rand.Read(payload)

	m1 := New(a1, nil)
	defer m1.Close()
	s, err := m1.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	// one oversized Write: previously this sent a single 1 MiB frame and
	// aborted the peer's read loop with ErrFrameTooLarge
	go func() {
		if _, err := s.Write(payload); err != nil {
			t.Errorf("large write: %v", err)
		}
	}()

	got := make([]byte, total)
	if _, err := io.ReadFull(p2, got); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("large transfer corrupted")
	}
}

// TestMuxReadSmallBufferNoTruncation verifies that reading with a
// buffer smaller than one frame serves the payload in chunks instead
// of silently dropping the tail bytes (fixed in the v2.2.1 review: the
// old Read discarded whatever did not fit into p).
func TestMuxReadSmallBufferNoTruncation(t *testing.T) {
	a1, a2 := dcChanPair()

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	m2 := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
		return p1
	})
	defer m2.Close()

	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte('A' + i%26)
	}

	m1 := New(a1, nil)
	defer m1.Close()
	s, err := m1.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	// responder side: the open handler pipes from the local endpoint
	// (p1) back toward the initiator, so writing into p2 sends the
	// payload to m1's stream
	go func() {
		if _, err := p2.Write(payload); err != nil {
			t.Errorf("write: %v", err)
		}
	}()

	// collect the whole payload through 7-byte reads
	got := make([]byte, 0, len(payload))
	buf := make([]byte, 7)
	deadline := time.Now().Add(10 * time.Second)
	for len(got) < len(payload) && time.Now().Before(deadline) {
		n, err := s.Read(buf)
		if n > 0 {
			got = append(got, buf[:n]...)
		}
		if err != nil && err != io.EOF {
			t.Fatalf("read: %v", err)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("small-buffer read lost data: got %d of %d bytes", len(got), len(payload))
	}
}

// TestMuxSlowConsumerNoDataLoss verifies that a slow downstream consumer
// never causes frame drops: the mux read loop must apply backpressure
// (blocking delivery) instead of silently discarding payloads, which
// would corrupt the tunneled TCP stream.
func TestMuxSlowConsumerNoDataLoss(t *testing.T) {
	a1, a2 := dcChanPair()

	// server mux: hands out a pipe end whose reader stalls for a while
	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	m2 := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
		if service != 8080 {
			t.Errorf("unexpected service %d", service)
			return nil
		}
		return p1
	})
	defer m2.Close()

	const chunks = 300
	const chunkSize = 200
	payload := make([]byte, chunkSize)
	for i := range payload {
		payload[i] = byte('A' + i%26)
	}

	m1 := New(a1, nil)
	defer m1.Close()
	s, err := m1.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	// reader on the server-side endpoint: stalls first (so the 64-slot
	// inbound queue overflows several times under the old drop-on-full
	// behavior), then counts every byte it receives
	var total int64
	var mu sync.Mutex
	go func() {
		time.Sleep(400 * time.Millisecond)
		buf := make([]byte, 4096)
		for {
			n, err := p2.Read(buf)
			mu.Lock()
			total += int64(n)
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()

	go func() {
		for i := 0; i < chunks; i++ {
			binary.BigEndian.PutUint32(payload[0:4], uint32(i)) // sequence marker
			if _, err := s.Write(payload); err != nil {
				t.Errorf("write chunk %d: %v", i, err)
				return
			}
		}
	}()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := total
		mu.Unlock()
		if n >= chunks*chunkSize {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if total != chunks*chunkSize {
		t.Fatalf("data loss: received %d of %d bytes (dropped frames)", total, chunks*chunkSize)
	}
}

// TestMuxSlowConsumerSequenceIntegrity extends the no-drop test with an
// explicit sequence check: the receiving side must see every chunk in
// order, with no gaps or duplicates.
func TestMuxSlowConsumerSequenceIntegrity(t *testing.T) {
	a1, a2 := dcChanPair()

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()

	m2 := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
		return p1
	})
	defer m2.Close()

	const chunks = 200
	const chunkSize = 100

	m1 := New(a1, nil)
	defer m1.Close()
	s, err := m1.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	// collecting reader: records the sequence number of each chunk after
	// an initial stall that guarantees the inbound queue overflowed
	var got []uint32
	var mu sync.Mutex
	go func() {
		time.Sleep(300 * time.Millisecond)
		buf := make([]byte, chunkSize)
		for i := 0; i < chunks; i++ {
			if _, err := io.ReadFull(p2, buf); err != nil {
				return
			}
			seq := binary.BigEndian.Uint32(buf[0:4])
			mu.Lock()
			got = append(got, seq)
			mu.Unlock()
		}
	}()

	go func() {
		payload := make([]byte, chunkSize)
		for i := 0; i < chunks; i++ {
			binary.BigEndian.PutUint32(payload[0:4], uint32(i))
			if _, err := s.Write(payload); err != nil {
				return
			}
		}
	}()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= chunks {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != chunks {
		t.Fatalf("sequence loss: got %d of %d chunks", len(got), chunks)
	}
	for i, seq := range got {
		if seq != uint32(i) {
			t.Fatalf("sequence mismatch at %d: got chunk %d (frames dropped or reordered)", i, seq)
		}
	}
}

// TestMuxReadFlushesBeforeEOF verifies that when a close frame arrives
// after data frames, all buffered data is readable before EOF.
func TestMuxReadFlushesBeforeEOF(t *testing.T) {
	a1, a2 := dcChanPair()
	defer a1.Close()
	defer a2.Close()

	m := New(a1, nil)
	defer m.Close()
	s, err := m.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	// peer sends data frames, then a close frame (ordered, so the mux
	// processes them in this sequence)
	var want []byte
	for i := 0; i < 5; i++ {
		payload := []byte(fmt.Sprintf("chunk-%d;", i))
		want = append(want, payload...)
		if err := WriteFrame(a2, Frame{Type: FrameData, Stream: s.ID(), Service: 8080, Payload: payload}); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteFrame(a2, Frame{Type: FrameClose, Stream: s.ID()}); err != nil {
		t.Fatal(err)
	}

	buf, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(buf, want) {
		t.Fatalf("flush mismatch: got %q, want %q", buf, want)
	}
	if _, err := s.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected EOF after close, got %v", err)
	}
}

func TestMuxRejectsUnknownService(t *testing.T) {
	a1, a2 := net.Pipe()
	defer a1.Close()
	defer a2.Close()

	go func() {
		m := New(a2, func(stream uint32, service uint16) io.ReadWriteCloser {
			return nil // reject
		})
		defer m.Close()
		buf := make([]byte, 64)
		_, _ = a2.Read(buf)
	}()

	m := New(a1, nil)
	s, err := m.Open(9999)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	if _, err := s.Read(buf); err == nil {
		t.Fatal("expected EOF after rejection")
	}
	_ = m.Close()
}
