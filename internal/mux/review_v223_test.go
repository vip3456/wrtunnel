// Regression tests for the v2.2.3 review fixes.

package mux

import (
	"io"
	"net"
	"testing"
	"time"
)

// TestMuxDuplicateOpenRejected verifies that a second open frame for a
// stream id that is already live is rejected with a close frame instead
// of overwriting the map entry and orphaning the original stream.
func TestMuxDuplicateOpenRejected(t *testing.T) {
	a1, a2 := dcChanPair()
	defer a1.Close()
	defer a2.Close()

	m := New(a1, func(stream uint32, service uint16) io.ReadWriteCloser {
		p1, p2 := net.Pipe()
		// echo over p2: the mux writes inbound payloads into p1 (read
		// by p2) and reads replies from p1 (written via p2)
		go func() {
			buf := make([]byte, 128)
			for {
				n, err := p2.Read(buf)
				if err != nil {
					return
				}
				if _, err := p2.Write(buf[:n]); err != nil {
					return
				}
			}
		}()
		return p1
	})
	defer m.Close()

	// first open: accepted
	if err := WriteFrame(a2, Frame{Type: FrameOpen, Stream: 7, Service: 8080}); err != nil {
		t.Fatal(err)
	}
	// duplicate open for the same id while the first is live
	if err := WriteFrame(a2, Frame{Type: FrameOpen, Stream: 7, Service: 8080}); err != nil {
		t.Fatal(err)
	}
	// data for the original stream must still be delivered and echoed
	if err := WriteFrame(a2, Frame{Type: FrameData, Stream: 7, Service: 8080, Payload: []byte("ping")}); err != nil {
		t.Fatal(err)
	}

	// the peer end observes the mux's replies: exactly one close frame
	// for stream 7, plus the echo of the ping
	deadline := time.After(5 * time.Second)
	closes, datas := 0, 0
	for closes < 1 || datas < 1 {
		select {
		case msg := <-a2.inbox:
			f, err := ReadFrame(newSliceReader(msg), make([]byte, maxFrame))
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			switch f.Type {
			case FrameClose:
				if f.Stream != 7 {
					t.Fatalf("close for unexpected stream %d", f.Stream)
				}
				closes++
			case FrameData:
				if f.Stream != 7 || string(f.Payload) != "ping" {
					t.Fatalf("unexpected data frame: %+v", f)
				}
				datas++
			}
		case <-deadline:
			t.Fatalf("timeout: closes=%d datas=%d", closes, datas)
		}
	}
	if closes != 1 || datas != 1 {
		t.Fatalf("closes=%d datas=%d (want 1/1)", closes, datas)
	}
}

// sliceReader adapts a single buffered message to an io.Reader.
type sliceReader struct {
	b []byte
}

func newSliceReader(b []byte) *sliceReader { return &sliceReader{b: b} }

func (r *sliceReader) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}
