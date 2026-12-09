package mux

import (
	"bytes"
	"io"
	"net"
	"testing"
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
