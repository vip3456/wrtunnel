// Tests for the SCTP send-queue flow gate. The gate is exercised via a
// fake data channel that implements the pion detached-channel surface
// (BufferedAmount + low-water control) with scriptable amounts.

package mux

import (
	"io"
	"sync"
	"testing"
	"time"
)

// fakeDC is an io.ReadWriteCloser standing in for a pion detached data
// channel. BufferedAmount is scriptable; the low-water callback fires
// only when drain crosses the threshold exactly like pion/sctp does.
// Read blocks until release, so the mux read loop stays alive without
// consuming anything.
type fakeDC struct {
	mu        sync.Mutex
	written   [][]byte
	amount    uint64
	threshold uint64
	lowFn     func()

	release    chan struct{}
	releaseOnc sync.Once
}

func newFakeDC() *fakeDC {
	return &fakeDC{release: make(chan struct{})}
}

func (d *fakeDC) Read(p []byte) (int, error) {
	<-d.release
	return 0, io.EOF
}

func (d *fakeDC) Write(b []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	msg := make([]byte, len(b))
	copy(msg, b)
	d.written = append(d.written, msg)
	d.amount += uint64(len(b))
	return len(b), nil
}

func (d *fakeDC) Close() error {
	d.releaseOnce()
	return nil
}

func (d *fakeDC) BufferedAmount() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.amount
}

func (d *fakeDC) SetBufferedAmountLowThreshold(th uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.threshold = th
}

func (d *fakeDC) OnBufferedAmountLow(f func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lowFn = f
}

func (d *fakeDC) releaseOnce() {
	d.releaseOnc.Do(func() { close(d.release) })
}

// drain simulates SCTP ACKs releasing n bytes. It fires the low-water
// callback when the amount drops from above the threshold to at or
// below it (same condition as pion/sctp).
func (d *fakeDC) drain(n uint64) {
	d.mu.Lock()
	if n > d.amount {
		n = d.amount
	}
	from := d.amount
	d.amount -= n
	above := from > d.threshold
	now := d.amount <= d.threshold
	f := d.lowFn
	d.mu.Unlock()
	if above && now && f != nil {
		f()
	}
}

// setAmount forcibly sets the buffered amount without firing callbacks.
func (d *fakeDC) setAmount(v uint64) {
	d.mu.Lock()
	d.amount = v
	d.mu.Unlock()
}

func (d *fakeDC) frameCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.written)
}

// writeAsync runs fn in a goroutine and reports whether it completes
// within the deadline.
func writeAsync(t *testing.T, fn func() error) chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func expectNotDone(t *testing.T, done chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s: completed but should still be blocked (err=%v)", what, err)
	case <-time.After(250 * time.Millisecond):
	}
}

func expectDone(t *testing.T, done chan error, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: still blocked after 5s", what)
		return nil
	}
}

// TestFlowGateDisabledWithoutBufferedAmount verifies the graceful
// degradation path: a channel without the bufferedAmount surface (e.g.
// net.Pipe or the dcChan used by the other tests) gets no gate.
func TestFlowGateDisabledWithoutBufferedAmount(t *testing.T) {
	a1, a2 := dcChanPair()
	defer a1.Close()
	defer a2.Close()

	m := New(a1, nil)
	defer m.Close()
	if m.gate != nil {
		t.Fatal("gate should be nil for channels without bufferedAmount")
	}
}

// TestFlowGateBlocksAboveHighWaterAndDrainsToLow verifies the core
// hysteresis behaviour: writes stall above the high water mark and only
// resume once the queue drains to the low water mark.
func TestFlowGateBlocksAboveHighWaterAndDrainsToLow(t *testing.T) {
	dc := newFakeDC()
	defer dc.releaseOnce()
	dc.setAmount(2 << 20) // 2 MiB, above the 1 MiB high water

	m := New(dc, nil)
	defer m.Close()

	done := writeAsync(t, func() error {
		return m.writeFrameUnsafe(Frame{Type: FrameData, Stream: 1, Payload: []byte("x")})
	})
	expectNotDone(t, done, "write above high water")

	// drain into the hysteresis band (between low and high): the
	// low-water callback cannot fire there, and even a spurious signal
	// must not release the writer
	dc.setAmount(768 << 10) // 768 KiB: above low (512 KiB), below high
	expectNotDone(t, done, "write in hysteresis band")

	// drain below the low water mark: callback fires, writer resumes
	dc.drain(256 << 10) // amount = 512 KiB = low water
	if err := expectDone(t, done, "write below low water"); err != nil {
		t.Fatalf("write failed after drain: %v", err)
	}
	if dc.frameCount() != 1 {
		t.Fatalf("expected exactly one written frame, got %d", dc.frameCount())
	}
	if dc.threshold != flowGateLowWater {
		t.Fatalf("low-water threshold = %d, want %d", dc.threshold, flowGateLowWater)
	}
}

// TestFlowGateRecheckFallback verifies that a writer is released even
// when the low-water callback never fires (the 100 ms poll path).
func TestFlowGateRecheckFallback(t *testing.T) {
	dc := newFakeDC()
	defer dc.releaseOnce()
	dc.setAmount(2 << 20)

	m := New(dc, nil)
	defer m.Close()

	done := writeAsync(t, func() error {
		return m.writeFrameUnsafe(Frame{Type: FrameData, Stream: 1, Payload: []byte("x")})
	})
	expectNotDone(t, done, "write above high water")

	// drain silently (no callback fired): the periodic recheck must rescue
	dc.setAmount(256 << 10) // amount = 256 KiB, below low water
	if err := expectDone(t, done, "write via recheck"); err != nil {
		t.Fatalf("write failed via recheck: %v", err)
	}
}

// TestFlowGateReleasesOnClose verifies that mux shutdown immediately
// releases writers stalled in the gate instead of leaving them blocked
// on a dead channel.
func TestFlowGateReleasesOnClose(t *testing.T) {
	dc := newFakeDC()
	defer dc.releaseOnce()
	dc.setAmount(2 << 20)

	m := New(dc, nil)

	done := writeAsync(t, func() error {
		return m.writeFrameUnsafe(Frame{Type: FrameData, Stream: 1, Payload: []byte("x")})
	})
	expectNotDone(t, done, "write above high water")

	m.Close()
	if err := expectDone(t, done, "write after close"); err != nil {
		t.Fatalf("write should complete after close: %v", err)
	}
}

// TestFlowGateControlFramesSkipGate verifies that open/close frames are
// written immediately even when the send queue is over the high water
// mark, so the read loop (which emits close/reject frames) never stalls
// behind blocked data writers.
func TestFlowGateControlFramesSkipGate(t *testing.T) {
	dc := newFakeDC()
	defer dc.releaseOnce()
	dc.setAmount(2 << 20)

	m := New(dc, nil)
	defer m.Close()

	// writeFrameLocked is what control paths use (callers hold m.mu)
	m.mu.Lock()
	err := m.writeFrameLocked(Frame{Type: FrameClose, Stream: 1})
	m.mu.Unlock()
	if err != nil {
		t.Fatalf("control frame blocked by gate: %v", err)
	}
	if dc.frameCount() != 1 {
		t.Fatalf("control frame not written, frameCount=%d", dc.frameCount())
	}
}

// TestFlowGateStreamWriteUnderBackpressure is an end-to-end check:
// stream.Write stalls when the simulated queue is saturated and resumes
// after a full drain. Control-frame gate skipping is covered separately
// by TestFlowGateControlFramesSkipGate (control frames still serialize on
// the write mutex behind a stalled data writer; that queueing resolves
// once SCTP ACKs drain the queue, so it is transient, not a deadlock).
func TestFlowGateStreamWriteUnderBackpressure(t *testing.T) {
	dc := newFakeDC()
	defer dc.releaseOnce()
	dc.setAmount(2 << 20)

	m := New(dc, nil)
	defer m.Close()
	s, err := m.Open(8080)
	if err != nil {
		t.Fatal(err)
	}

	done := writeAsync(t, func() error {
		_, err := s.Write(make([]byte, 4096))
		return err
	})
	expectNotDone(t, done, "stream write above high water")

	dc.drain(2 << 20) // fully drain: callback fires, writer resumes
	if err := expectDone(t, done, "stream write after drain"); err != nil {
		t.Fatalf("stream write failed: %v", err)
	}
}
