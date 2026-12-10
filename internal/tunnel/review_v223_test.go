// Regression tests for the v2.2.3 review fixes (tunnel side).

package tunnel

import (
	"testing"
)

// TestFlowGateActiveThroughCounterWrapper verifies that the tunnel
// byte-counter wrapper forwards the bufferedAmount control surface of
// the underlying pion channel: without the forwarding, the mux flow
// gate (v2.2.2) silently degraded to no flow control in production.
func TestFlowGateActiveThroughCounterWrapper(t *testing.T) {
	inner := &fakeBufferedDC{amount: 1 << 20}
	wrapped := newDCCounter(inner, new(int64), new(int64))

	if !wrapped.hasBufferedAmountSurface() {
		t.Fatal("dcCounter does not expose the bufferedAmount surface")
	}
	if wrapped.BufferedAmount() != 1<<20 {
		t.Fatalf("BufferedAmount not forwarded: %d", wrapped.BufferedAmount())
	}

	// threshold and callback forwarding must reach the inner channel
	wrapped.SetBufferedAmountLowThreshold(128)
	if inner.threshold != 128 {
		t.Fatalf("SetBufferedAmountLowThreshold not forwarded: %d", inner.threshold)
	}
	called := make(chan struct{}, 1)
	wrapped.OnBufferedAmountLow(func() { called <- struct{}{} })
	if inner.lowFn == nil {
		t.Fatal("OnBufferedAmountLow not forwarded")
	}
	inner.lowFn()
	select {
	case <-called:
	default:
		t.Fatal("forwarded callback not invoked")
	}

	// a plain channel without the surface must degrade gracefully
	plain := newDCCounter(&plainRW{}, new(int64), new(int64))
	if plain.hasBufferedAmountSurface() {
		t.Fatal("dcCounter should not claim the surface without inner support")
	}
	if plain.BufferedAmount() != 0 {
		t.Fatalf("BufferedAmount on plain channel: %d", plain.BufferedAmount())
	}
	plain.SetBufferedAmountLowThreshold(1) // must not panic
	plain.OnBufferedAmountLow(func() {})   // must not panic
}

// fakeBufferedDC mimics a pion detached data channel's control surface.
type fakeBufferedDC struct {
	amount    uint64
	threshold uint64
	lowFn     func()
}

func (d *fakeBufferedDC) Read(p []byte) (int, error)              { return 0, nil }
func (d *fakeBufferedDC) Write(p []byte) (int, error)             { return len(p), nil }
func (d *fakeBufferedDC) Close() error                            { return nil }
func (d *fakeBufferedDC) BufferedAmount() uint64                  { return d.amount }
func (d *fakeBufferedDC) SetBufferedAmountLowThreshold(th uint64) { d.threshold = th }
func (d *fakeBufferedDC) OnBufferedAmountLow(f func())            { d.lowFn = f }

// plainRW has no bufferedAmount surface.
type plainRW struct{}

func (d *plainRW) Read(p []byte) (int, error)  { return 0, nil }
func (d *plainRW) Write(p []byte) (int, error) { return len(p), nil }
func (d *plainRW) Close() error                { return nil }
