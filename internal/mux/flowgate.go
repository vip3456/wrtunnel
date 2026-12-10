// flowGate provides SCTP send-queue backpressure over a WebRTC data
// channel, adapted from whitelist-bypass's DCFlowGate: writes stall while
// the channel's bufferedAmount exceeds a high water mark and resume once
// it drains to or below the low water mark. Without it, a slow peer lets
// the SCTP association's send queue grow without bound (pion's
// WriteSCTP never blocks; data sits in the queue until the peer ACKs).
//
// The gate is advisory: it only activates when the underlying channel
// exposes the bufferedAmount control surface (pion's detached data
// channels do; plain test pipes and other transports do not), so callers
// degrade gracefully to the previous unbounded-queue behaviour.

package mux

import (
	"io"
	"time"
)

const (
	// flowGateHighWater caps the SCTP send queue at 1 MiB per data
	// channel (~64 max-size frames); flowGateLowWater is where blocked
	// writers are released, keeping hysteresis so the queue drains in
	// bursts instead of toggling around the ceiling.
	flowGateHighWater = uint64(1 << 20)
	flowGateLowWater  = flowGateHighWater / 2

	// flowGateRecheck is the fallback poll interval in case the
	// low-water callback is missed (e.g. a race at channel open).
	flowGateRecheck = 100 * time.Millisecond
)

// bufferedAmountReporter exposes the number of bytes currently queued in
// the SCTP send queue. Implemented by pion's detached data channels.
type bufferedAmountReporter interface {
	BufferedAmount() uint64
}

// bufferedAmountController configures the low-water notification that
// wakes writers once the send queue drains. Also implemented by pion's
// detached data channels.
type bufferedAmountController interface {
	SetBufferedAmountLowThreshold(th uint64)
	OnBufferedAmountLow(f func())
}

// flowGate blocks mux writers above the high water mark. It is used from
// the write path while the write mutex is held (mux writes are already
// serialized, so the gate needs no lock of its own).
type flowGate struct {
	rep       bufferedAmountReporter
	high      uint64
	low       uint64
	lowSignal chan struct{} // capacity 1: coalesces wakeups
}

// newFlowGate attaches a gate to dc. It returns nil when dc does not
// implement the bufferedAmount surface (gate disabled, nil-safe).
func newFlowGate(dc io.ReadWriteCloser) *flowGate {
	rep, ok := dc.(bufferedAmountReporter)
	if !ok {
		return nil
	}
	ctl, ok := dc.(bufferedAmountController)
	if !ok {
		return nil
	}
	g := &flowGate{
		rep:       rep,
		high:      flowGateHighWater,
		low:       flowGateLowWater,
		lowSignal: make(chan struct{}, 1),
	}
	ctl.SetBufferedAmountLowThreshold(g.low)
	ctl.OnBufferedAmountLow(func() {
		select {
		case g.lowSignal <- struct{}{}:
		default:
		}
	})
	return g
}

// wait blocks while the send queue is above the low water mark after
// having crossed the high water mark (whitelist-bypass semantics: once
// over high, drain all the way to low). It returns early when closedCh
// is closed (mux shutdown) or on the periodic recheck; the write that
// follows then fails naturally on a closed channel. closedCh must not
// require the mux lock: wait runs while the write mutex is held, and
// taking m.mu here would invert the lock order against handle(), which
// holds m.mu and writes control frames through the write mutex.
func (g *flowGate) wait(closedCh <-chan struct{}) {
	if g == nil {
		return
	}
	if g.rep.BufferedAmount() <= g.high {
		return
	}
	for g.rep.BufferedAmount() > g.low {
		select {
		case <-g.lowSignal:
		case <-closedCh:
			return
		case <-time.After(flowGateRecheck):
		}
	}
}

// wake releases any waiter immediately (mux shutdown).
func (g *flowGate) wake() {
	if g == nil {
		return
	}
	select {
	case g.lowSignal <- struct{}{}:
	default:
	}
}
