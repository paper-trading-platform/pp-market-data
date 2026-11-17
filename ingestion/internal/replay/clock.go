// Package replay decides when a tick is emitted: at its dataset timestamp scaled by a speed,
// measured against an injected clock so that pacing, pause and speed changes are tested with
// no real waiting.
package replay

import "time"

// Timer fires once on C after its duration, unless it is stopped first.
type Timer interface {
	C() <-chan time.Time
	// Stop prevents the timer from firing and reports whether it was still pending.
	Stop() bool
}

// Clock is the only source of time in this package.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock is the wall clock.
func RealClock() Clock { return realClock{} }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool          { return r.t.Stop() }
