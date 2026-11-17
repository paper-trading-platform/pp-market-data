package replay

import (
	"sort"
	"sync"
	"time"
)

// FakeClock is a Clock whose time moves only when a test says so. Timers fire in deadline order.
// AdvanceToNext leaves Now() exactly at the deadline it fired, so code that reads the clock when
// its timer fires sees the instant it asked for. Advance fires every timer that falls due inside
// one step and leaves the clock at its target, so a goroutine woken by an early timer may read a
// later Now(); tests that need the exact instant use AdvanceToNext.
//
// It is meant for tests of this package and of the packages that drive a Scheduler.
type FakeClock struct {
	mu      sync.Mutex
	cond    *sync.Cond
	now     time.Time
	timers  []*fakeTimer
	created int
	signal  chan struct{} // one pending signal at most: "a timer was created"
}

// NewFakeClock returns a clock standing at start.
func NewFakeClock(start time.Time) *FakeClock {
	c := &FakeClock{now: start, signal: make(chan struct{}, 1)}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// Now implements Clock.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer implements Clock. A timer with d <= 0 is already due and fires on the next Advance.
func (c *FakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	t := &fakeTimer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, t)
	c.created++
	c.cond.Broadcast()
	c.mu.Unlock()
	select {
	case c.signal <- struct{}{}:
	default:
	}
	return t
}

// Created is the number of timers made so far.
func (c *FakeClock) Created() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.created
}

// WaitCreated blocks until at least n timers have been made in all.
func (c *FakeClock) WaitCreated(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.created < n {
		c.cond.Wait()
	}
}

// WaitPending blocks until exactly n timers are pending.
func (c *FakeClock) WaitPending(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.timers) != n {
		c.cond.Wait()
	}
}

// Registered returns a channel that receives after a timer is made. It holds at most one signal,
// so a receiver must look at the clock's state (Pending, AdvanceToNext) and not count signals.
func (c *FakeClock) Registered() <-chan struct{} { return c.signal }

// Pending is the number of timers waiting to fire.
func (c *FakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// AdvanceToNext moves the clock to the earliest pending deadline (never backwards) and fires
// that timer. It reports false when no timer is pending.
func (c *FakeClock) AdvanceToNext() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.earliest()
	if t == nil {
		return false
	}
	c.fire(t)
	return true
}

// Advance moves the clock forward by d, firing the timers that fall due, in order. A timer made
// by a goroutine reacting to a fired timer is not seen until that goroutine has made it, so a
// test that needs the reaction first waits for it (WaitCreated) and advances again.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	target := c.now.Add(d)
	for {
		t := c.earliest()
		if t == nil || t.deadline.After(target) {
			break
		}
		c.fire(t)
	}
	if target.After(c.now) {
		c.now = target
	}
}

// earliest returns the pending timer with the smallest deadline (the oldest one on a tie).
func (c *FakeClock) earliest() *fakeTimer {
	if len(c.timers) == 0 {
		return nil
	}
	sort.SliceStable(c.timers, func(i, j int) bool { return c.timers[i].deadline.Before(c.timers[j].deadline) })
	return c.timers[0]
}

// fire removes t, sets the clock to its deadline and delivers it. The caller holds c.mu.
func (c *FakeClock) fire(t *fakeTimer) {
	c.timers = c.timers[1:]
	if t.deadline.After(c.now) {
		c.now = t.deadline
	}
	t.ch <- c.now
	c.cond.Broadcast()
}

type fakeTimer struct {
	clock    *FakeClock
	deadline time.Time
	ch       chan time.Time
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, x := range c.timers {
		if x == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			c.cond.Broadcast()
			return true
		}
	}
	return false
}
