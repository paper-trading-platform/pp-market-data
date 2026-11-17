package replay

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

var t0 = time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

type emission struct {
	tick reader.Tick
	at   time.Time
}

// rig runs a Scheduler over a slice of ticks against a fake clock and records what it emits.
type rig struct {
	t      *testing.T
	clk    *FakeClock
	s      *Scheduler
	cancel context.CancelFunc
	done   chan error

	mu       sync.Mutex
	got      []emission
	inflight int
	maxIn    int
	block    func(reader.Tick) // optional: called inside emit
}

func newRig(t *testing.T, speed int, ticks []reader.Tick) *rig {
	t.Helper()
	r := &rig{t: t, clk: NewFakeClock(t0), done: make(chan error, 1)}
	s, err := New(r.clk, speed)
	if err != nil {
		t.Fatal(err)
	}
	r.s = s
	i := 0
	next := func(ctx context.Context) (reader.Tick, error) {
		if err := ctx.Err(); err != nil {
			return reader.Tick{}, err
		}
		if i == len(ticks) {
			return reader.Tick{}, io.EOF
		}
		i++
		return ticks[i-1], nil
	}
	emit := func(ctx context.Context, tk reader.Tick) error {
		r.mu.Lock()
		r.inflight++
		if r.inflight > r.maxIn {
			r.maxIn = r.inflight
		}
		r.got = append(r.got, emission{tk, r.clk.Now()})
		block := r.block
		r.mu.Unlock()
		if block != nil {
			block(tk)
		}
		r.mu.Lock()
		r.inflight--
		r.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	t.Cleanup(cancel)
	go func() { r.done <- s.Run(ctx, next, emit) }()
	return r
}

func (r *rig) emitted() []emission {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]emission(nil), r.got...)
}

// driveAll advances the clock timer by timer until Run returns, and returns its error.
func (r *rig) driveAll() error {
	for {
		select {
		case err := <-r.done:
			return err
		case <-r.clk.Registered():
			for r.clk.AdvanceToNext() {
			}
		}
	}
}

func tick(ts int64) reader.Tick {
	return reader.Tick{Symbol: "BTCUSDT", TsUs: ts, Seq: ts, Price: 1, Qty: 1}
}

const sec = int64(1_000_000) // microseconds

// dueAt is the reference: the wall time of a tick that is ts after the first, at a fixed speed.
func dueAt(ts, first int64, speed int) time.Time {
	return t0.Add(time.Duration((ts - first) * 1000 / int64(speed)))
}

func randomTicks(rng *rand.Rand, n int, maxGapUs int64) []reader.Tick {
	ts := int64(1_767_312_000_000_000)
	out := make([]reader.Tick, n)
	for i := range out {
		switch rng.IntN(4) {
		case 0: // same timestamp as the one before
		case 1:
			ts += rng.Int64N(1000)
		default:
			ts += rng.Int64N(maxGapUs)
		}
		out[i] = tick(ts)
	}
	return out
}

// (a) every tick at exactly its due time, no drift at the end.
func TestSchedulerEmitsEveryTickAtItsDueTime(t *testing.T) {
	for _, speed := range []int{1, 100} {
		t.Run(map[int]string{1: "1x", 100: "100x"}[speed], func(t *testing.T) {
			ticks := randomTicks(rand.New(rand.NewPCG(1, uint64(speed))), 10_000, 3*sec)
			r := newRig(t, speed, ticks)
			if err := r.driveAll(); err != nil {
				t.Fatal(err)
			}
			got := r.emitted()
			if len(got) != len(ticks) {
				t.Fatalf("emitted %d of %d", len(got), len(ticks))
			}
			for i, e := range got {
				if e.tick != ticks[i] {
					t.Fatalf("tick %d out of order or changed", i)
				}
				if want := dueAt(ticks[i].TsUs, ticks[0].TsUs, speed); !e.at.Equal(want) {
					t.Fatalf("tick %d emitted at +%v, due at +%v", i, e.at.Sub(t0), want.Sub(t0))
				}
			}
			last := got[len(got)-1]
			if !last.at.Equal(dueAt(ticks[len(ticks)-1].TsUs, ticks[0].TsUs, speed)) {
				t.Fatal("the last tick drifted")
			}
			if p := r.s.Position(); p.Emitted != int64(len(ticks)) || p.LastTsUs != ticks[len(ticks)-1].TsUs {
				t.Fatalf("position %+v", p)
			}
		})
	}
}

func TestSchedulerTicksWithTheSameTimestampGoBackToBack(t *testing.T) {
	r := newRig(t, 1, []reader.Tick{tick(5 * sec), tick(6 * sec), tick(6 * sec), tick(6 * sec), tick(7 * sec)})
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if !g[1].at.Equal(g[2].at) || !g[2].at.Equal(g[3].at) || !g[1].at.Equal(t0.Add(time.Second)) {
		t.Fatalf("times %v", []time.Duration{g[1].at.Sub(t0), g[2].at.Sub(t0), g[3].at.Sub(t0)})
	}
}

// (b) pause stops emission, resume goes on from the next tick, and the paused time is not counted.
func TestSchedulerPauseResumeDoesNotCountThePausedTime(t *testing.T) {
	r := newRig(t, 1, []reader.Tick{tick(0), tick(10 * sec), tick(20 * sec)})
	r.clk.WaitPending(1) // tick 0 went out at once; the timer is for tick 1, due at +10s
	r.clk.Advance(4 * time.Second)
	r.s.Pause()
	r.clk.WaitPending(0) // the scheduler stopped its timer
	if n := len(r.emitted()); n != 1 {
		t.Fatalf("%d ticks out before the pause finished, want 1", n)
	}
	r.clk.Advance(time.Hour)
	if n := len(r.emitted()); n != 1 {
		t.Fatalf("a paused scheduler emitted: %d ticks", n)
	}
	if p := r.s.Position(); !p.Paused || p.Emitted != 1 {
		t.Fatalf("position %+v", p)
	}
	r.s.Resume() // at +1h4s; 6 s of the 10 s gap are left
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if len(g) != 3 {
		t.Fatalf("emitted %d", len(g))
	}
	resumeAt := t0.Add(time.Hour + 4*time.Second)
	if want := resumeAt.Add(6 * time.Second); !g[1].at.Equal(want) {
		t.Fatalf("tick 1 at +%v, want +%v", g[1].at.Sub(t0), want.Sub(t0))
	}
	if want := resumeAt.Add(16 * time.Second); !g[2].at.Equal(want) {
		t.Fatalf("tick 2 at +%v, want +%v", g[2].at.Sub(t0), want.Sub(t0))
	}
}

func TestSchedulerPauseResumeAreIdempotent(t *testing.T) {
	r := newRig(t, 1, []reader.Tick{tick(0), tick(2 * sec)})
	r.clk.WaitPending(1)
	r.s.Resume()
	r.s.Pause()
	r.s.Pause()
	r.clk.WaitPending(0)
	r.s.Resume()
	r.s.Resume()
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	if g := r.emitted(); !g[1].at.Equal(t0.Add(2 * time.Second)) {
		t.Fatalf("tick 1 at +%v", g[1].at.Sub(t0))
	}
}

func TestSchedulerStartsPausedIfPausedBeforeRun(t *testing.T) {
	clk := NewFakeClock(t0)
	s, _ := New(clk, 1)
	s.Pause()
	var mu sync.Mutex
	var got []time.Time
	i := 0
	ticks := []reader.Tick{tick(0), tick(sec)}
	done := make(chan error, 1)
	started := make(chan struct{}, 1)
	go func() {
		done <- s.Run(context.Background(),
			func(context.Context) (reader.Tick, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				if i == len(ticks) {
					return reader.Tick{}, io.EOF
				}
				i++
				return ticks[i-1], nil
			},
			func(_ context.Context, _ reader.Tick) error {
				mu.Lock()
				got = append(got, clk.Now())
				mu.Unlock()
				return nil
			})
	}()
	<-started // Run is going; it is paused from the start, so nothing waits on the clock
	clk.Advance(time.Minute)
	mu.Lock()
	n := len(got)
	mu.Unlock()
	if n != 0 {
		t.Fatalf("emitted %d ticks while paused", n)
	}
	s.Resume() // at +1m: the first tick goes out at once
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(got) != 2 || !got[0].Equal(t0.Add(time.Minute)) || !got[1].Equal(t0.Add(time.Minute+time.Second)) {
				t.Fatalf("times %v", got)
			}
			return
		case <-clk.Registered():
			for clk.AdvanceToNext() {
			}
		}
	}
}

// (c) a speed change in the middle of a 10-minute gap takes effect at once.
func TestSchedulerSpeedChangeInTheMiddleOfAGapTakesEffectAtOnce(t *testing.T) {
	r := newRig(t, 1, []reader.Tick{tick(0), tick(600 * sec)})
	r.clk.WaitPending(1) // due at +10 min
	r.clk.Advance(2 * time.Minute)
	_ = r.s.SetSpeed(100) // 8 minutes of dataset time are left: 4.8 s at 100x
	r.clk.WaitCreated(2)
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	want := t0.Add(2*time.Minute + 4800*time.Millisecond)
	if !g[1].at.Equal(want) {
		t.Fatalf("tick 1 at +%v, want +%v (the change did not take effect at once)", g[1].at.Sub(t0), want.Sub(t0))
	}
}

func TestSchedulerSpeedChangesBothWaysAndWhilePaused(t *testing.T) {
	r := newRig(t, 10, []reader.Tick{tick(0), tick(100 * sec), tick(200 * sec), tick(300 * sec)})
	r.clk.WaitPending(1) // tick 1 due at +10 s
	r.clk.Advance(5 * time.Second)
	_ = r.s.SetSpeed(1) // 50 s of dataset time left at 1x: due at +55 s
	r.clk.WaitCreated(2)
	r.clk.AdvanceToNext() // tick 1 at +55 s
	r.clk.WaitCreated(3)  // the timer for tick 2 (100 s at 1x: +155 s)
	r.s.Pause()
	r.clk.WaitPending(0)
	_ = r.s.SetSpeed(50) // changed while paused: it counts from the resume
	r.clk.Advance(time.Hour)
	r.s.Resume() // at +1h55s
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	resume := t0.Add(time.Hour + 55*time.Second)
	if !g[1].at.Equal(t0.Add(55 * time.Second)) {
		t.Fatalf("tick 1 at +%v", g[1].at.Sub(t0))
	}
	// at the pause tick 2 was 100 s away minus 0 elapsed: the full 100 s of dataset time at 50x is 2 s
	if want := resume.Add(2 * time.Second); !g[2].at.Equal(want) {
		t.Fatalf("tick 2 at +%v, want +%v", g[2].at.Sub(t0), want.Sub(t0))
	}
	if want := resume.Add(4 * time.Second); !g[3].at.Equal(want) {
		t.Fatalf("tick 3 at +%v, want +%v", g[3].at.Sub(t0), want.Sub(t0))
	}
}

func TestSchedulerSetSpeedRefusesWhatIsNotAnIntegerFrom1To100(t *testing.T) {
	s, err := New(NewFakeClock(t0), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []int{0, -1, 101, 1000} {
		if err := s.SetSpeed(v); !errors.Is(err, ErrBadSpeed) {
			t.Errorf("SetSpeed(%d) = %v", v, err)
		}
		if _, err := New(NewFakeClock(t0), v); !errors.Is(err, ErrBadSpeed) {
			t.Errorf("New(speed %d) = %v", v, err)
		}
	}
	for _, v := range []int{1, 2, 50, 100} {
		if err := s.SetSpeed(v); err != nil {
			t.Errorf("SetSpeed(%d) = %v", v, err)
		}
	}
	if s.Position().Speed != 100 {
		t.Fatalf("speed %d", s.Position().Speed)
	}
	if _, err := New(nil, 1); err == nil {
		t.Fatal("a nil clock must be refused")
	}
}

// (d) a blocking emit delays the later ticks, and none is lost or run in parallel.
func TestSchedulerBlockingEmitDelaysLaterTicksAndLosesNone(t *testing.T) {
	ticks := []reader.Tick{tick(0), tick(sec), tick(2 * sec), tick(3 * sec)}
	release := make(chan struct{})
	entered := make(chan struct{})
	r := newRig(t, 1, ticks)
	r.mu.Lock()
	r.block = func(tk reader.Tick) {
		if tk.TsUs == sec {
			close(entered)
			<-release
		}
	}
	r.mu.Unlock()
	r.clk.WaitPending(1)
	r.clk.AdvanceToNext() // tick 1 at +1 s: its emit blocks
	<-entered
	r.clk.Advance(10 * time.Second)
	if n := len(r.emitted()); n != 2 {
		t.Fatalf("%d ticks started, want 2 (tick 2 must wait for tick 1's emit)", n)
	}
	close(release)
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if len(g) != 4 {
		t.Fatalf("emitted %d of 4", len(g))
	}
	for i := range g {
		if g[i].tick != ticks[i] {
			t.Fatalf("tick %d out of order", i)
		}
	}
	// the late ticks are emitted at once when the block clears, not skipped and not re-timed
	if !g[2].at.Equal(t0.Add(11*time.Second)) || !g[3].at.Equal(t0.Add(11*time.Second)) {
		t.Fatalf("late ticks at +%v and +%v, want +11s", g[2].at.Sub(t0), g[3].at.Sub(t0))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.maxIn != 1 {
		t.Fatalf("%d emits ran at once", r.maxIn)
	}
}

// (e) cancellation returns promptly from every place the scheduler can be waiting.
func TestSchedulerCancellationReturnsPromptly(t *testing.T) {
	wait := func(t *testing.T, done chan error) {
		t.Helper()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return after the context was cancelled")
		}
	}
	t.Run("waiting for a timer", func(t *testing.T) {
		r := newRig(t, 1, []reader.Tick{tick(0), tick(600 * sec)})
		r.clk.WaitPending(1)
		r.cancel()
		wait(t, r.done)
		if r.clk.Pending() != 0 {
			t.Fatal("the timer was left running")
		}
	})
	t.Run("paused", func(t *testing.T) {
		r := newRig(t, 1, []reader.Tick{tick(0), tick(600 * sec)})
		r.clk.WaitPending(1)
		r.s.Pause()
		r.clk.WaitPending(0)
		r.cancel()
		wait(t, r.done)
	})
	t.Run("inside emit", func(t *testing.T) {
		clk := NewFakeClock(t0)
		s, _ := New(clk, 1)
		ctx, cancel := context.WithCancel(context.Background())
		entered := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- s.Run(ctx,
				func(context.Context) (reader.Tick, error) { return tick(0), nil },
				func(ctx context.Context, _ reader.Tick) error {
					close(entered)
					<-ctx.Done()
					return ctx.Err()
				})
		}()
		<-entered
		cancel()
		wait(t, done)
	})
	t.Run("inside next", func(t *testing.T) {
		s, _ := New(NewFakeClock(t0), 1)
		ctx, cancel := context.WithCancel(context.Background())
		entered := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- s.Run(ctx,
				func(ctx context.Context) (reader.Tick, error) {
					close(entered)
					<-ctx.Done()
					return reader.Tick{}, ctx.Err()
				},
				func(context.Context, reader.Tick) error { return nil })
		}()
		<-entered
		cancel()
		wait(t, done)
	})
}

func TestSchedulerReturnsTheErrorsOfNextAndEmit(t *testing.T) {
	boom := errors.New("boom")
	clk := NewFakeClock(t0)
	t.Run("emit", func(t *testing.T) {
		s, _ := New(clk, 1)
		err := s.Run(context.Background(),
			func(context.Context) (reader.Tick, error) { return tick(0), nil },
			func(context.Context, reader.Tick) error { return boom })
		if !errors.Is(err, boom) {
			t.Fatalf("got %v", err)
		}
		if s.Position().Emitted != 0 {
			t.Fatal("a tick whose emit failed was counted")
		}
	})
	t.Run("next", func(t *testing.T) {
		s, _ := New(clk, 1)
		err := s.Run(context.Background(),
			func(context.Context) (reader.Tick, error) { return reader.Tick{}, boom },
			func(context.Context, reader.Tick) error { return nil })
		if !errors.Is(err, boom) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("empty source", func(t *testing.T) {
		s, _ := New(clk, 1)
		err := s.Run(context.Background(),
			func(context.Context) (reader.Tick, error) { return reader.Tick{}, io.EOF },
			func(context.Context, reader.Tick) error { return nil })
		if err != nil {
			t.Fatalf("got %v, want nil at the end of the data", err)
		}
	})
}

func TestSchedulerRunTwiceAtOnceIsRefused(t *testing.T) {
	r := newRig(t, 1, []reader.Tick{tick(0), tick(600 * sec)})
	r.clk.WaitPending(1)
	err := r.s.Run(context.Background(),
		func(context.Context) (reader.Tick, error) { return reader.Tick{}, io.EOF },
		func(context.Context, reader.Tick) error { return nil })
	if !errors.Is(err, ErrRunning) {
		t.Fatalf("got %v", err)
	}
}

// A pause and a speed change at the same instant, from other goroutines, with readers of the
// position: run under -race. Both land at the same fake instant, so whichever order they take
// the outcome is the same, and the times after the resume are exact.
func TestSchedulerPauseAndSpeedChangeAtTheSameInstant(t *testing.T) {
	ticks := randomTicks(rand.New(rand.NewPCG(9, 9)), 500, 2*sec)
	r := newRig(t, 1, ticks)
	r.clk.WaitPending(1)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, f := range []func(){
		func() { r.s.Pause() },
		func() { _ = r.s.SetSpeed(100) },
		func() { _ = r.s.Position() },
		func() { _ = r.s.Position() },
	} {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; f() }()
	}
	close(start)
	wg.Wait()
	r.clk.WaitPending(0)
	r.clk.Advance(time.Minute)
	r.s.Resume() // at +1 min: the schedule restarts from the first tick's position at 100x
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if len(g) != len(ticks) {
		t.Fatalf("emitted %d of %d", len(g), len(ticks))
	}
	for i := 1; i < len(g); i++ {
		want := t0.Add(time.Minute + time.Duration((ticks[i].TsUs-ticks[0].TsUs)*1000/100))
		if g[i].tick != ticks[i] || !g[i].at.Equal(want) {
			t.Fatalf("tick %d at +%v, want +%v", i, g[i].at.Sub(t0), want.Sub(t0))
		}
	}
	if r.s.Position().Speed != 100 {
		t.Fatal("the speed change was lost")
	}
}

// Many speed changes and pauses from another goroutine while the scheduler runs on the fake
// clock; the stream must come out complete, in order, with times that never go back, and after
// a final settle (speed 100, running) the tail follows the schedule of the final speed.
func TestSchedulerManyControlCallsLoseNothing(t *testing.T) {
	ticks := randomTicks(rand.New(rand.NewPCG(3, 3)), 2000, sec/2)
	r := newRig(t, 1, ticks)
	ops := make(chan struct{})
	go func() {
		defer close(ops)
		rng := rand.New(rand.NewPCG(4, 4))
		for i := 0; i < 3000; i++ {
			switch rng.IntN(3) {
			case 0:
				r.s.Pause()
			case 1:
				r.s.Resume()
			default:
				_ = r.s.SetSpeed(1 + rng.IntN(100))
			}
		}
	}()
	for open := true; open; {
		select {
		case <-ops:
			open = false
		case <-r.clk.Registered():
			r.clk.AdvanceToNext()
		}
	}
	_ = r.s.SetSpeed(100)
	r.s.Resume()
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if len(g) != len(ticks) {
		t.Fatalf("emitted %d of %d", len(g), len(ticks))
	}
	for i := range g {
		if g[i].tick != ticks[i] {
			t.Fatalf("tick %d out of order", i)
		}
		if i > 0 && g[i].at.Before(g[i-1].at) {
			t.Fatalf("emission times go back at %d", i)
		}
	}
	// the last stretch ran at 100x with no change: its gaps are the dataset gaps over 100
	n := len(g)
	for i := n - 50; i < n; i++ {
		want := time.Duration((ticks[i].TsUs - ticks[i-1].TsUs) * 1000 / 100)
		if got := g[i].at.Sub(g[i-1].at); got < want-time.Microsecond || got > want+time.Microsecond {
			t.Fatalf("tick %d: gap %v, want about %v", i, got, want)
		}
	}
}

// A pause asked for while emit is stuck wins over the ticks that are merely late: after Pause
// returns nothing more goes out, and on resume the backlog is emitted at once.
func TestSchedulerPauseDuringABacklogStopsTheBacklog(t *testing.T) {
	ticks := []reader.Tick{tick(0), tick(sec), tick(2 * sec), tick(3 * sec)}
	release := make(chan struct{})
	entered := make(chan struct{})
	r := newRig(t, 1, ticks)
	r.mu.Lock()
	r.block = func(tk reader.Tick) {
		if tk.TsUs == sec {
			close(entered)
			<-release
		}
	}
	r.mu.Unlock()
	r.clk.WaitPending(1)
	r.clk.AdvanceToNext() // tick 1 at +1 s: emit blocks
	<-entered
	r.clk.Advance(10 * time.Second) // +11 s: ticks 2 and 3 are late
	r.s.Pause()
	close(release)
	r.clk.Advance(5 * time.Second) // +16 s
	r.s.Resume()
	if err := r.driveAll(); err != nil {
		t.Fatal(err)
	}
	g := r.emitted()
	if len(g) != 4 {
		t.Fatalf("emitted %d of 4", len(g))
	}
	for _, i := range []int{2, 3} {
		if !g[i].at.Equal(t0.Add(16 * time.Second)) {
			t.Fatalf("tick %d at +%v, want +16s (on the resume, not during the pause)", i, g[i].at.Sub(t0))
		}
	}
}

// Run can be called again after it returned: it starts from the speed and pause state asked for
// so far, also when they were asked for while it was not running.
func TestSchedulerSecondRunStartsFromTheStateAskedFor(t *testing.T) {
	clk := NewFakeClock(t0)
	s, _ := New(clk, 1)
	ctx1, cancel1 := context.WithCancel(context.Background())
	entered := make(chan struct{})
	done1 := make(chan error, 1)
	go func() {
		done1 <- s.Run(ctx1,
			func(context.Context) (reader.Tick, error) { return tick(0), nil },
			func(ctx context.Context, _ reader.Tick) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			})
	}()
	<-entered
	_ = s.SetSpeed(50)
	s.Pause()
	cancel1()
	if err := <-done1; !errors.Is(err, context.Canceled) {
		t.Fatalf("first run: %v", err)
	}
	_ = s.SetSpeed(10) // asked for while no Run is active
	if p := s.Position(); p.Speed != 10 || !p.Paused {
		t.Fatalf("position %+v", p)
	}
	// second run: paused, at 10x. Resume, and the gap of 100 s takes 10 s.
	var mu sync.Mutex
	var got []time.Time
	i := 0
	ticks := []reader.Tick{tick(0), tick(100 * sec)}
	started := make(chan struct{}, 1)
	done2 := make(chan error, 1)
	go func() {
		done2 <- s.Run(context.Background(),
			func(context.Context) (reader.Tick, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				if i == len(ticks) {
					return reader.Tick{}, io.EOF
				}
				i++
				return ticks[i-1], nil
			},
			func(context.Context, reader.Tick) error {
				mu.Lock()
				got = append(got, clk.Now())
				mu.Unlock()
				return nil
			})
	}()
	<-started
	s.Resume()
	for open := true; open; {
		select {
		case err := <-done2:
			if err != nil {
				t.Fatal(err)
			}
			open = false
		case <-clk.Registered():
			for clk.AdvanceToNext() {
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || !got[1].Equal(got[0].Add(10*time.Second)) {
		t.Fatalf("emission times %v: the gap should be 10 s (100 s at 10x)", got)
	}
}

// With a backlog and a cancelled context, Run stops at once instead of emitting the backlog.
func TestSchedulerCancellationStopsACatchUp(t *testing.T) {
	ticks := make([]reader.Tick, 100)
	for i := range ticks {
		ticks[i] = tick(int64(i) * sec)
	}
	clk := NewFakeClock(t0)
	s, _ := New(clk, 1)
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	i := 0
	err := make(chan error, 1)
	go func() {
		err <- s.Run(ctx,
			func(context.Context) (reader.Tick, error) { i++; return ticks[i-1], nil }, // next ignores ctx
			func(context.Context, reader.Tick) error {
				calls++
				if calls == 2 {
					clk.Advance(time.Hour) // everything left is late
				}
				if calls == 3 {
					cancel()
				}
				return nil
			})
	}()
	for open := true; open; {
		select {
		case e := <-err:
			if !errors.Is(e, context.Canceled) {
				t.Fatalf("got %v", e)
			}
			open = false
		case <-clk.Registered():
			for clk.AdvanceToNext() {
			}
		}
	}
	if calls != 3 {
		t.Fatalf("%d emits after the cancel, want the run to stop at 3", calls)
	}
}

// Drift over a million ticks: the last tick is exactly where the formula puts it. Slow under
// -race, so it is skipped with -short.
func TestDriftOverAMillionTicks(t *testing.T) {
	if testing.Short() {
		t.Skip("a million ticks; skipped with -short")
	}
	const n = 1_000_000
	ticks := make([]reader.Tick, n)
	ts := int64(0)
	rng := rand.New(rand.NewPCG(8, 8))
	for i := range ticks {
		ts += 1 + rng.Int64N(3000)
		ticks[i] = tick(ts)
	}
	for _, speed := range []int{1, 100} {
		r := newRig(t, speed, ticks)
		if err := r.driveAll(); err != nil {
			t.Fatal(err)
		}
		g := r.emitted()
		if len(g) != n {
			t.Fatalf("speed %d: emitted %d", speed, len(g))
		}
		if want := dueAt(ticks[n-1].TsUs, ticks[0].TsUs, speed); !g[n-1].at.Equal(want) {
			t.Fatalf("speed %d: last tick at +%v, due +%v", speed, g[n-1].at.Sub(t0), want.Sub(t0))
		}
	}
}

func TestRealClockWorks(t *testing.T) {
	c := RealClock()
	before := c.Now()
	tm := c.NewTimer(time.Millisecond)
	select {
	case <-tm.C():
	case <-time.After(10 * time.Second):
		t.Fatal("a 1 ms timer did not fire")
	}
	if c.Now().Before(before) {
		t.Fatal("the clock went back")
	}
	if tm2 := c.NewTimer(time.Hour); !tm2.Stop() {
		t.Fatal("a pending timer must report it was stopped")
	}
}
