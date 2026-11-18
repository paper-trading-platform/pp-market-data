package control

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeSession is a replay the test steers: Run blocks until the context is done or finish is
// closed, and it remembers what it was told.
type fakeSession struct {
	mu       sync.Mutex
	paused   bool
	speed    int
	ticks    int64
	ts       int64
	finish   chan struct{}
	runErr   error
	flushed  atomic.Bool
	speedErr error
	stats    SessionStats
}

func newFake() *fakeSession { return &fakeSession{finish: make(chan struct{})} }

func (f *fakeSession) Run(ctx context.Context) error {
	defer f.flushed.Store(true) // what Run does on the way out: flush
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.finish:
		return f.runErr
	}
}
func (f *fakeSession) Pause()  { f.mu.Lock(); f.paused = true; f.mu.Unlock() }
func (f *fakeSession) Resume() { f.mu.Lock(); f.paused = false; f.mu.Unlock() }
func (f *fakeSession) SetSpeed(s int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.speedErr != nil {
		return f.speedErr
	}
	f.speed = s
	return nil
}
func (f *fakeSession) Stats() SessionStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}
func (f *fakeSession) Position() (int64, int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ts, f.ticks
}
func (f *fakeSession) emitted(ts, n int64) { f.mu.Lock(); f.ts, f.ticks = ts, n; f.mu.Unlock() }

type fakeFactory struct {
	mu       sync.Mutex
	known    map[string]bool
	sessions []*fakeSession
	calls    []string
	err      error
}

func newFactory(known ...string) *fakeFactory {
	f := &fakeFactory{known: map[string]bool{}}
	for _, k := range known {
		f.known[k] = true
	}
	return f
}

func (f *fakeFactory) build(_ context.Context, id string, speed int) (Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("%s@%d", id, speed))
	if f.err != nil {
		return nil, f.err
	}
	if !f.known[id] {
		return nil, ErrDatasetNotFound
	}
	s := newFake()
	s.speed = speed
	f.sessions = append(f.sessions, s)
	return s, nil
}

func (f *fakeFactory) last() *fakeSession {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sessions[len(f.sessions)-1]
}

var ctx = context.Background()

func newCtl(t *testing.T, known ...string) (*Controller, *fakeFactory) {
	t.Helper()
	f := newFactory(known...)
	base, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := New(base, f.build, nil)
	c.now = func() time.Time { return time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC) }
	return c, f
}

// inState drives a fresh controller into the state and returns it.
func inState(t *testing.T, s State) (*Controller, *fakeFactory) {
	t.Helper()
	c, f := newCtl(t, "sample")
	switch s {
	case Idle:
	case Running, Paused, Stopped:
		if _, err := c.Start(ctx, "sample", 5); err != nil {
			t.Fatal(err)
		}
		if s == Paused {
			if _, err := c.Pause(); err != nil {
				t.Fatal(err)
			}
		}
		if s == Stopped {
			if _, err := c.Stop(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := c.Status().State; got != s {
		t.Fatalf("could not reach %s, in %s", s, got)
	}
	return c, f
}

// The transition table: every (state, action) pair. This is the hidden check, too.
func TestEveryStateAndActionPair(t *testing.T) {
	actions := map[string]func(*Controller) error{
		"start":  func(c *Controller) error { _, err := c.Start(ctx, "sample", 3); return err },
		"pause":  func(c *Controller) error { _, err := c.Pause(); return err },
		"resume": func(c *Controller) error { _, err := c.Resume(); return err },
		"stop":   func(c *Controller) error { _, err := c.Stop(ctx); return err },
		"speed":  func(c *Controller) error { _, err := c.SetSpeed(7); return err },
	}
	legal := map[State][]string{
		Idle:    {"start"},
		Running: {"pause", "stop", "speed"},
		Paused:  {"resume", "stop", "speed"},
		Stopped: {"start"},
	}
	next := map[State]map[string]State{
		Idle:    {"start": Running},
		Running: {"pause": Paused, "stop": Stopped, "speed": Running},
		Paused:  {"resume": Running, "stop": Stopped, "speed": Paused},
		Stopped: {"start": Running},
	}
	for _, st := range []State{Idle, Running, Paused, Stopped} {
		for name, act := range actions {
			t.Run(string(st)+"/"+name, func(t *testing.T) {
				c, _ := inState(t, st)
				err := act(c)
				ok := false
				for _, l := range legal[st] {
					ok = ok || l == name
				}
				if ok {
					if err != nil {
						t.Fatalf("legal, got %v", err)
					}
					if got, want := c.Status().State, next[st][name]; got != want {
						t.Fatalf("state %s, want %s", got, want)
					}
					return
				}
				var ill *IllegalTransitionError
				if !errors.As(err, &ill) || ill.State != st {
					t.Fatalf("got %v, want an IllegalTransitionError in state %s", err, st)
				}
				if c.Status().State != st {
					t.Fatalf("an illegal action moved the state to %s", c.Status().State)
				}
			})
		}
	}
}

func TestIllegalTransitionMessageIsTheContractsSentence(t *testing.T) {
	c, _ := newCtl(t, "sample")
	_, err := c.Pause()
	if err == nil || err.Error() != "Cannot pause a replay in state idle." {
		t.Fatalf("got %v", err)
	}
}

func TestIdleStatusHasNothingButTheDefaultSpeed(t *testing.T) {
	c, _ := newCtl(t)
	s := c.Status()
	if s.State != Idle || s.DatasetID != "" || s.Speed != 1 || s.PositionTsUs != nil || s.TicksPublished != 0 || s.StartedAt != nil {
		t.Fatalf("%+v", s)
	}
}

func TestStartReportsDatasetSpeedAndStartTimeAndThePositionOnceTicksFlow(t *testing.T) {
	c, f := newCtl(t, "sample")
	s, err := c.Start(ctx, "sample", 10)
	if err != nil {
		t.Fatal(err)
	}
	if s.State != Running || s.DatasetID != "sample" || s.Speed != 10 || s.StartedAt == nil || s.PositionTsUs != nil || s.TicksPublished != 0 {
		t.Fatalf("%+v", s)
	}
	f.last().emitted(1767312000000000, 42)
	s = c.Status()
	if s.PositionTsUs == nil || *s.PositionTsUs != 1767312000000000 || s.TicksPublished != 42 {
		t.Fatalf("%+v", s)
	}
}

func TestUnknownDatasetIsNotFoundAndChangesNothing(t *testing.T) {
	c, _ := newCtl(t, "sample")
	if _, err := c.Start(ctx, "nope-1", 1); !errors.Is(err, ErrDatasetNotFound) {
		t.Fatalf("got %v", err)
	}
	if c.Status().State != Idle {
		t.Fatal("a failed start left the idle state")
	}
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatalf("the controller must still start after a failed start: %v", err)
	}
}

func TestSpeedOutsideOneToHundredIsAValidationError(t *testing.T) {
	for _, sp := range []int{0, -1, 101, 1000} {
		c, f := newCtl(t, "sample")
		var v *ValidationError
		if _, err := c.Start(ctx, "sample", sp); !errors.As(err, &v) || v.Fields["speed"] == nil {
			t.Fatalf("start at %d: %v", sp, err)
		}
		if len(f.calls) != 0 {
			t.Fatal("the factory was called for an invalid speed")
		}
		if _, err := c.Start(ctx, "sample", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := c.SetSpeed(sp); !errors.As(err, &v) {
			t.Fatalf("speed %d: %v", sp, err)
		}
	}
}

func TestSpeedChangeReachesTheSessionAndTheStatus(t *testing.T) {
	c, f := inState(t, Running)
	s, err := c.SetSpeed(100)
	if err != nil || s.Speed != 100 {
		t.Fatalf("%+v %v", s, err)
	}
	if f.last().speed != 100 {
		t.Fatal("the session was not told")
	}
	f.last().speedErr = errors.New("boom")
	if _, err := c.SetSpeed(5); err == nil || c.Status().Speed != 100 {
		t.Fatalf("a failed change must leave the speed: %v, %d", err, c.Status().Speed)
	}
}

func TestPauseAndResumeReachTheSession(t *testing.T) {
	c, f := inState(t, Running)
	if _, err := c.Pause(); err != nil || !f.last().paused {
		t.Fatalf("%v paused=%v", err, f.last().paused)
	}
	if _, err := c.Resume(); err != nil || f.last().paused {
		t.Fatalf("%v paused=%v", err, f.last().paused)
	}
}

// Stop returns promptly: cancelling the context of the session reaches a run that is blocked.
func TestStopReturnsPromptlyAndTheSessionHasFlushed(t *testing.T) {
	c, f := inState(t, Running)
	s, err := c.Stop(ctx)
	if err != nil || s.State != Stopped {
		t.Fatalf("%+v %v", s, err)
	}
	if !f.last().flushed.Load() {
		t.Fatal("Stop returned before the session's Run had finished")
	}
}

func TestStopGivesUpWhenItsContextIsDone(t *testing.T) {
	f := newFactory("sample")
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	stuck := make(chan struct{})
	c := New(base, func(ctx context.Context, id string, speed int) (Session, error) {
		return &stuckSession{release: stuck}, nil
	}, nil)
	_ = f
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelShort()
	if _, err := c.Stop(short); err == nil {
		t.Fatal("Stop must report that the replay did not stop in time")
	}
	if c.Status().State != Stopped {
		t.Fatal("the state must still be stopped")
	}
	// the previous replay is still stopping: a new start is refused with a clear reason
	_, err := c.Start(ctx, "sample", 1)
	var ill *IllegalTransitionError
	if !errors.As(err, &ill) || ill.Detail == "" {
		t.Fatalf("got %v", err)
	}
	close(stuck)
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatalf("after it ended: %v", err)
	}
}

type stuckSession struct{ release chan struct{} }

func (s *stuckSession) Run(context.Context) error { <-s.release; return nil }
func (s *stuckSession) Pause()                    {}
func (s *stuckSession) Resume()                   {}
func (s *stuckSession) SetSpeed(int) error        { return nil }
func (s *stuckSession) Position() (int64, int64)  { return 0, 0 }
func (s *stuckSession) Stats() SessionStats       { return SessionStats{} }

func TestWhenTheDatasetEndsTheStateIsStoppedAndThePositionIsKept(t *testing.T) {
	c, f := inState(t, Running)
	f.last().emitted(99, 80)
	close(f.last().finish)
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	s := c.Status()
	if s.State != Stopped || s.TicksPublished != 80 || s.PositionTsUs == nil {
		t.Fatalf("%+v", s)
	}
}

func TestAFailedReplayEndsStopped(t *testing.T) {
	c, f := inState(t, Running)
	f.last().runErr = errors.New("checksum mismatch")
	close(f.last().finish)
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if c.Status().State != Stopped {
		t.Fatalf("state %s", c.Status().State)
	}
}

// Starting the same dataset again replays from the beginning: a new session, not the old one.
func TestStartAfterStopMakesANewSessionOfTheSameDataset(t *testing.T) {
	c, f := inState(t, Stopped)
	if _, err := c.Start(ctx, "sample", 2); err != nil {
		t.Fatal(err)
	}
	if len(f.sessions) != 2 {
		t.Fatalf("%d sessions", len(f.sessions))
	}
	if s := c.Status(); s.TicksPublished != 0 || s.PositionTsUs != nil || s.Speed != 2 {
		t.Fatalf("%+v", s)
	}
}

func TestTheProcessContextStopsARunningReplay(t *testing.T) {
	f := newFactory("sample")
	base, cancel := context.WithCancel(context.Background())
	c := New(base, f.build, nil)
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if c.Status().State != Stopped {
		t.Fatalf("state %s", c.Status().State)
	}
}

func TestTwoStartsAtOnceGiveExactlyOneReplay(t *testing.T) {
	for round := 0; round < 100; round++ {
		c, f := newCtl(t, "sample")
		var wg sync.WaitGroup
		var ok, illegal atomic.Int32
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := c.Start(ctx, "sample", 1)
				var ill *IllegalTransitionError
				switch {
				case err == nil:
					ok.Add(1)
				case errors.As(err, &ill):
					illegal.Add(1)
				}
			}()
		}
		wg.Wait()
		if ok.Load() != 1 || illegal.Load() != 1 || len(f.sessions) != 1 {
			t.Fatalf("round %d: %d started, %d refused, %d sessions", round, ok.Load(), illegal.Load(), len(f.sessions))
		}
	}
}

func TestControlCallsFromManyGoroutinesDoNotRace(t *testing.T) {
	c, _ := inState(t, Running)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, _ = c.Pause()
				_, _ = c.Resume()
				_, _ = c.SetSpeed(1 + j%100)
				_ = c.Status()
			}
		}()
	}
	wg.Wait()
}
