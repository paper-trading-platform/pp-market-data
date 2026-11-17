package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// The speeds a replay can run at: whole numbers from 1x to 100x (the admin-replay contract).
const (
	MinSpeed = 1
	MaxSpeed = 100
)

var (
	// ErrBadSpeed is returned for a speed that is not an integer from 1 to 100.
	ErrBadSpeed = errors.New("replay: speed must be a whole number from 1 to 100")
	// ErrRunning is returned by Run when it is already running.
	ErrRunning = errors.New("replay: Run is already running")
)

// Position is what a Scheduler reports about itself.
type Position struct {
	LastTsUs int64 // dataset time of the last tick emitted; 0 before the first
	Emitted  int64 // ticks emitted so far
	Speed    int   // the speed asked for
	Paused   bool  // whether a pause is asked for
}

// event is a change requested by Pause, Resume or SetSpeed: the state it asks for, and the
// instant of the call. Run applies events in order, each at its own instant, so a change takes
// effect at the time it was asked for even if Run notices it late.
type event struct {
	at     time.Time
	paused bool
	speed  int
}

// Scheduler emits ticks at their dataset timestamps scaled by a speed.
//
// Time is planned against an anchor: a pair (wall time, dataset time). A tick is due at
// anchorWall + (ts - anchorTs) / speed, always counted from the anchor and never from the tick
// before, so no error piles up from tick to tick. The anchor moves only when the schedule
// changes (a pause, a resume, a speed change): then it is set to the current wall time and the
// dataset time reached by then, so the paused time is not counted and a new speed applies to
// what is left of the gap at once.
//
// Pause, Resume, SetSpeed and Position may be called from any goroutine while Run runs.
type Scheduler struct {
	clk Clock

	mu      sync.Mutex
	speed   int
	paused  bool
	events  []event
	running bool
	lastTs  int64
	emitted int64

	wake chan struct{} // one pending signal: "an event was added"
}

// New returns a scheduler that starts at the given speed.
func New(clk Clock, speed int) (*Scheduler, error) {
	if clk == nil {
		return nil, errors.New("replay: a clock is required")
	}
	if speed < MinSpeed || speed > MaxSpeed {
		return nil, ErrBadSpeed
	}
	return &Scheduler{clk: clk, speed: speed, wake: make(chan struct{}, 1)}, nil
}

// Pause stops emission. The tick being waited for stays next; it is not skipped. It is
// harmless to call it when already paused.
func (s *Scheduler) Pause() { s.change(func() { s.paused = true }) }

// Resume continues after a Pause, with the paused time not counted.
func (s *Scheduler) Resume() { s.change(func() { s.paused = false }) }

// SetSpeed changes the speed. It takes effect at once, also in the middle of a long gap, and
// also while paused (it counts from the resume).
func (s *Scheduler) SetSpeed(speed int) error {
	if speed < MinSpeed || speed > MaxSpeed {
		return ErrBadSpeed
	}
	s.change(func() { s.speed = speed })
	return nil
}

func (s *Scheduler) change(f func()) {
	s.mu.Lock()
	oldSpeed, oldPaused := s.speed, s.paused
	f()
	if s.speed == oldSpeed && s.paused == oldPaused {
		s.mu.Unlock()
		return
	}
	if !s.running {
		s.mu.Unlock() // nothing to tell: the next Run starts from the state as it is now
		return
	}
	s.events = append(s.events, event{at: s.clk.Now(), paused: s.paused, speed: s.speed})
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Position returns the last tick's dataset time, the count of ticks emitted, and the state
// asked for.
func (s *Scheduler) Position() Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Position{LastTsUs: s.lastTs, Emitted: s.emitted, Speed: s.speed, Paused: s.paused}
}

// Run takes ticks from next and gives each to emit at its due time, until next returns io.EOF
// (Run then returns nil), ctx is done, or next or emit fails (Run returns that error, wrapped).
// next must already have dealt with bad rows: any error it returns ends the run.
//
// Back-pressure: Run does one thing at a time. While emit blocks, nothing else is read or
// emitted; when it returns, ticks that fell due meanwhile are emitted at once, in order, until
// the schedule is caught up. No tick is skipped or dropped. After a long stall that is a
// burst of everything that fell due, as fast as emit takes it; a consumer with a bounded queue
// sees it as back-pressure again, which is the intent.
//
// Run starts from the speed and the pause state asked for so far (by New, SetSpeed, Pause and
// Resume, also before Run), so it can be called again after it returned.
//
// Only one Run may be active.
func (s *Scheduler) Run(ctx context.Context,
	next func(context.Context) (reader.Tick, error),
	emit func(context.Context, reader.Tick) error,
) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return ErrRunning
	}
	s.running = true
	r := plan{speed: s.speed, paused: s.paused} // the state as asked for so far
	s.events = nil
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running = false
		s.mu.Unlock()
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tk, err := next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("replay: next: %w", err)
		}
		if err := s.waitDue(ctx, &r, tk.TsUs); err != nil {
			return err
		}
		if err := emit(ctx, tk); err != nil {
			return fmt.Errorf("replay: emit: %w", err)
		}
		s.mu.Lock()
		s.lastTs = tk.TsUs
		s.emitted++
		s.mu.Unlock()
	}
}

// waitDue returns when the tick at ts is due and no pause is in force. It applies the changes
// that were asked for, each at its own instant: a change asked for at or before the tick's due
// time comes first, one asked for later is left until the tick is out. The exception is a pause:
// once asked for it is applied before any further tick goes out, so after Pause returns nothing
// more is emitted (a tick that is only late because emit was slow does not jump the queue). The
// position it freezes is the one reached at the instant of the call, so the late ticks go out
// at once on resume.
func (s *Scheduler) waitDue(ctx context.Context, r *plan, ts int64) error {
	if !r.anchored {
		r.anchor(s.clk.Now(), ts)
	}
	for {
		ev, have := s.peek()
		if r.paused {
			if have {
				s.pop()
				r.apply(ev)
				continue
			}
			select {
			case <-s.wake:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		due := r.due(ts)
		if have && (!ev.at.After(due) || (ev.paused && !r.paused)) {
			s.pop()
			r.apply(ev)
			continue
		}
		now := s.clk.Now()
		if !now.Before(due) {
			return nil
		}
		timer := s.clk.NewTimer(due.Sub(now))
		select {
		case <-timer.C():
		case <-s.wake:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (s *Scheduler) peek() (event, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.events) == 0 {
		return event{}, false
	}
	return s.events[0], true
}

func (s *Scheduler) pop() {
	s.mu.Lock()
	s.events = s.events[1:]
	s.mu.Unlock()
}

// plan is the schedule Run keeps: the anchor, the speed, and whether it is paused (then
// `frozen` is the dataset time reached when it stopped). Only Run touches it.
type plan struct {
	anchored   bool
	anchorWall time.Time
	anchorTs   int64 // microseconds
	speed      int
	paused     bool
	frozen     int64
}

func (p *plan) anchor(wall time.Time, ts int64) {
	p.anchored, p.anchorWall, p.anchorTs, p.frozen = true, wall, ts, ts
}

// pos is the dataset time reached at the wall time at: the anchor plus the elapsed time scaled
// by the speed, or the frozen position when paused. Whole seconds and the remainder are scaled
// apart, so a long elapsed time cannot overflow.
func (p *plan) pos(at time.Time) int64 {
	if p.paused {
		return p.frozen
	}
	elapsed := at.Sub(p.anchorWall)
	if elapsed < 0 {
		elapsed = 0
	}
	secs, rem := int64(elapsed/time.Second), int64(elapsed%time.Second)
	sp := int64(p.speed)
	return p.anchorTs + secs*sp*1_000_000 + rem*sp/1000
}

// due is the wall time at which the tick at dataset time ts is due.
func (p *plan) due(ts int64) time.Time {
	return p.anchorWall.Add(time.Duration((ts - p.anchorTs) * 1000 / int64(p.speed)))
}

// apply makes a requested change at its instant. The position is read under the old state and
// speed; then a pause freezes it, and a running state is anchored there, at that instant.
func (p *plan) apply(ev event) {
	at := ev.at
	if at.Before(p.anchorWall) {
		at = p.anchorWall // nothing ran before the first tick was anchored
	}
	pos := p.pos(at)
	p.speed, p.paused = ev.speed, ev.paused
	if p.paused {
		p.frozen = pos
		return
	}
	p.anchorWall, p.anchorTs = at, pos
}
