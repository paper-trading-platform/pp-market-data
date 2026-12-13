// Package control runs and controls the replay: a state machine (idle, running, paused,
// stopped) with one goroutine that owns the replay, and the HTTP API of contracts/openapi/
// admin-replay.yaml on top of it.
//
// Every route of the HTTP API is behind a guard that the caller passes in (E2.7: the JWT check
// and the `replay:control` permission of internal/auth, ADR-016); this package does not know how
// the check works.
package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// State of the replay.
type State string

// The states of admin-replay.yaml.
const (
	Idle    State = "idle"
	Running State = "running"
	Paused  State = "paused"
	Stopped State = "stopped"
)

// The speeds of a replay (the contract's Speed schema).
const (
	MinSpeed = 1
	MaxSpeed = 100
)

// Session is one replay of one dataset: everything between the files and Kafka.
type Session interface {
	// Run replays until the dataset ends, ctx is done, or something fails. It flushes what was
	// queued before it returns, so that stopping loses nothing that was already published.
	Run(ctx context.Context) error
	Pause()
	Resume()
	SetSpeed(speed int) error
	// Position is the dataset time of the last tick emitted (0 before the first) and the count.
	Position() (tsUs int64, ticks int64)
	// Stats are the counters of this session; they stay readable after Run has returned.
	Stats() SessionStats
}

// SessionStats are the counters of one session.
type SessionStats struct {
	Published  uint64            // ticks acknowledged by the broker (the load mode's copies included)
	Synthetic  uint64            // the load mode's copies handed to the ticks producer (E13.1); 0 when it is off
	DLQ        map[string]uint64 // messages handed to the dead-letter producer, by reason code
	QueueDepth int               // records handed to the ticks producer and not yet acknowledged
}

// Totals are the counters over every replay since the process started: they never go down.
type Totals = SessionStats

// Factory builds a session for a dataset at a speed. It returns ErrDatasetNotFound for a dataset
// that does not exist. ctx is the life of the replay (cancelled by Stop), not of the request.
type Factory func(ctx context.Context, datasetID string, speed int) (Session, error)

// ErrDatasetNotFound is returned by Start (and by a Factory) for an unknown dataset id.
var ErrDatasetNotFound = errors.New("control: no such dataset")

// IllegalTransitionError says an action is not allowed in the current state.
type IllegalTransitionError struct {
	Action string
	State  State
	Detail string // optional: replaces the standard sentence
}

func (e *IllegalTransitionError) Error() string {
	if e.Detail != "" {
		return e.Detail
	}
	return fmt.Sprintf("Cannot %s a replay in state %s.", e.Action, e.State)
}

// ValidationError is a request the controller refuses: field name to messages.
type ValidationError struct{ Fields map[string][]string }

func (e *ValidationError) Error() string {
	return fmt.Sprintf("control: invalid request: %v", e.Fields)
}

func badSpeed() *ValidationError {
	return &ValidationError{Fields: map[string][]string{"speed": {"must be a whole number between 1 and 100"}}}
}

// Status is the replay as the API reports it (ReplayStatus).
type Status struct {
	State          State
	DatasetID      string // "" when there is none
	Speed          int
	PositionTsUs   *int64 // nil before the first tick
	TicksPublished int64
	StartedAt      *time.Time
}

// Controller owns the replay. All methods are safe to call from any goroutine.
type Controller struct {
	base    context.Context
	factory Factory
	now     func() time.Time
	log     *slog.Logger

	mu       sync.Mutex
	state    State
	dataset  string
	speed    int
	started  time.Time
	sess     Session
	cancel   context.CancelFunc
	done     chan struct{} // closed when the goroutine of the current (or last) session has ended
	starting bool          // a Start is in its factory call
	finished SessionStats  // the counters of the sessions that ended, added up
	folded   uint64        // the gen of the last session whose counters are in finished
	gen      uint64
}

// New returns an idle controller. base is the life of the process: cancelling it stops a replay
// that is running.
func New(base context.Context, factory Factory, log *slog.Logger) *Controller {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Controller{base: base, factory: factory, now: time.Now, log: log, state: Idle, speed: MinSpeed}
}

// Status reports the replay as it is now.
func (c *Controller) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusLocked()
}

func (c *Controller) statusLocked() Status {
	s := Status{State: c.state, DatasetID: c.dataset, Speed: c.speed}
	if c.sess != nil {
		ts, n := c.sess.Position()
		s.TicksPublished = n
		if n > 0 {
			s.PositionTsUs = &ts
		}
		started := c.started
		s.StartedAt = &started
	}
	return s
}

// Start begins replaying a dataset from the beginning. Allowed from idle and stopped: starting the
// same dataset again replays it from the start (the consumers are idempotent). An unknown dataset
// is ErrDatasetNotFound and changes nothing.
func (c *Controller) Start(ctx context.Context, datasetID string, speed int) (Status, error) {
	if speed < MinSpeed || speed > MaxSpeed {
		return Status{}, badSpeed()
	}
	c.mu.Lock()
	if c.state != Idle && c.state != Stopped {
		err := &IllegalTransitionError{Action: "start", State: c.state}
		c.mu.Unlock()
		return Status{}, err
	}
	if c.starting {
		err := &IllegalTransitionError{Action: "start", State: c.state, Detail: "A replay is already starting."}
		c.mu.Unlock()
		return Status{}, err
	}
	if c.done != nil {
		select {
		case <-c.done:
		default:
			c.mu.Unlock()
			return Status{}, &IllegalTransitionError{Action: "start", State: c.state, Detail: "The previous replay is still stopping."}
		}
	}
	c.starting = true
	c.mu.Unlock()

	// The factory does I/O (the manifest, the file list, the Kafka clients): it runs without the
	// lock, so Status and the other calls are not held up by a slow store, and a watchdog bounds it.
	rctx, cancel := context.WithCancel(c.base)
	watchdog := time.AfterFunc(startTimeout, cancel)
	sess, err := c.factory(rctx, datasetID, speed)
	timedOut := !watchdog.Stop()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.starting = false
	if err == nil && timedOut {
		err = fmt.Errorf("control: starting %s took longer than %s", datasetID, startTimeout)
	}
	if err != nil {
		cancel()
		return Status{}, err
	}
	c.gen++
	c.state, c.dataset, c.speed, c.started, c.sess, c.cancel = Running, datasetID, speed, c.now().UTC(), sess, cancel
	done := make(chan struct{})
	c.done = done
	go c.run(c.gen, rctx, sess, done, datasetID)
	c.log.Info("replay started", "dataset", datasetID, "speed", speed)
	return c.statusLocked(), nil
}

// startTimeout bounds the time a start may spend opening the dataset and making the producers.
var startTimeout = 30 * time.Second // a variable only so that a test can shorten it

// run is the goroutine that owns the replay.
func (c *Controller) run(gen uint64, ctx context.Context, sess Session, done chan struct{}, dataset string) {
	var err error
	defer func() {
		if r := recover(); r != nil { // a panic in the replay must not take the process down
			err = fmt.Errorf("panic: %v", r)
		}
		c.mu.Lock()
		if c.gen == gen && (c.state == Running || c.state == Paused) {
			c.state = Stopped // the dataset ended, or the replay failed
			c.cancel()
		}
		c.fold(gen, sess)
		close(done) // before the unlock: nobody sees "stopped" with a replay still marked as running
		c.mu.Unlock()
		switch {
		case err == nil:
			c.log.Info("replay ended", "dataset", dataset)
		case errors.Is(err, context.Canceled) && !errors.Is(err, errFlush):
			c.log.Info("replay stopped", "dataset", dataset)
		default:
			c.log.Error("replay failed", "dataset", dataset, "error", err.Error())
		}
	}()
	err = sess.Run(ctx)
}

// fold adds the counters of a session that has ended to the totals. The caller holds c.mu.
func (c *Controller) fold(gen uint64, sess Session) {
	st := sess.Stats()
	c.finished.Published += st.Published
	c.finished.Synthetic += st.Synthetic
	if c.finished.DLQ == nil {
		c.finished.DLQ = map[string]uint64{}
	}
	for reason, n := range st.DLQ {
		c.finished.DLQ[reason] += n
	}
	c.folded = gen
}

// Totals returns the counters over every replay since the process started (the ones that ended
// and the one that runs), and the queue depth of the one that runs. A counter never goes down: a
// session is counted once, either as running or as finished, never as both and never as neither.
func (c *Controller) Totals() Totals {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.totalsLocked()
}

// Snapshot returns the status and the totals under one lock, so that they belong together: a
// scrape never shows a new state with the counters of the old session.
func (c *Controller) Snapshot() (Status, Totals) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusLocked(), c.totalsLocked()
}

func (c *Controller) totalsLocked() Totals {
	t := Totals{Published: c.finished.Published, Synthetic: c.finished.Synthetic, DLQ: map[string]uint64{}}
	for reason, n := range c.finished.DLQ {
		t.DLQ[reason] = n
	}
	if c.sess != nil && c.folded != c.gen {
		st := c.sess.Stats()
		t.Published += st.Published
		t.Synthetic += st.Synthetic
		t.QueueDepth = st.QueueDepth
		for reason, n := range st.DLQ {
			t.DLQ[reason] += n
		}
	}
	return t
}

// errFlush marks an error of the flush at the end of a replay, so that a stop that lost queued
// records is logged as a failure and not as a clean stop.
var errFlush = errors.New("control: flush at the end of the replay failed")

// Pause stops the emission; the replay can be resumed or stopped. Allowed from running.
func (c *Controller) Pause() (Status, error) {
	return c.transition(func(c *Controller) error {
		if c.state != Running {
			return &IllegalTransitionError{Action: "pause", State: c.state}
		}
		c.sess.Pause()
		c.state = Paused
		return nil
	})
}

// Resume continues a paused replay. Allowed from paused.
func (c *Controller) Resume() (Status, error) {
	return c.transition(func(c *Controller) error {
		if c.state != Paused {
			return &IllegalTransitionError{Action: "resume", State: c.state}
		}
		c.sess.Resume()
		c.state = Running
		return nil
	})
}

// SetSpeed changes the speed. Allowed from running and paused.
func (c *Controller) SetSpeed(speed int) (Status, error) {
	return c.transition(func(c *Controller) error {
		if c.state != Running && c.state != Paused {
			return &IllegalTransitionError{Action: "change the speed of", State: c.state}
		}
		if speed < MinSpeed || speed > MaxSpeed {
			return badSpeed()
		}
		if err := c.sess.SetSpeed(speed); err != nil {
			return err
		}
		c.speed = speed
		return nil
	})
}

func (c *Controller) transition(f func(*Controller) error) (Status, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := f(c); err != nil {
		return Status{}, err
	}
	return c.statusLocked(), nil
}

// Stop ends the replay: the context of the session is cancelled (which reaches a blocked emit),
// and Stop returns when the replay's goroutine has flushed and ended, or when ctx is done.
// Allowed from running and paused.
func (c *Controller) Stop(ctx context.Context) (Status, error) {
	c.mu.Lock()
	if c.state != Running && c.state != Paused {
		err := &IllegalTransitionError{Action: "stop", State: c.state}
		c.mu.Unlock()
		return Status{}, err
	}
	c.state = Stopped
	c.cancel()
	done := c.done
	c.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		return Status{}, &IllegalTransitionError{Action: "stop", State: Stopped, Detail: "The replay is still stopping; ask again in a moment."}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusLocked(), nil
}

// Wait blocks until the current replay's goroutine has ended (or ctx is done). It is for
// shutdown and for tests.
func (c *Controller) Wait(ctx context.Context) error {
	c.mu.Lock()
	done := c.done
	c.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DatasetInvalidError says the dataset exists but cannot be replayed (a bad manifest, a missing
// file). The API answers 500 with the reason: the API is for administrators on the internal network.
type DatasetInvalidError struct {
	ID     string
	Reason string
}

func (e *DatasetInvalidError) Error() string {
	return fmt.Sprintf("dataset %s is not valid: %s", e.ID, e.Reason)
}
