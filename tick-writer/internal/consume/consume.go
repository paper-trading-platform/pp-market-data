package consume

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync/atomic"
	"time"
)

// Record is one Kafka message, as far as the harness needs it.
type Record struct {
	Topic       string
	Partition   int32
	Offset      int64
	LeaderEpoch int32
	Key, Value  []byte
}

// CodeInvalidTick is the Code of a message that does not decode as a valid Tick v1 event.
const CodeInvalidTick = "invalid-tick"

// Rejected is a message that must not be stored: it does not decode as a Tick v1 event (Code is
// CodeInvalidTick), or the Checker refused the tick it decoded to (the Checker's code).
type Rejected struct {
	Record
	Code   string // a short stable name, for counters and for the DLQ
	Reason string // the human-readable why
}

// Rejection says why a decoded tick must not be stored.
type Rejection struct {
	Code    string
	Message string
}

// Checker judges a decoded tick before any handler sees it. It returns nil to accept.
type Checker interface {
	Check(t Tick) *Rejection
}

// Handler stores or publishes a batch of ticks. The harness calls every handler for each batch and
// commits the batch's offsets only when all of them returned nil. A failed batch is handed over
// again, so a handler is called again with the same ticks, also after it succeeded and a later
// handler failed: it must be idempotent. A handler must not keep or change the slice.
type Handler interface {
	Handle(ctx context.Context, batch []Tick) error
}

// Rejecter takes a message that does not decode. E3.5 sends it to the DLQ. It is retried like a
// handler: a message is skipped only after it was taken, so none is lost.
type Rejecter interface {
	Reject(ctx context.Context, r Rejected) error
}

// Config of the harness.
type Config struct {
	Brokers []string
	Group   string
	Topic   string

	Handlers []Handler
	Rejecter Rejecter // optional; without one a bad message is logged and counted
	Quality  Checker  // optional: ticks it refuses go to the Rejecter, not to the handlers (E3.5)
	Metrics  *Metrics // optional

	MaxBatch        int           // most records handed over at once (a batch is flushed at this size)
	Linger          time.Duration // how long after the first record of a batch to wait for more; 0: do not wait
	BackoffMin      time.Duration // first wait after a failed attempt; doubles up to BackoffMax
	BackoffMax      time.Duration
	ShutdownTimeout time.Duration // how long a shutdown waits for the batch in flight

	Logger *slog.Logger
}

// source is the Kafka client as the loop sees it, so the loop can be tested without Kafka.
type source interface {
	// Poll returns up to max records. With wait 0 it blocks until there are some; with wait > 0 it
	// returns after at most that long, possibly with none. It returns ctx's error when ctx ends.
	// Partitions cannot be taken away from this consumer until Allow is called.
	Poll(ctx context.Context, max int, wait time.Duration) ([]Record, error)
	// Commit stores the offsets after these records (one record per partition, the highest).
	Commit(ctx context.Context, recs []Record) error
	// Allow lets a pending rebalance go ahead: the batch is done and committed.
	Allow()
	Close()
}

// Consumer is the harness. Create it with New and run it once.
type Consumer struct {
	cfg   Config
	src   source
	sleep func(ctx context.Context, d time.Duration) error
	now   func() time.Time // the clock of the linger; tests replace it
	m     *Metrics
	log   *slog.Logger

	// failingSince is when the current run of failed attempts began (unix nanoseconds), 0 when the
	// last attempt succeeded.
	failingSince atomic.Int64
}

// Stalled reports whether a batch has been failing for longer than d. One handler error that can
// never succeed blocks every partition, so /healthz uses this to say so.
func (c *Consumer) Stalled(d time.Duration) bool {
	since := c.failingSince.Load()
	return since != 0 && time.Since(time.Unix(0, since)) > d
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func newConsumer(cfg Config, src source, sleep func(context.Context, time.Duration) error) (*Consumer, error) {
	switch {
	case len(cfg.Handlers) == 0:
		return nil, errors.New("consume: no handlers: committing offsets without storing the ticks would lose them")
	case cfg.MaxBatch < 1:
		return nil, errors.New("consume: MaxBatch must be at least 1")
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = 100 * time.Millisecond
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		cfg.BackoffMax = cfg.BackoffMin
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	m := cfg.Metrics
	if m == nil {
		m = NewMetrics(nil)
	}
	return &Consumer{cfg: cfg, src: src, sleep: sleep, now: time.Now, m: m, log: cfg.Logger}, nil
}

// errAbandoned says a batch was given up on during shutdown: it is not committed, so it is
// delivered again after the restart.
var errAbandoned = errors.New("batch abandoned at shutdown")

// Run consumes until ctx ends, then stops fetching, lets the batch in flight finish and commit,
// closes the client and returns nil. It returns an error only if the client or a commit failed
// for good; nothing is committed in that case that was not handled.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		c.src.Allow() // Close would wait for a rebalance that is being held back
		c.src.Close()
	}()
	for ctx.Err() == nil {
		recs, err := c.src.Poll(ctx, c.cfg.MaxBatch, 0)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("consume: poll: %w", err)
		}
		if len(recs) == 0 {
			c.src.Allow()
			continue
		}
		if recs, err = c.fill(ctx, recs); err != nil {
			c.src.Allow()
			return err
		}
		err = c.process(ctx, recs)
		c.src.Allow() // only now can a rebalance take partitions away: the batch is committed
		switch {
		case errors.Is(err, errAbandoned):
			return nil
		case err != nil:
			return err
		}
	}
	return nil
}

// fill is the batcher. The batch holds what the first poll returned; if it is smaller than MaxBatch
// the harness keeps polling until the batch is full or Linger has passed since that first poll, so
// a batch goes out at MaxBatch records or after Linger, whichever comes first. The handler is then
// called once for the whole batch and the offsets are committed after it returns, so the rows in
// the buffer and the offsets can never disagree: nothing is buffered beyond a Handle call. (The
// partitions stay held during the linger: a rebalance waits at most Linger.) On shutdown the
// records already polled are still handled and committed.
func (c *Consumer) fill(ctx context.Context, recs []Record) ([]Record, error) {
	if c.cfg.Linger <= 0 {
		return recs, nil
	}
	deadline := c.now().Add(c.cfg.Linger)
	for len(recs) < c.cfg.MaxBatch {
		wait := deadline.Sub(c.now())
		if wait <= 0 {
			break
		}
		more, err := c.src.Poll(ctx, c.cfg.MaxBatch-len(recs), wait)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			return nil, fmt.Errorf("consume: poll: %w", err)
		}
		recs = append(recs, more...)
	}
	return recs, nil
}

// processContext is the context of the batch in flight: it is not cancelled by the shutdown, only
// by the shutdown timeout after it.
func (c *Consumer) processContext(ctx context.Context) (context.Context, func()) {
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var timer atomic.Pointer[time.Timer]
	stop := context.AfterFunc(ctx, func() { timer.Store(time.AfterFunc(c.cfg.ShutdownTimeout, cancel)) })
	return base, func() {
		stop()
		cancel()
		if t := timer.Load(); t != nil {
			t.Stop()
		}
	}
}

func (c *Consumer) process(ctx context.Context, recs []Record) error {
	procCtx, done := c.processContext(ctx)
	defer done()
	c.m.Consumed.Add(float64(len(recs)))

	ticks := make([]Tick, 0, len(recs))
	var rejected []Rejected
	for _, r := range recs {
		t, err := Decode(r.Value)
		if err != nil {
			rejected = append(rejected, Rejected{Record: r, Code: CodeInvalidTick, Reason: err.Error()})
			continue
		}
		if c.cfg.Quality != nil {
			if rej := c.cfg.Quality.Check(t); rej != nil {
				rejected = append(rejected, Rejected{Record: r, Code: rej.Code, Reason: rej.Message})
				continue
			}
		}
		t.Partition, t.Offset = r.Partition, r.Offset
		ticks = append(ticks, t)
	}

	next := 0 // rejected[:next] were taken already
	if err := c.retry(ctx, procCtx, "reject", func() error {
		for ; next < len(rejected); next++ {
			if c.cfg.Rejecter == nil {
				c.log.Warn("message is not a valid tick; skipped", "partition", rejected[next].Partition,
					"offset", rejected[next].Offset, "reason", rejected[next].Reason)
			} else if err := c.cfg.Rejecter.Reject(procCtx, rejected[next]); err != nil {
				return err
			}
			c.m.Rejected.Inc()
		}
		return nil
	}); err != nil {
		return err
	}

	if len(ticks) > 0 {
		if err := c.retry(ctx, procCtx, "handle", func() error {
			for _, h := range c.cfg.Handlers {
				if err := h.Handle(procCtx, ticks); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return c.commit(ctx, procCtx, recs)
}

// retry runs fn until it succeeds, waiting longer after each failure up to a cap. It gives up
// (errAbandoned) when the shutdown has begun or the shutdown timeout has passed.
func (c *Consumer) retry(ctx, procCtx context.Context, what string, fn func() error) error {
	wait := c.cfg.BackoffMin
	for {
		err := fn()
		if err == nil {
			c.failingSince.Store(0)
			return nil
		}
		c.failingSince.CompareAndSwap(0, time.Now().UnixNano())
		c.m.HandlerErrors.Inc()
		c.log.Error("batch failed; will try again", "step", what, "error", err, "wait", wait)
		if procCtx.Err() != nil || ctx.Err() != nil {
			return errAbandoned
		}
		if err := c.sleep(ctx, wait); err != nil {
			return errAbandoned
		}
		wait = min(wait*2, c.cfg.BackoffMax)
	}
}

func (c *Consumer) commit(ctx, procCtx context.Context, recs []Record) error {
	highest := map[int32]Record{}
	for _, r := range recs {
		if cur, ok := highest[r.Partition]; !ok || r.Offset > cur.Offset {
			highest[r.Partition] = r
		}
	}
	list := make([]Record, 0, len(highest))
	for _, r := range highest {
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Partition < list[j].Partition })

	var err error
	wait := c.cfg.BackoffMin
	for attempt := 1; attempt <= 3; attempt++ {
		if err = c.src.Commit(procCtx, list); err == nil {
			c.m.Committed.Add(float64(len(recs)))
			c.m.Batches.Inc()
			c.m.LastCommit.SetToCurrentTime()
			return nil
		}
		c.log.Error("commit failed", "attempt", attempt, "error", err)
		if attempt < 3 {
			if serr := c.sleep(procCtx, wait); serr != nil { // not ctx: a shutdown must not cut this to one attempt
				break
			}
			wait = min(wait*2, c.cfg.BackoffMax)
		}
	}
	return fmt.Errorf("consume: commit offsets: %w", err)
}
