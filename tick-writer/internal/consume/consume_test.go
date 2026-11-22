package consume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSource plays a script of polls and records the order of everything the harness does.
type fakeSource struct {
	mu         sync.Mutex
	polls      [][]Record
	events     []string
	commits    [][]Record
	failCommit error
	clock      *fakeClock
}

func (f *fakeSource) log(e string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, e)
}

func (f *fakeSource) Poll(ctx context.Context, max int, wait time.Duration) ([]Record, error) {
	if wait > 0 && f.clock != nil { // a timed poll: it ends when the fake clock says so
		f.mu.Lock()
		queued := len(f.polls) > 0
		f.mu.Unlock()
		if !queued {
			f.log("timed-poll")
			select {
			case <-f.clock.After(wait):
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	f.mu.Lock()
	if len(f.polls) > 0 {
		r := f.polls[0]
		f.polls = f.polls[1:]
		f.mu.Unlock()
		f.log("poll")
		return r, nil
	}
	f.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

func (f *fakeSource) Commit(_ context.Context, recs []Record) error {
	f.log("commit")
	if f.failCommit != nil {
		return f.failCommit
	}
	f.mu.Lock()
	f.commits = append(f.commits, recs)
	f.mu.Unlock()
	return nil
}
func (f *fakeSource) Allow() { f.log("allow") }
func (f *fakeSource) Close() { f.log("close") }
func (f *fakeSource) trail() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.events, ",")
}

func rec(partition int32, offset int64, seq int64) Record {
	v := event(fmt.Sprintf(`{"symbol":"BTCUSDT","tsUs":%d,"seq":%d,"price":"1.00000000","qty":"1.00000000","side":"buy","datasetId":"d"}`, 1000+seq, seq))
	return Record{Topic: "ticks", Partition: partition, Offset: offset, Value: v}
}

type handlerFunc func(ctx context.Context, batch []Tick) error

func (h handlerFunc) Handle(ctx context.Context, batch []Tick) error { return h(ctx, batch) }

type rejectFunc func(ctx context.Context, r Rejected) error

func (r rejectFunc) Reject(ctx context.Context, x Rejected) error { return r(ctx, x) }

func newTestConsumer(t *testing.T, src *fakeSource, rej Rejecter, handlers ...Handler) (*Consumer, *[]time.Duration) {
	t.Helper()
	var sleeps []time.Duration
	c, err := newConsumer(Config{
		MaxBatch: 100, Handlers: handlers, Rejecter: rej,
		BackoffMin: 100 * time.Millisecond, BackoffMax: time.Second, ShutdownTimeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, src, func(ctx context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, &sleeps
}

// run starts the harness and stops it (a graceful shutdown) when done() says so.
func run(t *testing.T, c *Consumer, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx) }()
	deadline := time.After(10 * time.Second)
	for !done() {
		select {
		case err := <-errc:
			t.Fatalf("Run ended early: %v", err)
		case <-deadline:
			t.Fatal("timed out")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	if err := <-errc; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestNothingIsCommittedBeforeTheHandlerReturns(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 5, 1), rec(0, 6, 2)}}}
	var seenCommitsInHandler int
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(_ context.Context, b []Tick) error {
		src.mu.Lock()
		seenCommitsInHandler = len(src.commits)
		src.mu.Unlock()
		if len(b) != 2 {
			t.Errorf("batch of %d", len(b))
		}
		return nil
	}))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if seenCommitsInHandler != 0 {
		t.Fatal("an offset was committed while the handler was still running")
	}
	if got := src.trail(); !strings.HasPrefix(got, "poll,commit,allow") {
		t.Fatalf("order %q; want poll, commit, then allow the rebalance", got)
	}
}

func TestOnlyTheHighestOffsetOfEachPartitionIsCommitted(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 5, 1), rec(1, 9, 2), rec(0, 6, 3), rec(1, 10, 4), rec(0, 7, 5)}}}
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error { return nil }))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	got := map[int32]int64{}
	for _, r := range src.commits[0] {
		got[r.Partition] = r.Offset
	}
	if !reflect.DeepEqual(got, map[int32]int64{0: 7, 1: 10}) || len(src.commits[0]) != 2 {
		t.Fatalf("committed %+v", src.commits[0])
	}
}

func TestAFailingHandlerGetsTheSameBatchAgainAndNothingIsCommittedUntilItSucceeds(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1), rec(0, 1, 2)}}}
	var batches [][]Tick
	var commitsAtFailure []int
	c, sleeps := newTestConsumer(t, src, nil, handlerFunc(func(_ context.Context, b []Tick) error {
		batches = append(batches, append([]Tick(nil), b...))
		src.mu.Lock()
		commitsAtFailure = append(commitsAtFailure, len(src.commits))
		src.mu.Unlock()
		if len(batches) < 4 {
			return errors.New("database is down")
		}
		return nil
	}))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if len(batches) != 4 {
		t.Fatalf("%d attempts; want 4", len(batches))
	}
	for i := 1; i < len(batches); i++ {
		if !reflect.DeepEqual(batches[0], batches[i]) {
			t.Fatalf("attempt %d got another batch", i)
		}
	}
	for _, n := range commitsAtFailure {
		if n != 0 {
			t.Fatal("committed during a failed attempt")
		}
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	if !reflect.DeepEqual(*sleeps, want) {
		t.Fatalf("backoff %v; want %v", *sleeps, want)
	}
}

func TestBackoffIsCapped(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	n := 0
	c, sleeps := newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error {
		n++
		if n < 8 {
			return errors.New("no")
		}
		return nil
	}))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	for _, d := range *sleeps {
		if d > time.Second {
			t.Fatalf("backoff %v above the cap", d)
		}
	}
}

func TestEveryHandlerMustSucceedBeforeTheCommit(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	var first, second int
	c, _ := newTestConsumer(t, src, nil,
		handlerFunc(func(context.Context, []Tick) error { first++; return nil }),
		handlerFunc(func(context.Context, []Tick) error {
			second++
			if second < 3 {
				return errors.New("redis is down")
			}
			return nil
		}))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if first != 3 || second != 3 {
		t.Fatalf("handlers ran %d and %d times; want 3 and 3 (handlers must be idempotent)", first, second)
	}
}

func TestMessagesThatAreNotTicksGoToTheRejecterAndAreSkippedAndCommitted(t *testing.T) {
	bad := Record{Topic: "ticks", Partition: 0, Offset: 1, Key: []byte("k"), Value: []byte("garbage")}
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1), bad, rec(0, 2, 3)}, {{Topic: "ticks", Partition: 0, Offset: 3, Value: []byte("{}")}}}}
	var handled [][]int64
	var rejected []Rejected
	c, _ := newTestConsumer(t, src,
		rejectFunc(func(_ context.Context, r Rejected) error { rejected = append(rejected, r); return nil }),
		handlerFunc(func(_ context.Context, b []Tick) error {
			var seqs []int64
			for _, k := range b {
				seqs = append(seqs, k.Seq)
			}
			handled = append(handled, seqs)
			return nil
		}))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 2 })
	if !reflect.DeepEqual(handled, [][]int64{{1, 3}}) {
		t.Fatalf("handled %v; want only the valid ticks, and no call for a batch with none", handled)
	}
	if len(rejected) != 2 || rejected[0].Offset != 1 || string(rejected[0].Value) != "garbage" || string(rejected[0].Key) != "k" || rejected[0].Reason == "" {
		t.Fatalf("rejected %+v", rejected)
	}
	if src.commits[0][0].Offset != 2 || src.commits[1][0].Offset != 3 {
		t.Fatalf("commits %+v; a skipped message is committed with its batch", src.commits)
	}
}

func TestWithoutARejecterBadMessagesAreCountedAndSkipped(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{{Topic: "ticks", Offset: 0, Value: []byte("x")}}}}
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error { t.Error("called"); return nil }))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
}

func TestAFailingRejecterBlocksTheCommitToo(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{{Topic: "ticks", Offset: 0, Value: []byte("x")}}}}
	calls := 0
	c, _ := newTestConsumer(t, src, rejectFunc(func(context.Context, Rejected) error {
		calls++
		if calls < 3 {
			return errors.New("dlq down")
		}
		return nil
	}), handlerFunc(func(context.Context, []Tick) error { return nil }))
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if calls != 3 {
		t.Fatalf("%d calls", calls)
	}
}

func TestShutdownWhileRetryingDoesNotCommit(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	attempts := make(chan struct{}, 100)
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error {
		select { // never block: the fake sleep returns at once, so this loop spins
		case attempts <- struct{}{}:
		default:
		}
		return errors.New("always failing")
	}))
	run(t, c, func() bool { return len(attempts) >= 2 })
	if len(src.commits) != 0 {
		t.Fatal("a batch that never succeeded was committed on shutdown")
	}
	if !strings.HasSuffix(src.trail(), "close") {
		t.Fatalf("trail %q; the client must be closed at the end", src.trail())
	}
}

func TestShutdownLetsTheBatchInFlightFinishAndCommit(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1), rec(0, 1, 2)}}}
	started, release := make(chan struct{}), make(chan struct{})
	var ctxErrInHandler error
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(ctx context.Context, b []Tick) error {
		close(started)
		<-release
		ctxErrInHandler = ctx.Err()
		return nil
	}))
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx) }()
	<-started
	cancel() // SIGTERM while the batch is being handled
	close(release)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if ctxErrInHandler != nil {
		t.Fatalf("the handler's context was cancelled by the shutdown: %v", ctxErrInHandler)
	}
	if len(src.commits) != 1 || src.commits[0][0].Offset != 1 {
		t.Fatalf("commits %+v; the in-flight batch must be committed", src.commits)
	}
}

func TestAHandlerThatNeverReturnsIsGivenUpOnAfterTheShutdownTimeout(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	started := make(chan struct{})
	c, err := newConsumer(Config{
		MaxBatch: 10, ShutdownTimeout: 50 * time.Millisecond, BackoffMin: time.Millisecond, BackoffMax: time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handlers: []Handler{handlerFunc(func(ctx context.Context, _ []Tick) error {
			close(started)
			<-ctx.Done() // only the shutdown timeout can end this
			return ctx.Err()
		})},
	}, src, sleepContext)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx) }()
	<-started
	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if len(src.commits) != 0 {
		t.Fatal("committed a batch whose handler did not finish")
	}
}

func TestACommitThatKeepsFailingEndsRunWithAnError(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}, failCommit: errors.New("group coordinator gone")}
	c, _ := newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error { return nil }))
	err := c.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "commit") {
		t.Fatalf("err %v", err)
	}
}

func TestConfigIsChecked(t *testing.T) {
	if _, err := newConsumer(Config{MaxBatch: 10}, &fakeSource{}, sleepContext); err == nil {
		t.Fatal("no handlers was accepted")
	}
	if _, err := newConsumer(Config{Handlers: []Handler{handlerFunc(nil)}}, &fakeSource{}, sleepContext); err == nil {
		t.Fatal("a zero batch size was accepted")
	}
}

func TestStalledSaysSoWhileABatchKeepsFailingAndClearsOnSuccess(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	attempts := 0
	var stalledWhileFailing bool
	var c *Consumer
	c, _ = newTestConsumer(t, src, nil, handlerFunc(func(context.Context, []Tick) error {
		attempts++
		if attempts < 3 {
			return errors.New("refused")
		}
		stalledWhileFailing = c.Stalled(-time.Second) // negative: coarse clocks make "a moment" zero
		return nil
	}))
	if c.Stalled(time.Nanosecond) {
		t.Fatal("stalled before anything failed")
	}
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if !stalledWhileFailing {
		t.Fatal("not stalled during the third attempt, after two failures")
	}
	if c.Stalled(time.Nanosecond) {
		t.Fatal("still stalled after the batch succeeded")
	}
}

// fakeClock only moves when a test says so.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
}

type waiter struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_000_000, 0)} }

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, waiter{c.now.Add(d), ch})
	return ch
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(c.now) {
			w.ch <- c.now
		} else {
			kept = append(kept, w)
		}
	}
	c.waiters = kept
}

func many(n int, partition int32) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = rec(partition, int64(i), int64(i+1))
	}
	return out
}

func lingerConsumer(t *testing.T, src *fakeSource, clock *fakeClock, handled chan int) *Consumer {
	t.Helper()
	src.clock = clock
	c, err := newConsumer(Config{
		MaxBatch: 5000, Linger: 200 * time.Millisecond,
		Handlers: []Handler{handlerFunc(func(_ context.Context, b []Tick) error { handled <- len(b); return nil })},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, src, sleepContext)
	if err != nil {
		t.Fatal(err)
	}
	c.now = clock.Now
	return c
}

func TestABatchBelowTheLimitWaitsForTheLingerAndThenGoesOut(t *testing.T) {
	clock := newFakeClock()
	src := &fakeSource{polls: [][]Record{many(4999, 0)}}
	handled := make(chan int, 10)
	c := lingerConsumer(t, src, clock, handled)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	eventually(t, func() bool { return strings.Contains(src.trail(), "timed-poll") }) // the harness is lingering
	clock.Advance(199 * time.Millisecond)
	select {
	case n := <-handled:
		t.Fatalf("flushed %d rows after 199 ms; the linger is 200 ms", n)
	case <-time.After(50 * time.Millisecond):
	}
	clock.Advance(time.Millisecond)
	select {
	case n := <-handled:
		if n != 4999 {
			t.Fatalf("flushed %d rows; want 4999", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no flush at 200 ms")
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run: %v", err)
	}
}

func TestAFullBatchGoesOutAtOnceWithoutWaiting(t *testing.T) {
	clock := newFakeClock()
	src := &fakeSource{polls: [][]Record{many(5000, 0)}}
	handled := make(chan int, 10)
	c := lingerConsumer(t, src, clock, handled)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()
	select {
	case n := <-handled:
		if n != 5000 {
			t.Fatalf("flushed %d", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("5,000 rows did not flush at once")
	}
	if strings.Contains(src.trail(), "timed-poll") {
		t.Fatal("the harness waited for the linger with a full batch")
	}
}

func TestRecordsThatArriveDuringTheLingerJoinTheBatch(t *testing.T) {
	clock := newFakeClock()
	src := &fakeSource{polls: [][]Record{many(100, 0), many(50, 1)}}
	handled := make(chan int, 10)
	c := lingerConsumer(t, src, clock, handled)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()
	eventually(t, func() bool { return strings.Contains(src.trail(), "timed-poll") })
	clock.Advance(200 * time.Millisecond)
	if n := <-handled; n != 150 {
		t.Fatalf("flushed %d; want the 100 and the 50 together", n)
	}
}

func TestNothingIsFlushedWhenNothingIsBuffered(t *testing.T) {
	clock := newFakeClock()
	src := &fakeSource{}
	handled := make(chan int, 10)
	c := lingerConsumer(t, src, clock, handled)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = c.Run(ctx) }()
	clock.Advance(time.Hour) // the first poll has no timer: an empty topic never flushes
	select {
	case n := <-handled:
		t.Fatalf("flushed %d rows from nothing", n)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}
