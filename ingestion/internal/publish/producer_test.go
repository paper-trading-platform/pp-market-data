package publish

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// fakeSink records what it is given and completes records only when the test says so.
type fakeSink struct {
	mu      sync.Mutex
	records []Record
	dones   []func(error)
	flushed int
	closed  int
	auto    bool // complete every record at once, successfully
}

func (f *fakeSink) Produce(_ context.Context, r Record, done func(error)) {
	f.mu.Lock()
	f.records = append(f.records, r)
	auto := f.auto
	if !auto {
		f.dones = append(f.dones, done)
	}
	f.mu.Unlock()
	if auto {
		done(nil)
	}
}

func (f *fakeSink) Flush(context.Context) error { f.mu.Lock(); f.flushed++; f.mu.Unlock(); return nil }
func (f *fakeSink) Close()                      { f.mu.Lock(); f.closed++; f.mu.Unlock() }

func (f *fakeSink) count() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.records) }

// complete finishes the oldest unfinished record.
func (f *fakeSink) complete(err error) {
	f.mu.Lock()
	d := f.dones[0]
	f.dones = f.dones[1:]
	f.mu.Unlock()
	d(err)
}

func tk(sym string, seq int64) reader.Tick {
	return reader.Tick{Symbol: sym, TsUs: 1767312000000000 + seq, Seq: seq, Price: 100000000, Qty: 100000000, Side: reader.SideBuy}
}

func newProducer(t *testing.T, sink Sink, queue int) *Producer {
	t.Helper()
	p, err := New(sink, Options{DatasetID: "ds", QueueSize: queue})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPublishEncodesKeysBySymbolAndKeepsOrder(t *testing.T) {
	s := &fakeSink{auto: true}
	p := newProducer(t, s, 10)
	for i, sym := range []string{"BTCUSDT", "ETHUSDT", "BTCUSDT"} {
		if err := p.Publish(context.Background(), tk(sym, int64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if s.count() != 3 {
		t.Fatalf("%d records", s.count())
	}
	for i, sym := range []string{"BTCUSDT", "ETHUSDT", "BTCUSDT"} {
		if string(s.records[i].Key) != sym {
			t.Errorf("record %d key %q, want %q", i, s.records[i].Key, sym)
		}
		want, _ := Encode(tk(sym, int64(i+1)), "ds")
		if string(s.records[i].Value) != string(want) {
			t.Errorf("record %d value differs from Encode", i)
		}
	}
	if st := p.Stats(); st.Published != 3 || st.Failed != 0 || st.QueueDepth != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// A full queue blocks Publish until a record is acknowledged: nothing is dropped, nothing is
// handed to the sink early, and the order is kept.
func TestFullQueueBlocksPublishUntilSpaceFreesAndDropsNothing(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 2)
	ctx := context.Background()
	for i := int64(1); i <= 2; i++ {
		if err := p.Publish(ctx, tk("BTCUSDT", i)); err != nil {
			t.Fatal(err)
		}
	}
	if st := p.Stats(); st.QueueDepth != 2 {
		t.Fatalf("depth %d, want 2", st.QueueDepth)
	}
	third := make(chan error, 1)
	started := make(chan struct{})
	go func() { close(started); third <- p.Publish(ctx, tk("BTCUSDT", 3)) }()
	<-started
	select {
	case err := <-third:
		t.Fatalf("Publish on a full queue returned (%v) instead of blocking", err)
	case <-time.After(100 * time.Millisecond): // a negative check: nothing to wait for but silence
	}
	if s.count() != 2 {
		t.Fatalf("the sink holds %d records, want 2 while the queue is full", s.count())
	}
	s.complete(nil) // one acknowledged: space for the third
	if err := <-third; err != nil {
		t.Fatal(err)
	}
	if s.count() != 3 {
		t.Fatalf("the sink holds %d records, want 3", s.count())
	}
	for i := 0; i < 2; i++ {
		s.complete(nil)
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for i, r := range s.records {
		want, _ := Encode(tk("BTCUSDT", int64(i+1)), "ds")
		if string(r.Value) != string(want) {
			t.Fatalf("record %d out of order or changed", i)
		}
	}
	if st := p.Stats(); st.Published != 3 || st.QueueDepth != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestPublishBlockedOnAFullQueueReturnsWhenItsContextIsCancelled(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 1)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- p.Publish(ctx, tk("BTCUSDT", 2)) }()
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if s.count() != 1 {
		t.Fatalf("a cancelled Publish handed a record to the sink (%d)", s.count())
	}
}

// The context of one Publish does not govern the record after it was queued.
func TestCancellingAPublishContextAfterwardsDoesNotCancelTheRecord(t *testing.T) {
	var seen context.Context
	s := &ctxSink{fakeSink: fakeSink{auto: true}, got: func(c context.Context) { seen = c }}
	p := newProducer(t, s, 4)
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.Publish(ctx, tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if seen.Err() != nil {
		t.Fatal("the record's context was the caller's, and it is cancelled")
	}
}

type ctxSink struct {
	fakeSink
	got func(context.Context)
}

func (c *ctxSink) Produce(ctx context.Context, r Record, done func(error)) {
	c.got(ctx)
	c.fakeSink.Produce(ctx, r, done)
}

func TestADeliveryFailureIsCountedAndStopsFurtherPublishes(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 4)
	ctx := context.Background()
	for i := int64(1); i <= 2; i++ {
		if err := p.Publish(ctx, tk("BTCUSDT", i)); err != nil {
			t.Fatal(err)
		}
	}
	boom := errors.New("broker said no")
	s.complete(boom)
	st := p.Stats()
	if st.Failed != 1 || st.QueueDepth != 1 {
		t.Fatalf("stats %+v", st)
	}
	err := p.Publish(ctx, tk("BTCUSDT", 3))
	if !errors.Is(err, ErrDelivery) || !errors.Is(err, boom) {
		t.Fatalf("got %v, want ErrDelivery wrapping the cause", err)
	}
	if s.count() != 2 {
		t.Fatal("a record was sent after a failure: per-symbol order would have a hole")
	}
	if err := p.Flush(ctx); !errors.Is(err, ErrDelivery) {
		t.Fatalf("Flush after a failure: %v", err)
	}
}

func TestBadTickIsRefusedBeforeItTakesASlot(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 1)
	bad := tk("btc", 1)
	if err := p.Publish(context.Background(), bad); err == nil {
		t.Fatal("an invalid tick was accepted")
	}
	if p.Stats().QueueDepth != 0 || s.count() != 0 {
		t.Fatal("a refused tick left a trace")
	}
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatalf("the slot was lost: %v", err)
	}
}

func TestFlushWaitsForTheSinkAndCloseIsIdempotent(t *testing.T) {
	s := &fakeSink{auto: true}
	p := newProducer(t, s, 4)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(context.Background()); err != nil || s.flushed != 1 {
		t.Fatalf("flush: %v, sink flushed %d", err, s.flushed)
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.closed != 1 {
		t.Fatalf("the sink was closed %d times", s.closed)
	}
	if err := p.Publish(context.Background(), tk("BTCUSDT", 2)); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestCloseWakesAPublishBlockedOnAFullQueue(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 1)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { res <- p.Publish(context.Background(), tk("BTCUSDT", 2)) }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // do not wait for the unacknowledged record
	_ = p.Close(ctx)
	if err := <-res; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestNewChecksItsOptions(t *testing.T) {
	s := &fakeSink{}
	for name, o := range map[string]Options{
		"no dataset": {QueueSize: 1}, "zero queue": {DatasetID: "d"}, "negative queue": {DatasetID: "d", QueueSize: -1},
	} {
		if _, err := New(s, o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New(nil, Options{DatasetID: "d", QueueSize: 1}); err == nil {
		t.Error("nil sink accepted")
	}
}

func TestConfigFromEnv(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("KAFKA_TOPIC_TICKS", "")
	t.Setenv("PRODUCER_QUEUE_SIZE", "")
	c, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Brokers) != 1 || c.Brokers[0] != "localhost:29092" || c.Topic != "ticks" || c.QueueSize != 10000 {
		t.Fatalf("defaults: %+v", c)
	}
	t.Setenv("KAFKA_BROKERS", "a:1, b:2")
	t.Setenv("KAFKA_TOPIC_TICKS", "ticks-test")
	t.Setenv("PRODUCER_QUEUE_SIZE", "5")
	c, err = ConfigFromEnv()
	if err != nil || len(c.Brokers) != 2 || c.Brokers[1] != "b:2" || c.Topic != "ticks-test" || c.QueueSize != 5 {
		t.Fatalf("%+v %v", c, err)
	}
	for _, bad := range []string{"0", "-3", "x", "1.5"} {
		t.Setenv("PRODUCER_QUEUE_SIZE", bad)
		if _, err := ConfigFromEnv(); err == nil {
			t.Errorf("queue size %q accepted", bad)
		}
	}
	t.Setenv("PRODUCER_QUEUE_SIZE", "5")
	t.Setenv("KAFKA_BROKERS", " , ")
	if _, err := ConfigFromEnv(); err == nil {
		t.Error("empty broker list accepted")
	}
}
