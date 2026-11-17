package publish

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The slot of a failed record is freed only after the failure is recorded: a Publish that was
// waiting for that slot must not slip a record past the failure. The window is narrow, so the
// test tries it many times (and runs under -race).
func TestAPublishWaitingForASlotSeesTheFailureThatFreedIt(t *testing.T) {
	for i := 0; i < 300; i++ {
		s := &fakeSink{}
		p := newProducer(t, s, 1)
		if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		res := make(chan error, 1)
		go func() { close(started); res <- p.Publish(context.Background(), tk("BTCUSDT", 2)) }()
		<-started
		s.complete(errors.New("broker said no"))
		if err := <-res; !errors.Is(err, ErrDelivery) {
			t.Fatalf("round %d: got %v, want ErrDelivery", i, err)
		}
		if s.count() != 1 {
			t.Fatalf("round %d: a record was handed over after the failed one", i)
		}
	}
}

func TestAPanickingSinkDoesNotLeakTheSlot(t *testing.T) {
	p := newProducer(t, &panicSink{}, 1)
	func() {
		defer func() { _ = recover() }()
		_ = p.Publish(context.Background(), tk("BTCUSDT", 1))
	}()
	if d := p.Stats().QueueDepth; d != 0 {
		t.Fatalf("depth %d after a panic in the sink", d)
	}
}

type panicSink struct{ fakeSink }

func (*panicSink) Produce(context.Context, Record, func(error)) { panic("sink bug") }

func TestADoubleDoneFromTheSinkIsIgnored(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 2)
	for i := int64(1); i <= 2; i++ {
		if err := p.Publish(context.Background(), tk("BTCUSDT", i)); err != nil {
			t.Fatal(err)
		}
	}
	d := s.dones[0]
	d(nil)
	d(nil) // would free the second record's slot
	if st := p.Stats(); st.QueueDepth != 1 || st.Published != 1 {
		t.Fatalf("stats %+v", st)
	}
}

type failFlushSink struct{ *fakeSink }

func (f *failFlushSink) Flush(ctx context.Context) error { return ctx.Err() }

func TestCloseClosesTheSinkEvenIfTheFlushFailsAndFlushAfterCloseIsErrClosed(t *testing.T) {
	s := &fakeSink{}
	fs := &failFlushSink{fakeSink: s}
	p := newProducer(t, fs, 4)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Close(ctx); err == nil {
		t.Fatal("Close reported nothing although its flush failed")
	}
	if s.closed != 1 {
		t.Fatal("the sink was not closed")
	}
	if err := p.Flush(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

// Publish, Stats and Close from different goroutines, under -race: nothing is handed to the
// sink after it was closed.
func TestPublishRacingCloseNeverReachesAClosedSink(t *testing.T) {
	for round := 0; round < 200; round++ {
		s := &lateSink{}
		p := newProducer(t, s, 8)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := int64(1); i <= 50; i++ {
				if err := p.Publish(context.Background(), tk("BTCUSDT", i)); err != nil {
					return
				}
				_ = p.Stats()
			}
		}()
		go func() {
			defer wg.Done()
			_ = p.Close(context.Background())
		}()
		wg.Wait()
		if s.afterClose.Load() {
			t.Fatalf("round %d: a record reached the sink after Close", round)
		}
	}
}

type lateSink struct {
	closed     atomic.Bool
	afterClose atomic.Bool
}

func (l *lateSink) Produce(_ context.Context, _ Record, done func(error)) {
	if l.closed.Load() {
		l.afterClose.Store(true)
	}
	done(nil)
}
func (l *lateSink) Flush(context.Context) error { return nil }
func (l *lateSink) Close()                      { l.closed.Store(true) }

// A broker that cannot be reached must end in a delivery failure after the timeout, not in an
// endless wait: the real client, a dead address, a short timeout.
func TestKafkaSinkAgainstADeadBrokerFailsAfterTheDeliveryTimeout(t *testing.T) {
	sink, err := NewKafkaSink(Config{Brokers: []string{"127.0.0.1:1"}, Topic: "ticks", QueueSize: 4, DeliveryTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	p := newProducer(t, sink, 4)
	defer func() { _ = p.Close(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.Publish(ctx, tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(ctx); !errors.Is(err, ErrDelivery) {
		t.Fatalf("Flush returned %v, want ErrDelivery after the timeout", err)
	}
	if err := p.Publish(ctx, tk("BTCUSDT", 2)); !errors.Is(err, ErrDelivery) {
		t.Fatalf("a later Publish returned %v", err)
	}
	if st := p.Stats(); st.Failed != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestDeliveryTimeoutFromEnv(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("PRODUCER_QUEUE_SIZE", "")
	t.Setenv("PRODUCER_DELIVERY_TIMEOUT", "")
	if c, err := ConfigFromEnv(); err != nil || c.DeliveryTimeout != 60*time.Second {
		t.Fatalf("default: %+v %v", c, err)
	}
	t.Setenv("PRODUCER_DELIVERY_TIMEOUT", "5s")
	if c, err := ConfigFromEnv(); err != nil || c.DeliveryTimeout != 5*time.Second {
		t.Fatalf("%+v %v", c, err)
	}
	for _, bad := range []string{"0", "10", "500ms", "-1s", "soon"} {
		t.Setenv("PRODUCER_DELIVERY_TIMEOUT", bad)
		if _, err := ConfigFromEnv(); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
