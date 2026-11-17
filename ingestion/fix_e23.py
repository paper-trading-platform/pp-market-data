def edit(p, pairs):
    s = open(p, encoding="utf-8", newline="").read()
    for a, b in pairs:
        assert a in s, (p, a[:70])
        s = s.replace(a, b, 1)
    open(p, "w", encoding="utf-8", newline="").write(s)


edit("internal/publish/encode.go", [
    ("""	case t.TsUs < 0:
		return nil, fmt.Errorf("publish: %s seq %d: negative ts_us", t.Symbol, t.Seq)""",
     """	case t.TsUs < 0 || t.TsUs > maxTsUs:
		return nil, fmt.Errorf("publish: %s seq %d: ts_us %d is outside 1970 to 9999", t.Symbol, t.Seq, t.TsUs)"""),
    ("""var symbolRe = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)""",
     """// maxTsUs is 9999-12-31T23:59:59.999999Z: past it occurredAt would not be an RFC 3339 year.
const maxTsUs = 253402300799999999

var symbolRe = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)"""),
    ("""// namespace is the UUID namespace of tick event ids. It is fixed forever: changing it changes
// every event id of every replay.
var namespace = [16]byte{0x6f, 0x3d, 0x1c, 0x1e, 0x8a, 0x54, 0x4b, 0x52, 0x9c, 0x0e, 0x5d, 0x1a, 0x7b, 0x3e, 0x2f, 0x90}""",
     """// namespace is the UUID namespace of tick event ids (6f3d1c1e-8a54-4b52-9c0e-5d1a7b3e2f90). It is
// fixed forever: changing it changes every event id of every replay.
func namespace() [16]byte {
	return [16]byte{0x6f, 0x3d, 0x1c, 0x1e, 0x8a, 0x54, 0x4b, 0x52, 0x9c, 0x0e, 0x5d, 0x1a, 0x7b, 0x3e, 0x2f, 0x90}
}"""),
    ("	h.Write(namespace[:])", "	ns := namespace()\n	h.Write(ns[:])"),
])

edit("internal/publish/encode_test.go", [
    ("""		"symbol newline":  func(t *reader.Tick) { t.Symbol = "AB\\n" },""",
     """		"symbol newline":  func(t *reader.Tick) { t.Symbol = "AB\\n" },
		"year 10000":      func(t *reader.Tick) { t.TsUs = 253402300800000000 },
		"huge ts":         func(t *reader.Tick) { t.TsUs = 9223372036854775807 },"""),
])

edit("internal/publish/producer_test.go", [
    # a started signal before the negative check
    ("""	third := make(chan error, 1)
	go func() { third <- p.Publish(ctx, tk("BTCUSDT", 3)) }()
	select {""", """	third := make(chan error, 1)
	started := make(chan struct{})
	go func() { close(started); third <- p.Publish(ctx, tk("BTCUSDT", 3)) }()
	<-started
	select {"""),
])

s = open("internal/publish/producer_test.go", encoding="utf-8", newline="").read()
s += '''
// The slot of a failed record is freed only after the failure is recorded: a Publish that was
// waiting for that slot must not slip a record past the failure.
func TestAPublishWaitingForASlotSeesTheFailureThatFreedIt(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 1)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ { // the window is narrow: try often (and under -race)
		s2 := &fakeSink{}
		p2 := newProducer(t, s2, 1)
		if err := p2.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		res := make(chan error, 1)
		go func() { close(started); res <- p2.Publish(context.Background(), tk("BTCUSDT", 2)) }()
		<-started
		s2.complete(errors.New("broker said no"))
		if err := <-res; err != nil && !errors.Is(err, ErrDelivery) {
			t.Fatalf("got %v", err)
		}
		if s2.count() != 1 {
			t.Fatalf("round %d: a record was handed over after the failed one", i)
		}
	}
}

func TestAPanickingSinkDoesNotLeakTheSlot(t *testing.T) {
	p := newProducer(t, panicSink{}, 1)
	func() {
		defer func() { _ = recover() }()
		_ = p.Publish(context.Background(), tk("BTCUSDT", 1))
	}()
	if d := p.Stats().QueueDepth; d != 0 {
		t.Fatalf("depth %d after a panic in the sink", d)
	}
}

type panicSink struct{ fakeSink }

func (panicSink) Produce(context.Context, Record, func(error)) { panic("sink bug") }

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

func TestFlushAfterCloseIsErrClosedAndCloseClosesTheSinkEvenIfFlushFails(t *testing.T) {
	s := &fakeSink{}
	p := newProducer(t, s, 4)
	if err := p.Publish(context.Background(), tk("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fs := &failFlushSink{fakeSink: s}
	p.sink = fs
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

type failFlushSink struct{ *fakeSink }

func (f *failFlushSink) Flush(ctx context.Context) error { return ctx.Err() }

// Publish, acknowledgements, Stats and Close from different goroutines, under -race: nothing is
// handed to the sink after it was closed, and the counts add up.
func TestPublishRacingCloseNeverReachesAClosedSink(t *testing.T) {
	for round := 0; round < 100; round++ {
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
'''
s = s.replace('	"sync"\n	"testing"', '	"sync"\n	"sync/atomic"\n	"testing"', 1)
open("internal/publish/producer_test.go", "w", encoding="utf-8", newline="").write(s)

edit("internal/publish/integration_test.go", [
    ("""		fetches := cons.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("after %d records: %v", got, err)
		}""", """		fetches := cons.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			if ctx.Err() == nil && got == 0 {
				continue // the topic's metadata may still be on its way right after CreateTopic
			}
			t.Fatalf("after %d records: %v", got, err)
		}"""),
])
