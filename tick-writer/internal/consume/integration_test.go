//go:build integration

package consume

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Run with the dev stack up (`make up` in deploy/): go test -tags integration ./internal/consume/
// KAFKA_BROKERS overrides localhost:29092. Every test makes its own topic and group.

func brokers() []string {
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"localhost:29092"}
}

func newTopic(t *testing.T, partitions int32) string {
	t.Helper()
	topic := fmt.Sprintf("e3-2-%d", time.Now().UnixNano())
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers()...))
	if err != nil {
		t.Fatal(err)
	}
	adm := kadm.NewClient(cl)
	if _, err := adm.CreateTopic(context.Background(), partitions, 1, nil, topic); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adm.DeleteTopics(context.Background(), topic)
		cl.Close()
	})
	return topic
}

func produce(t *testing.T, topic string, n int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	for i := 1; i <= n; i++ {
		sym := fmt.Sprintf("SYM%d", i%7)
		v := event(fmt.Sprintf(`{"symbol":"%s","tsUs":%d,"seq":%d,"price":"1.00000000","qty":"1.00000000","side":"buy","datasetId":"it"}`, sym, 1000+i, i))
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(sym), Value: v})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

type collector struct {
	mu   sync.Mutex
	seen map[int64]int // seq -> times handled
}

func newCollector() *collector { return &collector{seen: map[int64]int{}} }

func (c *collector) add(batch []Tick) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range batch {
		c.seen[k.Seq]++
	}
}

func (c *collector) distinct() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.seen) }
func (c *collector) times(seq int64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen[seq]
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// testLogger is quiet unless TW_TEST_LOG is set.
func testLogger() *slog.Logger {
	if os.Getenv("TW_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func consumer(t *testing.T, topic, group string, h Handler) *Consumer {
	t.Helper()
	c, err := New(Config{
		Brokers: brokers(), Group: group, Topic: topic, Handlers: []Handler{h},
		MaxBatch: 10, BackoffMin: 50 * time.Millisecond, BackoffMax: 200 * time.Millisecond, ShutdownTimeout: 10 * time.Second,
		Logger: testLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// start runs c in the background; stop() is a graceful shutdown and returns Run's result, and done
// is closed when Run has returned.
func start(t *testing.T, c *Consumer) (stop func() error, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	var res error
	go func() {
		res = c.Run(ctx)
		close(finished)
	}()
	stop = func() error {
		cancel()
		<-finished
		return res
	}
	t.Cleanup(func() { _ = stop() })
	return stop, finished
}

func TestCommitAfterProcess(t *testing.T) {
	topic := newTopic(t, 1)
	group := topic + "-g"
	produce(t, topic, 20)

	// Consumer 1 receives the first batch and "crashes" before its handler returns: the client is
	// closed with nothing committed.
	var received []int64
	var c1 *Consumer
	crashed := make(chan struct{})
	c1 = consumer(t, topic, group, handlerFunc(func(_ context.Context, b []Tick) error {
		for _, k := range b {
			received = append(received, k.Seq)
		}
		c1.Kill()
		close(crashed)
		return nil // too late: the client is gone, the commit cannot happen
	}))
	_, done := start(t, c1)
	select {
	case <-crashed:
	case <-time.After(30 * time.Second):
		t.Fatal("consumer 1 never got a batch")
	}
	<-done // Run ends with an error: the commit failed. That is the point.
	if len(received) == 0 {
		t.Fatal("nothing received")
	}

	// Consumer 2, same group: everything arrives, the first batch again included.
	got := newCollector()
	c2 := consumer(t, topic, group, handlerFunc(func(_ context.Context, b []Tick) error { got.add(b); return nil }))
	stop, _ := start(t, c2)
	waitFor(t, "all 20 messages on the second consumer", 120*time.Second, func() bool { return got.distinct() == 20 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	for _, seq := range received {
		if got.times(seq) == 0 {
			t.Fatalf("message %d, received by the crashed consumer, was not delivered again", seq)
		}
	}
}

func TestRebalanceFlushes(t *testing.T) {
	topic := newTopic(t, 6)
	group := topic + "-g"
	produce(t, topic, 120)

	got := newCollector()
	var firstBatch []Tick
	inFlight, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	a := consumer(t, topic, group, handlerFunc(func(_ context.Context, b []Tick) error {
		first := false
		once.Do(func() { first = true; firstBatch = append([]Tick(nil), b...) })
		if first {
			close(inFlight)
			<-release // slow: the second consumer joins while this batch is being handled
		}
		got.add(b)
		return nil
	}))
	stopA, _ := start(t, a)
	select {
	case <-inFlight:
	case <-time.After(30 * time.Second):
		t.Fatal("consumer A never got a batch")
	}

	var bGot sync.Map
	b := consumer(t, topic, group, handlerFunc(func(_ context.Context, batch []Tick) error {
		for _, k := range batch {
			bGot.Store(k.Seq, true)
		}
		got.add(batch)
		return nil
	}))
	stopB, _ := start(t, b)
	time.Sleep(3 * time.Second) // B has asked to join; A holds the rebalance back until its batch is committed
	close(release)

	waitFor(t, "all 120 messages handled", 60*time.Second, func() bool { return got.distinct() == 120 })
	waitFor(t, "consumer B to get partitions", 30*time.Second, func() bool {
		n := 0
		bGot.Range(func(any, any) bool { n++; return true })
		return n > 0
	})
	if err := stopA(); err != nil {
		t.Fatal(err)
	}
	if err := stopB(); err != nil {
		t.Fatal(err)
	}
	for _, k := range firstBatch {
		if n := got.times(k.Seq); n != 1 {
			t.Fatalf("message %d of A's in-flight batch was handled %d times; want exactly once", k.Seq, n)
		}
	}
	for seq := int64(1); seq <= 120; seq++ {
		if got.times(seq) == 0 {
			t.Fatalf("message %d was skipped", seq)
		}
	}
}

// SIGTERM during a batch: the batch is finished and committed, so a restart does not see it again.
func TestShutdownDuringABatchCommitsIt(t *testing.T) {
	topic := newTopic(t, 1)
	group := topic + "-g"
	produce(t, topic, 10)

	var handled int
	started, release := make(chan struct{}), make(chan struct{})
	c1 := consumer(t, topic, group, handlerFunc(func(_ context.Context, b []Tick) error {
		handled += len(b)
		close(started)
		<-release
		return nil
	}))
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- c1.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		t.Fatal("no batch")
	}
	cancel() // SIGTERM
	close(release)
	if err := <-errc; err != nil {
		t.Fatalf("Run after a shutdown: %v", err)
	}
	if handled != 10 {
		t.Fatalf("handled %d; the whole batch was expected", handled)
	}

	again := newCollector()
	c2 := consumer(t, topic, group, handlerFunc(func(_ context.Context, b []Tick) error { again.add(b); return nil }))
	stop, _ := start(t, c2)
	time.Sleep(5 * time.Second)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if n := again.distinct(); n != 0 {
		t.Fatalf("%d messages came again after the batch was committed at shutdown", n)
	}
}
