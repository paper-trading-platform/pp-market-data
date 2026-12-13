package publish

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

var (
	// ErrClosed is returned by Publish and Flush after Close, and to a Publish that Close
	// interrupted.
	ErrClosed = errors.New("publish: producer is closed")
	// ErrDelivery wraps the first delivery failure. Once one record has failed, nothing more is
	// sent: a later record of the same symbol arriving without the failed one would leave a hole
	// in that symbol's sequence.
	ErrDelivery = errors.New("publish: delivery failed")
)

// Record is what the sink sends: the key is the symbol, the value is the encoded event.
type Record struct {
	Key   []byte
	Value []byte
}

// Sink is the part of a Kafka client the producer needs. Produce must return quickly and call
// done exactly once, from any goroutine, when the record is acknowledged or has failed for good
// (a sink that never calls done would shrink the queue for good; a second call is ignored). The
// context is the producer's own, not the caller's.
type Sink interface {
	Produce(ctx context.Context, r Record, done func(error))
	Flush(ctx context.Context) error
	Close()
}

// Options for New.
type Options struct {
	DatasetID string // goes into every event, and into its id
	QueueSize int    // records that may be handed to the sink and not yet acknowledged
}

// Stats are the counters E2.6 exposes.
type Stats struct {
	Published  uint64 // acknowledged by the broker
	Failed     uint64 // failed for good
	QueueDepth int    // handed to the sink and not yet acknowledged (in flight, not "waiting")
}

// Producer publishes ticks. Publish is meant to be called from one goroutine at a time, in the
// order of the ticks; Stats, Flush and Close may be called from any goroutine, and Close may
// run while a Publish is in progress.
type Producer struct {
	sink    Sink
	dataset string

	slots   chan struct{} // one entry per record in flight: this is the bounded queue
	ctx     context.Context
	cancel  context.CancelFunc
	closing chan struct{}
	gate    sync.RWMutex // Publish holds it shared from its last check to the end of Produce; Close takes it once, to wait for that

	published atomic.Uint64
	failed    atomic.Uint64

	mu        sync.Mutex
	failure   error
	closeOnce sync.Once
	closeErr  error
}

// New returns a producer over sink.
func New(sink Sink, o Options) (*Producer, error) {
	if o.DatasetID == "" {
		return nil, errors.New("publish: a dataset id is required")
	}
	return build(sink, o)
}

// NewRaw returns a producer for prepared records (PublishRaw), such as the DLQ's: it has no
// dataset, so Publish is refused. The queue, the failure and the close rules are the same.
func NewRaw(sink Sink, queueSize int) (*Producer, error) {
	return build(sink, Options{QueueSize: queueSize})
}

func build(sink Sink, o Options) (*Producer, error) {
	switch {
	case sink == nil:
		return nil, errors.New("publish: a sink is required")
	case o.QueueSize < 1:
		return nil, fmt.Errorf("publish: queue size must be at least 1, got %d", o.QueueSize)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Producer{
		sink: sink, dataset: o.DatasetID,
		slots: make(chan struct{}, o.QueueSize), ctx: ctx, cancel: cancel, closing: make(chan struct{}),
	}, nil
}

// Publish encodes the tick and queues it. When QueueSize records are already in flight it blocks
// until one is acknowledged (never drops), the context is done, or the producer is closed. After
// a delivery failure it returns ErrDelivery without sending. If the broker cannot be reached the
// records are retried until the sink's delivery timeout, so a caller that must not wait for ever
// passes a context with a deadline.
func (p *Producer) Publish(ctx context.Context, t reader.Tick) error {
	return p.PublishAs(ctx, t, p.dataset)
}

// PublishAs is Publish with another dataset id in the event and in its id: the load mode's copies
// carry the replay's dataset id plus ".synthetic". A producer made with NewRaw refuses it, as it
// refuses Publish.
func (p *Producer) PublishAs(ctx context.Context, t reader.Tick, datasetID string) error {
	if err := p.state(); err != nil {
		return err
	}
	if p.dataset == "" {
		return errors.New("publish: this producer has no dataset id (made with NewRaw): use PublishRaw")
	}
	value, err := Encode(t, datasetID)
	if err != nil {
		return err
	}
	return p.enqueue(ctx, []byte(t.Symbol), value)
}

// PublishRaw queues a prepared record with the same rules as Publish: a full queue blocks, a
// failure stops further sends, Close wakes it.
func (p *Producer) PublishRaw(ctx context.Context, key, value []byte) error {
	if err := p.state(); err != nil {
		return err
	}
	return p.enqueue(ctx, key, value)
}

func (p *Producer) enqueue(ctx context.Context, key, value []byte) error {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closing:
		return ErrClosed
	}
	p.gate.RLock()
	defer p.gate.RUnlock()
	if err := p.state(); err != nil { // closed or failed while we waited for a slot
		<-p.slots
		return err
	}
	var once sync.Once
	done := func(err error) { once.Do(func() { p.acked(err) }) }
	defer func() {
		if r := recover(); r != nil { // a sink that panics must not leak the slot
			done(fmt.Errorf("publish: sink panic: %v", r))
			panic(r)
		}
	}()
	// The record's context is the producer's, so cancelling the caller's context after Publish
	// returned does not cancel a record that is already queued.
	p.sink.Produce(p.ctx, Record{Key: key, Value: value}, done)
	return nil
}

// acked records the outcome and frees the slot, in that order: a Publish waiting for the slot
// must see the failure when it wakes.
func (p *Producer) acked(err error) {
	if err == nil {
		p.published.Add(1)
	} else {
		p.failed.Add(1)
		p.mu.Lock()
		if p.failure == nil {
			p.failure = err
		}
		p.mu.Unlock()
	}
	<-p.slots
}

// state returns why Publish must not go on, or nil.
func (p *Producer) state() error {
	select {
	case <-p.closing:
		return ErrClosed
	default:
	}
	return p.failureErr()
}

func (p *Producer) failureErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failure != nil {
		return fmt.Errorf("%w: %w", ErrDelivery, p.failure)
	}
	return nil
}

// Flush waits until every queued record is acknowledged or ctx is done. It returns ErrDelivery
// if any record has failed, and ErrClosed after Close.
func (p *Producer) Flush(ctx context.Context) error {
	select {
	case <-p.closing:
		return ErrClosed
	default:
	}
	return p.flush(ctx)
}

func (p *Producer) flush(ctx context.Context) error {
	if err := p.sink.Flush(ctx); err != nil {
		return err
	}
	return p.failureErr()
}

// Close flushes (until ctx is done), stops the producer and closes the sink, whatever the
// flush said (the first error is returned). It is safe to call more than once, wakes a Publish
// that is waiting for space, and waits for a Publish that is already handing a record over.
func (p *Producer) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		close(p.closing)
		p.gate.Lock()   // no Publish is between its last check and the sink any more
		p.gate.Unlock() //nolint:staticcheck // an empty critical section is the point: it is a barrier
		p.closeErr = p.flush(ctx)
		p.cancel()
		p.sink.Close()
	})
	return p.closeErr
}

// Stats returns the counters.
func (p *Producer) Stats() Stats {
	return Stats{Published: p.published.Load(), Failed: p.failed.Load(), QueueDepth: len(p.slots)}
}

// Config is the Kafka side of the service's configuration, from the environment only.
type Config struct {
	Brokers         []string      // KAFKA_BROKERS, comma separated; default localhost:29092 (the E0.4 stack)
	Topic           string        // KAFKA_TOPIC_TICKS; default ticks
	QueueSize       int           // PRODUCER_QUEUE_SIZE; default 10000
	DeliveryTimeout time.Duration // PRODUCER_DELIVERY_TIMEOUT (a Go duration); default 60s: how long a record is retried
}

// ConfigFromEnv reads and validates the configuration. There are no secrets: the local broker
// has none.
func ConfigFromEnv() (Config, error) {
	c := Config{Brokers: []string{"localhost:29092"}, Topic: "ticks", QueueSize: 10000, DeliveryTimeout: 60 * time.Second}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		c.Brokers = nil
		for _, b := range strings.Split(v, ",") {
			if b = strings.TrimSpace(b); b != "" {
				c.Brokers = append(c.Brokers, b)
			}
		}
		if len(c.Brokers) == 0 {
			return Config{}, errors.New("publish: KAFKA_BROKERS has no broker address")
		}
	}
	if v := os.Getenv("KAFKA_TOPIC_TICKS"); v != "" {
		c.Topic = v
	}
	if v := os.Getenv("PRODUCER_QUEUE_SIZE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("publish: PRODUCER_QUEUE_SIZE must be a whole number of at least 1, got %q", v)
		}
		c.QueueSize = n
	}
	if v := os.Getenv("PRODUCER_DELIVERY_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return Config{}, fmt.Errorf("publish: PRODUCER_DELIVERY_TIMEOUT must be a duration of at least 1s (such as 60s), got %q", v)
		}
		c.DeliveryTimeout = d
	}
	return c, nil
}
