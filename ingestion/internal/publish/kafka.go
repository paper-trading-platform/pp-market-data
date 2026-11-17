package publish

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaSink sends records to one topic with franz-go (BSD-3-Clause, pure Go, no cgo).
//
// What the guarantees rest on: franz-go's producer is idempotent by default (there is no option
// here that turns it off, and it refuses to start if a setting contradicts it), and the acks
// are set to all in-sync replicas explicitly. Records with the same key go to the same
// partition (the murmur2 hash of the key, the default partitioner for keyed records), and the
// records one goroutine produces for a partition are sent in order, also across retries, which
// is what the idempotent producer is for. The client keeps one produce request in flight per
// broker (its default), which makes the order safe at the cost of some throughput.
type KafkaSink struct {
	cl    *kgo.Client
	topic string
}

// NewKafkaSink connects lazily: no broker is contacted until the first record or flush.
func NewKafkaSink(c Config) (*KafkaSink, error) {
	timeout := c.DeliveryTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.Brokers...),
		kgo.ClientID("ingestion"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// The producer's queue is the bound; this client must never be the one that blocks, so
		// its own buffer is well above the queue (an acknowledged slot is freed a moment before
		// the client counts the record out).
		kgo.MaxBufferedRecords(2*c.QueueSize+1024),
		// A record that cannot be delivered within this long fails (and so does everything
		// buffered behind it for that partition), which is what makes a long broker outage
		// visible instead of an endless wait.
		kgo.RecordDeliveryTimeout(timeout),
	)
	if err != nil {
		return nil, fmt.Errorf("publish: kafka client: %w", err)
	}
	return &KafkaSink{cl: cl, topic: c.Topic}, nil
}

// Produce implements Sink.
func (s *KafkaSink) Produce(ctx context.Context, r Record, done func(error)) {
	s.cl.Produce(ctx, &kgo.Record{Topic: s.topic, Key: r.Key, Value: r.Value},
		func(_ *kgo.Record, err error) { done(err) })
}

// Flush implements Sink.
func (s *KafkaSink) Flush(ctx context.Context) error { return s.cl.Flush(ctx) }

// Close implements Sink.
func (s *KafkaSink) Close() { s.cl.Close() }
