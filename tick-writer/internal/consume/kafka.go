package consume

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The Kafka client is franz-go (BSD-3), as in ingestion: pure Go, cooperative rebalancing, and a way
// to hold a rebalance back while a batch is in flight (BlockRebalanceOnPoll), which is what makes
// "finish and commit before the partitions are handed over" true.

type kafkaSource struct {
	cl  *kgo.Client
	log *slog.Logger
}

func newKafkaSource(cfg Config) (*kafkaSource, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("tick-writer"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // a new group starts at the beginning
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.DisableAutoCommit(), // offsets are committed by the loop, after the handlers
		kgo.BlockRebalanceOnPoll(),
		// Deliberately no OnPartitionsRevoked commit: it would commit what was fetched, not what was
		// handled. The loop commits each batch before it allows the rebalance, so nothing is pending.
	)
	if err != nil {
		return nil, fmt.Errorf("consume: kafka client: %w", err)
	}
	return &kafkaSource{cl: cl, log: cfg.Logger}, nil
}

// New creates the harness on a real Kafka. Its consumer group joins when Run starts polling.
func New(cfg Config) (*Consumer, error) {
	switch {
	case len(cfg.Brokers) == 0 || cfg.Group == "" || cfg.Topic == "":
		return nil, errors.New("consume: Brokers, Group and Topic are required")
	case len(cfg.Handlers) == 0:
		return nil, errors.New("consume: no handlers: committing offsets without storing the ticks would lose them")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	src, err := newKafkaSource(cfg)
	if err != nil {
		return nil, err
	}
	c, err := newConsumer(cfg, src, sleepContext)
	if err != nil {
		src.Close()
		return nil, err
	}
	return c, nil
}

func (k *kafkaSource) Poll(ctx context.Context, max int, wait time.Duration) ([]Record, error) {
	pollCtx := ctx
	if wait > 0 {
		var cancel context.CancelFunc
		pollCtx, cancel = context.WithTimeout(ctx, wait)
		defer cancel()
	}
	fetches := k.cl.PollRecords(pollCtx, max)
	if fetches.IsClientClosed() {
		return nil, errors.New("the Kafka client is closed")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var recs []Record // a timed poll that ran out of time has no records and no error to report
	fetches.EachRecord(func(r *kgo.Record) {
		recs = append(recs, Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, LeaderEpoch: r.LeaderEpoch, Key: r.Key, Value: r.Value})
	})
	failed := false
	fetches.EachError(func(topic string, partition int32, err error) {
		if pollCtx.Err() != nil && errors.Is(err, pollCtx.Err()) {
			return // our own timeout
		}
		failed = true
		k.log.Warn("fetch error", "topic", topic, "partition", partition, "error", err)
	})
	if len(recs) == 0 && failed && wait == 0 { // never inside a timed poll: it would outlast the linger
		if err := sleepContext(ctx, 500*time.Millisecond); err != nil { // no busy loop while a topic or broker is missing
			return nil, err
		}
	}
	return recs, nil
}

func (k *kafkaSource) Commit(ctx context.Context, recs []Record) error {
	list := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		list[i] = &kgo.Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, LeaderEpoch: r.LeaderEpoch}
	}
	return k.cl.CommitRecords(ctx, list...)
}

func (k *kafkaSource) Allow() { k.cl.AllowRebalance() }
func (k *kafkaSource) Close() { k.cl.Close() }

func (k *kafkaSource) Ping(ctx context.Context) error { return k.cl.Ping(ctx) }

// Ping asks Kafka whether it answers (for /healthz).
func (c *Consumer) Ping(ctx context.Context) error {
	if p, ok := c.src.(interface{ Ping(context.Context) error }); ok {
		return p.Ping(ctx)
	}
	return nil
}

// Kill closes the client at once, without committing or leaving the group cleanly: what a crashed
// process looks like to Kafka. For tests.
func (c *Consumer) Kill() {
	c.src.Allow() // Close waits for a rebalance that BlockRebalanceOnPoll holds back
	c.src.Close()
}

// ReportLag sets the lag gauge of every partition of the topic for the group, every interval,
// until ctx ends. It uses its own admin connection, so it never slows the consume loop.
func ReportLag(ctx context.Context, cfg Config, gauge *prometheus.GaugeVec, every time.Duration) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ClientID("tick-writer-lag"))
	if err != nil {
		return fmt.Errorf("consume: lag client: %w", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		lags, err := adm.Lag(reqCtx, cfg.Group)
		cancel()
		if err != nil {
			log.Warn("lag unavailable", "error", err)
		} else if dl, ok := lags[cfg.Group]; ok && dl.Error() == nil {
			for partition, l := range dl.Lag[cfg.Topic] {
				gauge.WithLabelValues(fmt.Sprint(partition)).Set(float64(max(l.Lag, 0)))
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}
