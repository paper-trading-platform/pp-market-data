package consume

import "github.com/prometheus/client_golang/prometheus"

// Metrics of the harness, on /metrics.
type Metrics struct {
	Consumed      prometheus.Counter
	Rejected      prometheus.Counter
	HandlerErrors prometheus.Counter
	Committed     prometheus.Counter
	Batches       prometheus.Counter
	LastCommit    prometheus.Gauge
	Lag           *prometheus.GaugeVec
}

// NewMetrics creates the metrics and registers them with reg (nil: not registered anywhere).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Consumed:      prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_consumed_total", Help: "Messages fetched from Kafka."}),
		Rejected:      prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_rejected_total", Help: "Messages that are not a valid Tick v1 event."}),
		HandlerErrors: prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_batch_failures_total", Help: "Failed attempts to handle a batch (each is retried)."}),
		Committed:     prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_committed_total", Help: "Messages whose offsets were committed after handling."}),
		Batches:       prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_committed_batches_total", Help: "Batches committed."}),
		LastCommit:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "tickwriter_last_commit_timestamp_seconds", Help: "Unix time of the last commit."}),
		Lag:           prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "tickwriter_consumer_lag", Help: "Messages behind the end of the partition, per partition."}, []string{"partition"}),
	}
	if reg != nil {
		reg.MustRegister(m.Consumed, m.Rejected, m.HandlerErrors, m.Committed, m.Batches, m.LastCommit, m.Lag)
	}
	return m
}
