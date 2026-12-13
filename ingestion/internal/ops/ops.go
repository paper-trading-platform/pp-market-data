// Package ops serves what an operator and an orchestrator need from a running ingestion: /healthz
// (is it up, and can it reach Kafka) and /metrics (Prometheus text: ticks published, ticks sent
// to the dead-letter queue, the producer queue, the replay position, state and speed).
//
// Ticks per second is not a metric: it is `rate(ingestion_ticks_published_total[1m])`.
package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/control"
)

// Replay is what the endpoints read of the controller: the status and the totals, together.
type Replay interface {
	Snapshot() (control.Status, control.Totals)
}

// Pinger says whether Kafka can be reached.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Handler serves /healthz and /metrics. They need no authentication and expose nothing secret
// (counters, the replay state and the dataset id); the port is meant for the orchestrator and
// for Prometheus.
func Handler(r Replay, p Pinger, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(newCollector(r))
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{ErrorLog: slogLogger{log}}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, req *http.Request) {
		health(w, req, r, p, log)
	})
	return mux
}

type slogLogger struct{ log *slog.Logger }

func (l slogLogger) Println(v ...any) { l.log.Error("metrics", "error", fmt.Sprint(v...)) }

type healthBody struct {
	Status string `json:"status"` // ok or unavailable
	Kafka  struct {
		Reachable bool   `json:"reachable"`
		Error     string `json:"error,omitempty"`
	} `json:"kafka"`
	Replay struct {
		State     control.State `json:"state"`
		DatasetID *string       `json:"datasetId"`
	} `json:"replay"`
}

func health(w http.ResponseWriter, req *http.Request, r Replay, p Pinger, log *slog.Logger) {
	var b healthBody
	if err := p.Ping(req.Context()); err != nil {
		// the cause (it names hosts and ports) goes to the log; the unauthenticated body says only this
		b.Kafka.Error = "kafka is not reachable"
		log.Warn("health check: kafka is not reachable", "error", err.Error())
	} else {
		b.Kafka.Reachable = true
	}
	st, _ := r.Snapshot()
	b.Replay.State = st.State
	if st.DatasetID != "" {
		id := st.DatasetID
		b.Replay.DatasetID = &id
	}
	code := http.StatusOK
	b.Status = "ok"
	if !b.Kafka.Reachable {
		code, b.Status = http.StatusServiceUnavailable, "unavailable"
	}
	out, err := json.Marshal(b)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = w.Write(out)
}

// collector reads the replay when Prometheus scrapes, so the numbers are never stale and never
// double counted: the controller keeps the totals.
type collector struct {
	r         Replay
	published *prometheus.Desc
	dlq       *prometheus.Desc
	synthetic *prometheus.Desc
	queue     *prometheus.Desc
	position  *prometheus.Desc
	state     *prometheus.Desc
	speed     *prometheus.Desc
}

func newCollector(r Replay) *collector {
	return &collector{
		r:         r,
		published: prometheus.NewDesc("ingestion_ticks_published_total", "Ticks acknowledged by Kafka on the ticks topic, over every replay since the process started.", nil, nil),
		dlq:       prometheus.NewDesc("ingestion_ticks_dlq_total", "Messages sent to the dead-letter topic, by reason code.", []string{"reason"}, nil),
		synthetic: prometheus.NewDesc("ingestion_synthetic_ticks_total", "Synthetic copies made by the load mode (LOAD_MULTIPLIER above 1) and handed to the ticks producer; the originals are not counted. 0 when the load mode is off. They are also in ingestion_ticks_published_total once acknowledged.", nil, nil),
		queue:     prometheus.NewDesc("ingestion_producer_queue_depth", "Records handed to the ticks producer and not yet acknowledged.", nil, nil),
		position:  prometheus.NewDesc("ingestion_replay_position_ts_us", "Dataset time (microseconds since the epoch) of the last tick emitted; absent before the first.", nil, nil),
		state:     prometheus.NewDesc("ingestion_replay_state", "1 for the state the replay is in, 0 for the others.", []string{"state"}, nil),
		speed:     prometheus.NewDesc("ingestion_replay_speed", "The replay speed multiplier (1 to 100).", nil, nil),
	}
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.published, c.dlq, c.synthetic, c.queue, c.position, c.state, c.speed} {
		ch <- d
	}
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	st, tot := c.r.Snapshot()
	ch <- prometheus.MustNewConstMetric(c.published, prometheus.CounterValue, float64(tot.Published))
	ch <- prometheus.MustNewConstMetric(c.synthetic, prometheus.CounterValue, float64(tot.Synthetic))
	for reason, n := range tot.DLQ {
		ch <- prometheus.MustNewConstMetric(c.dlq, prometheus.CounterValue, float64(n), reason)
	}
	ch <- prometheus.MustNewConstMetric(c.queue, prometheus.GaugeValue, float64(tot.QueueDepth))
	if st.PositionTsUs != nil {
		ch <- prometheus.MustNewConstMetric(c.position, prometheus.GaugeValue, float64(*st.PositionTsUs))
	}
	for _, s := range []control.State{control.Idle, control.Running, control.Paused, control.Stopped} {
		v := 0.0
		if st.State == s {
			v = 1
		}
		ch <- prometheus.MustNewConstMetric(c.state, prometheus.GaugeValue, v, string(s))
	}
	ch <- prometheus.MustNewConstMetric(c.speed, prometheus.GaugeValue, float64(st.Speed))
}

// CachedPinger asks the underlying Pinger at most once per ttl and gives each probe the answer
// of the last ask, so that a probe every second does not become a request to the broker every
// second. An ask has its own timeout, whatever the caller's context says. Probes that arrive while
// an ask is running wait for that ask and share its answer (they do not queue up for a turn each),
// and a failure is remembered for half the ttl only, so recovery shows soon.
type CachedPinger struct {
	p       Pinger
	ttl     time.Duration
	timeout time.Duration
	now     func() time.Time

	mu       sync.Mutex
	at       time.Time
	err      error
	have     bool
	inflight chan struct{}
}

// NewCachedPinger wraps p.
func NewCachedPinger(p Pinger, ttl, timeout time.Duration) *CachedPinger {
	return &CachedPinger{p: p, ttl: ttl, timeout: timeout, now: time.Now}
}

// Ping implements Pinger.
func (c *CachedPinger) Ping(ctx context.Context) error {
	c.mu.Lock()
	if c.have {
		ttl := c.ttl
		if c.err != nil {
			ttl /= 2
		}
		if c.now().Sub(c.at) < ttl {
			err := c.err
			c.mu.Unlock()
			return err
		}
	}
	if wait := c.inflight; wait != nil { // someone is asking already: share the answer
		c.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.err
	}
	done := make(chan struct{})
	c.inflight = done
	c.mu.Unlock()

	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.timeout)
	err := c.p.Ping(pctx)
	cancel()

	c.mu.Lock()
	c.err, c.at, c.have = err, c.now(), true
	c.inflight = nil
	close(done)
	c.mu.Unlock()
	return err
}

// KafkaPinger asks a broker for its metadata through a client of its own (the producers are made
// per replay, and a health check must work between replays too).
type KafkaPinger struct{ cl *kgo.Client }

// NewKafkaPinger connects lazily: no broker is contacted until the first Ping.
func NewKafkaPinger(brokers []string) (*KafkaPinger, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("ingestion-health"))
	if err != nil {
		return nil, fmt.Errorf("ops: kafka client: %w", err)
	}
	return &KafkaPinger{cl: cl}, nil
}

// Ping implements Pinger.
func (k *KafkaPinger) Ping(ctx context.Context) error { return k.cl.Ping(ctx) }

// Close releases the client.
func (k *KafkaPinger) Close() { k.cl.Close() }

// Check is the container health check: GET /healthz on the metrics address (the wildcard host of
// a listen address is replaced by the loopback), nil when it answers 200.
func Check(ctx context.Context, listenAddr string) error {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return fmt.Errorf("ops: bad address %q: %w", listenAddr, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/healthz", nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("ops: /healthz answered %d", res.StatusCode)
	}
	return nil
}
