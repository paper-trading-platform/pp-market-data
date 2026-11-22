// Package quality holds the data-quality rules of tick-writer and the DLQ publisher (E3.5).
//
// The harness (package consume) decodes each message; what it cannot decode goes to the Rejecter
// with the code consume.CodeInvalidTick. A decoded tick is then judged by Rules, and a tick it
// refuses goes to the same Rejecter. The DLQ publisher is that Rejecter: it writes a DlqEnvelope
// (contracts/events/schemas/dlq-envelope.schema.json) to ticks.dlq and returns only when Kafka
// stored it, so a batch is never committed with a rejected message that was not kept.
package quality

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

// Codes of the rules, as they appear in the DLQ message and on the counters.
const (
	CodePriceNotPositive     = "price-not-positive"
	CodeQtyNotPositive       = "qty-not-positive"
	CodeTimestampTooOld      = "timestamp-too-old"
	CodeTimestampTooFarAhead = "timestamp-too-far-ahead"
)

// DefaultMinTsUs is 2009-01-03T00:00:00Z, the earliest time a tick may carry (the first Bitcoin
// block). Historical replay data is valid (ADR-017), so the bound is a date in the distant past,
// not "a while ago".
const DefaultMinTsUs int64 = 1230940800000000

// DefaultMaxAhead is how far past the wall clock a tick may be.
const DefaultMaxAhead = 24 * time.Hour

// Rules is the consume.Checker. The zero value uses the defaults and time.Now.
type Rules struct {
	MinTsUs  int64         // earliest accepted tsUs; 0 means DefaultMinTsUs
	MaxAhead time.Duration // how far past Now a tsUs may be; 0 means DefaultMaxAhead
	Now      func() time.Time
}

// Check implements consume.Checker. It returns nil for a tick that is fine.
func (r Rules) Check(t consume.Tick) *consume.Rejection {
	minTs, ahead, now := r.MinTsUs, r.MaxAhead, r.Now
	if minTs == 0 {
		minTs = DefaultMinTsUs
	}
	if ahead == 0 {
		ahead = DefaultMaxAhead
	}
	if now == nil {
		now = time.Now
	}
	switch {
	case t.Price <= 0:
		return &consume.Rejection{Code: CodePriceNotPositive, Message: fmt.Sprintf("price is %d at scale 8, it must be above 0", t.Price)}
	case t.Qty <= 0:
		return &consume.Rejection{Code: CodeQtyNotPositive, Message: fmt.Sprintf("qty is %d at scale 8, it must be above 0", t.Qty)}
	case t.TsUs < minTs:
		return &consume.Rejection{Code: CodeTimestampTooOld, Message: fmt.Sprintf("tsUs %d is before %d, the earliest accepted time", t.TsUs, minTs)}
	case t.TsUs > now().Add(ahead).UnixMicro():
		return &consume.Rejection{Code: CodeTimestampTooFarAhead, Message: fmt.Sprintf("tsUs %d is more than %s after the wall clock", t.TsUs, ahead)}
	}
	return nil
}

// Producer publishes one message to Kafka and returns once it is stored (or an error).
type Producer interface {
	Publish(ctx context.Context, topic string, key, value []byte) error
}

// Metrics of the publisher, on /metrics.
type Metrics struct {
	Rejected        *prometheus.CounterVec // messages stored on the DLQ, by reason code
	PublishFailures prometheus.Counter     // DLQ publishes that failed (each is retried by the harness)
}

// NewMetrics creates the metrics and registers them with reg (nil: not registered anywhere).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Rejected:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tickwriter_dlq_messages_total", Help: "Messages written to the DLQ, by reason code."}, []string{"code"}),
		PublishFailures: prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_dlq_publish_failures_total", Help: "Failed attempts to write to the DLQ."}),
	}
	if reg != nil {
		reg.MustRegister(m.Rejected, m.PublishFailures)
	}
	return m
}

// DLQTopic is where rejected ticks go (contracts/events/topics.yaml).
const DLQTopic = "ticks.dlq"

// Service is the producer named in the envelope.
const Service = "tick-writer"

// DLQConfig of the publisher.
type DLQConfig struct {
	Producer Producer
	Topic    string           // default DLQTopic
	Now      func() time.Time // default time.Now
	Metrics  *Metrics         // optional
}

// DLQ is a consume.Rejecter that writes DlqEnvelope messages.
type DLQ struct{ cfg DLQConfig }

// NewDLQ makes the publisher.
func NewDLQ(cfg DLQConfig) *DLQ {
	if cfg.Topic == "" {
		cfg.Topic = DLQTopic
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	return &DLQ{cfg: cfg}
}

type envelope struct {
	EventID    string          `json:"eventId"`
	Type       string          `json:"type"`
	Version    int             `json:"version"`
	OccurredAt string          `json:"occurredAt"`
	Payload    envelopePayload `json:"payload"`
}

type envelopePayload struct {
	OriginalTopic string `json:"originalTopic"`
	OriginalKey   string `json:"originalKey"`
	OriginalValue string `json:"originalValue"`
	Reason        reason `json:"reason"`
	FailedAtTsUs  int64  `json:"failedAtTsUs"`
	Service       string `json:"service"`
}

type reason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// textOf keeps the original bytes in a JSON string: as they are when they are valid UTF-8,
// otherwise as "base64:" followed by their base64, so that nothing is replaced or lost.
func textOf(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	return "base64:" + base64.StdEncoding.EncodeToString(b)
}

func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// Reject implements consume.Rejecter. It returns nil only when the message is on the DLQ.
func (d *DLQ) Reject(ctx context.Context, r consume.Rejected) error {
	id, err := newUUID()
	if err != nil {
		return fmt.Errorf("dlq: event id: %w", err)
	}
	now := d.cfg.Now().UTC()
	code, message := r.Code, r.Reason
	if code == "" {
		code = consume.CodeInvalidTick
	}
	if message == "" {
		message = "rejected without a stated reason"
	}
	body, err := json.Marshal(envelope{
		EventID: id, Type: "DlqEnvelope", Version: 1, OccurredAt: now.Format(time.RFC3339Nano),
		Payload: envelopePayload{
			OriginalTopic: r.Topic, OriginalKey: textOf(r.Key), OriginalValue: textOf(r.Value),
			Reason: reason{Code: code, Message: message}, FailedAtTsUs: now.UnixMicro(), Service: Service,
		},
	})
	if err != nil {
		return fmt.Errorf("dlq: encode: %w", err)
	}
	if err := d.cfg.Producer.Publish(ctx, d.cfg.Topic, r.Key, body); err != nil {
		d.cfg.Metrics.PublishFailures.Inc()
		return fmt.Errorf("dlq: publish to %s: %w", d.cfg.Topic, err)
	}
	d.cfg.Metrics.Rejected.WithLabelValues(code).Inc()
	return nil
}
