package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// TickPublisher publishes a valid tick to `ticks` (a *Producer).
type TickPublisher interface {
	Publish(ctx context.Context, t reader.Tick) error
}

// RawPublisher publishes a prepared record, key and value, to `ticks.dlq` (a *Producer made
// with NewRaw over a sink for that topic). The publisher keeps the slices: the caller must not
// change them afterwards.
type RawPublisher interface {
	PublishRaw(ctx context.Context, key, value []byte) error
}

// PipelineOptions for NewPipeline.
type PipelineOptions struct {
	DatasetID string           // required: goes into the DLQ messages and their ids
	Service   string           // the envelope's `service`; default "ingestion"
	Now       func() time.Time // the wall clock of the failure; default time.Now
	// LoadMultiplier is N of the load mode (E13.1, loadmode.go): 0 or 1 is off, 2 to MaxLoadMultiplier
	// publishes every valid tick plus N-1 synthetic copies. The ticks publisher must then also be a
	// DatasetPublisher (a *Producer is).
	LoadMultiplier int
}

// PipelineStats are the counters E2.6 exposes.
type PipelineStats struct {
	Valid uint64 // ticks handed to the ticks producer (queued); acknowledged ones are in that producer's Stats().Published
	// Synthetic counts the load mode's copies handed to the ticks producer, not the originals; 0 when it is off.
	Synthetic uint64
	DLQ       map[string]uint64 // messages handed to the DLQ producer, by reason code
}

// Pipeline sorts the stream: a valid tick goes on to `ticks`, an invalid tick or a row the
// reader refused goes to `ticks.dlq` with the reason, and the stream carries on. Bad data never
// stops it; a failure to deliver does (an error, never a quiet drop).
//
// Wiring: the scheduler reads from Filter(next) and emits with Emit. Bad ticks leave the stream
// when they are read, so they do not take part in the pacing and are on the DLQ at once (the
// DLQ is not ordered against `ticks`). The pipeline remembers the last seq of each symbol, so
// make one per replay, or call Reset before the next one; and call Flush when the stream is
// done, because a delivery failure of the very last message is only found by flushing.
//
// A DLQ message carries the wall-clock time of the failure (occurredAt, failedAtTsUs), not the
// tick's own time: for an invalid tick that time cannot be trusted, and a row has none. Its
// event id is deterministic (the same failure of the same dataset gives the same id), the
// timestamps are not.
type Pipeline struct {
	v       *Validator
	ticks   TickPublisher
	dlq     RawPublisher
	dataset string
	service string
	now     func() time.Time

	// load mode: multiplier is 1 when it is off; copies caches the copy symbols of each original
	multiplier   int
	synth        DatasetPublisher
	synthDataset string
	copies       map[string][]string

	mu        sync.Mutex
	valid     uint64
	synthetic uint64
	dlqN      map[string]uint64
}

// NewPipeline returns a pipeline over the two publishers.
func NewPipeline(ticks TickPublisher, dlq RawPublisher, o PipelineOptions) (*Pipeline, error) {
	switch {
	case ticks == nil || dlq == nil:
		return nil, errors.New("publish: a pipeline needs both publishers")
	case o.DatasetID == "":
		return nil, errors.New("publish: a pipeline needs a dataset id")
	case o.LoadMultiplier < 0 || o.LoadMultiplier > MaxLoadMultiplier:
		return nil, fmt.Errorf("publish: the load multiplier must be 1 to %d, got %d", MaxLoadMultiplier, o.LoadMultiplier)
	}
	p := &Pipeline{v: NewValidator(), ticks: ticks, dlq: dlq, dataset: o.DatasetID, service: o.Service, now: o.Now, dlqN: map[string]uint64{}, multiplier: 1}
	if o.LoadMultiplier > 1 {
		ds, ok := ticks.(DatasetPublisher)
		if !ok {
			return nil, errors.New("publish: the load mode needs a ticks publisher that can publish under another dataset id")
		}
		p.multiplier, p.synth, p.synthDataset = o.LoadMultiplier, ds, o.DatasetID+SyntheticDatasetSuffix
		p.copies = map[string][]string{}
	}
	if p.service == "" {
		p.service = "ingestion"
	}
	if p.now == nil {
		p.now = time.Now
	}
	return p, nil
}

// Filter wraps a source of ticks (the merged reader stream) into one that returns only valid
// ticks. A *reader.RowError (also when wrapped) and a tick that breaks a rule are sent to the
// DLQ and skipped; any other error from next, and any failure to publish to the DLQ, is
// returned and ends the stream.
func (p *Pipeline) Filter(next func(context.Context) (reader.Tick, error)) func(context.Context) (reader.Tick, error) {
	return func(ctx context.Context) (reader.Tick, error) {
		for {
			t, err := next(ctx)
			var re *reader.RowError
			switch {
			case errors.As(err, &re):
				if err := p.divertRow(ctx, re); err != nil {
					return reader.Tick{}, err
				}
				continue
			case err != nil:
				return reader.Tick{}, err
			}
			if verr := p.v.Check(t); verr != nil {
				var viol *Violation
				if !errors.As(verr, &viol) {
					return reader.Tick{}, verr
				}
				if err := p.divertTick(ctx, t, viol); err != nil {
					return reader.Tick{}, err
				}
				continue
			}
			return t, nil
		}
	}
}

// Emit publishes a tick that came out of Filter and counts it once it is queued. With the load
// mode on it then publishes the tick's N-1 synthetic copies at once (see loadmode.go); they are
// counted in Stats().Synthetic and are not validated again, since they differ from the original
// only in a symbol that was checked to fit. Call it from one goroutine at a time, as the scheduler
// does.
func (p *Pipeline) Emit(ctx context.Context, t reader.Tick) error {
	if p.multiplier > 1 {
		// refuse before the original goes out, so a symbol that cannot be copied never leaves half a fan-out
		if _, err := p.copySymbols(t.Symbol); err != nil {
			return err
		}
	}
	if err := p.ticks.Publish(ctx, t); err != nil {
		return err
	}
	var synthetic uint64
	var err error
	if p.multiplier > 1 {
		synthetic, err = p.emitCopies(ctx, t)
	}
	p.mu.Lock()
	p.valid++
	p.synthetic += synthetic
	p.mu.Unlock()
	return err
}

// Reset forgets the seq history, for a new replay of the same or another dataset in the same
// pipeline. The counters stay cumulative.
func (p *Pipeline) Reset() { p.v.Reset() }

type flusher interface {
	Flush(ctx context.Context) error
}

// Flush waits until the messages handed to both publishers are acknowledged (for the publishers
// that can flush, which a *Producer does) and returns the first delivery failure. Call it when
// the stream has ended: a failure of the last message is not seen by anything else.
func (p *Pipeline) Flush(ctx context.Context) error {
	var errs []error
	if f, ok := p.ticks.(flusher); ok {
		if err := f.Flush(ctx); err != nil {
			errs = append(errs, fmt.Errorf("ticks: %w", err))
		}
	}
	if f, ok := p.dlq.(flusher); ok {
		if err := f.Flush(ctx); err != nil {
			errs = append(errs, fmt.Errorf("dlq: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Stats returns a copy of the counters.
func (p *Pipeline) Stats() PipelineStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := make(map[string]uint64, len(p.dlqN))
	for k, v := range p.dlqN {
		m[k] = v
	}
	return PipelineStats{Valid: p.valid, Synthetic: p.synthetic, DLQ: m}
}

func (p *Pipeline) divertTick(ctx context.Context, t reader.Tick, v *Violation) error {
	original, err := json.Marshal(struct {
		Symbol    string `json:"symbol"`
		TsUs      int64  `json:"tsUs"`
		Seq       int64  `json:"seq"`
		Price     int64  `json:"price"` // scale 8, as read
		Qty       int64  `json:"qty"`   // scale 8, as read
		Side      uint8  `json:"side"`  // 0 unknown, 1 buy, 2 sell
		DatasetID string `json:"datasetId"`
	}{t.Symbol, t.TsUs, t.Seq, t.Price, t.Qty, uint8(t.Side), p.dataset})
	if err != nil {
		return fmt.Errorf("publish: dlq: %w", err)
	}
	// the original tick is part of the name: two bad ticks with the same symbol, seq and code
	// (a duplicate, say) are two failures with two ids
	id := UUIDv5(p.dataset, "dlq", t.Symbol, strconv.FormatInt(t.Seq, 10), v.Code, string(original))
	return p.send(ctx, id, t.Symbol, string(original), v.Code, v.Message)
}

func (p *Pipeline) divertRow(ctx context.Context, re *reader.RowError) error {
	original, err := json.Marshal(struct {
		File      string `json:"file"`
		Line      int    `json:"line"`
		Reason    string `json:"reason"`
		DatasetID string `json:"datasetId"`
	}{re.File, re.Line, re.Reason, p.dataset})
	if err != nil {
		return fmt.Errorf("publish: dlq: %w", err)
	}
	key, _, _ := strings.Cut(re.File, "/") // the file is <SYMBOL>/<SYMBOL>-<day>.csv.gz
	if !symbolRe.MatchString(key) {
		key = ""
	}
	id := UUIDv5(p.dataset, "dlq-row", re.File, strconv.Itoa(re.Line))
	return p.send(ctx, id, key, string(original), CodeRowError, re.Error())
}

// maxMessage bounds the reason message: the reasons are short fixed texts today, and this keeps a
// future change in the reader from putting an unbounded text on the DLQ.
const maxMessage = 2048

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) { // do not cut a multi-byte character in half
		n--
	}
	return s[:n]
}

func (p *Pipeline) send(ctx context.Context, eventID, key, original, code, message string) error {
	message = truncate(message, maxMessage)
	now := p.now().UTC()
	value, err := json.Marshal(dlqEnvelope{
		EventID: eventID, Type: "DlqEnvelope", Version: 1,
		OccurredAt: now.Format(time.RFC3339Nano),
		Payload: dlqPayload{
			OriginalTopic: "ticks", OriginalKey: key, OriginalValue: original,
			Reason:       dlqReason{Code: code, Message: message},
			FailedAtTsUs: now.UnixMicro(), Service: p.service,
		},
	})
	if err != nil {
		return fmt.Errorf("publish: dlq: %w", err)
	}
	if err := p.dlq.PublishRaw(ctx, []byte(key), value); err != nil {
		return fmt.Errorf("publish: dlq message for %s not delivered: %w", code, err)
	}
	p.mu.Lock()
	p.dlqN[code]++
	p.mu.Unlock()
	return nil
}

// dlqEnvelope is contracts/events/schemas/dlq-envelope.schema.json.
type dlqEnvelope struct {
	EventID    string     `json:"eventId"`
	Type       string     `json:"type"`
	Version    int        `json:"version"`
	OccurredAt string     `json:"occurredAt"`
	Payload    dlqPayload `json:"payload"`
}

type dlqPayload struct {
	OriginalTopic string    `json:"originalTopic"`
	OriginalKey   string    `json:"originalKey"`
	OriginalValue string    `json:"originalValue"`
	Reason        dlqReason `json:"reason"`
	FailedAtTsUs  int64     `json:"failedAtTsUs"`
	Service       string    `json:"service"`
}

type dlqReason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
