// Package publish turns ticks into E0.3 Tick v1 events and publishes them to Kafka: idempotent
// producer, acks=all, key = symbol, a bounded queue that blocks when full.
package publish

import (
	"crypto/sha1" //nolint:gosec // UUIDv5 is defined with SHA-1 (RFC 4122); it is an id, not a secret
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// maxTsUs is 9999-12-31T23:59:59.999999Z: past it occurredAt would not be an RFC 3339 year.
const maxTsUs = 253402300799999999

var symbolRe = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)

// envelope is the Tick v1 event of contracts/events/schemas/tick.v1.schema.json. The field order
// is the order of the output, so the same tick always gives the same bytes.
type envelope struct {
	EventID    string  `json:"eventId"`
	Type       string  `json:"type"`
	Version    int     `json:"version"`
	OccurredAt string  `json:"occurredAt"`
	Payload    payload `json:"payload"`
}

type payload struct {
	Symbol    string `json:"symbol"`
	TsUs      int64  `json:"tsUs"`
	Seq       int64  `json:"seq"`
	Price     string `json:"price"`
	Qty       string `json:"qty"`
	Side      string `json:"side"`
	DatasetID string `json:"datasetId"`
}

// Encode returns the Tick v1 event for t as JSON. occurredAt is the tick's own time (the
// replay clock, ADR-017), not the wall clock; price and qty are 8-decimal strings built from the
// integers with integer arithmetic; seq is passed through unchanged. It refuses a tick the
// schema would refuse.
func Encode(t reader.Tick, datasetID string) ([]byte, error) {
	switch {
	case datasetID == "":
		return nil, errors.New("publish: dataset id is empty")
	case !symbolRe.MatchString(t.Symbol):
		return nil, fmt.Errorf("publish: symbol %q is not upper-case [A-Z0-9]{2,20}", t.Symbol)
	case t.TsUs < 0 || t.TsUs > maxTsUs:
		return nil, fmt.Errorf("publish: %s seq %d: ts_us %d is outside 1970 to 9999", t.Symbol, t.Seq, t.TsUs)
	case t.Seq < 1:
		return nil, fmt.Errorf("publish: %s: seq must be at least 1, got %d", t.Symbol, t.Seq)
	case t.Price < 1 || t.Qty < 1:
		return nil, fmt.Errorf("publish: %s seq %d: price and qty must be positive", t.Symbol, t.Seq)
	case t.Side > reader.SideSell:
		return nil, fmt.Errorf("publish: %s seq %d: unknown side %d", t.Symbol, t.Seq, t.Side)
	}
	return json.Marshal(envelope{
		EventID:    EventID(datasetID, t.Symbol, t.Seq),
		Type:       "Tick",
		Version:    1,
		OccurredAt: time.UnixMicro(t.TsUs).UTC().Format(time.RFC3339Nano),
		Payload: payload{
			Symbol: t.Symbol, TsUs: t.TsUs, Seq: t.Seq,
			Price: decimal8(t.Price), Qty: decimal8(t.Qty),
			Side: t.Side.String(), DatasetID: datasetID,
		},
	})
}

// decimal8 prints a scale-8 integer as "123.45600000" without any floating point.
func decimal8(v int64) string {
	frac := strconv.FormatInt(v%100_000_000, 10)
	return strconv.FormatInt(v/100_000_000, 10) + "." + "00000000"[len(frac):] + frac
}

// namespace is the UUID namespace of tick event ids (6f3d1c1e-8a54-4b52-9c0e-5d1a7b3e2f90). It is
// fixed forever: changing it changes every event id of every replay.
func namespace() [16]byte {
	return [16]byte{0x6f, 0x3d, 0x1c, 0x1e, 0x8a, 0x54, 0x4b, 0x52, 0x9c, 0x0e, 0x5d, 0x1a, 0x7b, 0x3e, 0x2f, 0x90}
}

// EventID is the UUIDv5 of (datasetID, symbol, seq) in the tick namespace, so a replay of the
// same dataset gives the same event ids. The name is the three parts separated by NUL bytes, so
// ("a", "bc") and ("ab", "c") cannot meet.
func EventID(datasetID, symbol string, seq int64) string {
	return UUIDv5(datasetID, symbol, strconv.FormatInt(seq, 10))
}

// UUIDv5 is the UUIDv5 of the parts, joined by NUL bytes, in the tick namespace.
func UUIDv5(parts ...string) string {
	h := sha1.New() //nolint:gosec // see the import
	ns := namespace()
	h.Write(ns[:])
	h.Write([]byte(strings.Join(parts, "\x00")))
	sum := h.Sum(nil)
	var u [16]byte
	copy(u[:], sum[:16])
	u[6] = u[6]&0x0f | 0x50 // version 5
	u[8] = u[8]&0x3f | 0x80 // variant RFC 4122
	const hexd = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, b := range u {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexd[b>>4], hexd[b&0x0f])
	}
	return string(out)
}
