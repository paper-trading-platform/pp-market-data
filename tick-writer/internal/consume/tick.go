// Package consume is the Kafka side of tick-writer: a consumer-group harness that decodes Tick v1
// events, hands batches to handlers, and commits offsets only after every handler succeeded.
package consume

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Tick is one trade, as the handlers see it: money in integers at scale 8.
type Tick struct {
	Symbol    string
	TsUs      int64
	Seq       int64
	Price     int64
	Qty       int64
	Side      string
	DatasetID string
	EventID   string

	// Where the message came from, for handlers that need it (logging, E3.4's ordering).
	Partition int32
	Offset    int64
}

// The Tick v1 event of contracts/events/schemas/tick.v1.schema.json. Decoding is strict: a field
// the schema does not know is an error, because a new field means a new version (VERSIONING.md).
type wireEvent struct {
	EventID    *string      `json:"eventId"`
	Type       *string      `json:"type"`
	Version    *int         `json:"version"`
	OccurredAt *string      `json:"occurredAt"`
	Payload    *wirePayload `json:"payload"`
}

type wirePayload struct {
	Symbol    *string `json:"symbol"`
	TsUs      *int64  `json:"tsUs"`
	Seq       *int64  `json:"seq"`
	Price     *string `json:"price"`
	Qty       *string `json:"qty"`
	Side      *string `json:"side"`
	DatasetID *string `json:"datasetId"`
}

var (
	uuidRe   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	symbolRe = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)
	scale8Re = regexp.MustCompile(`^[0-9]+\.[0-9]{8}$`)
)

// maxTsUs is 9999-12-31T23:59:59.999999Z: past it a timestamp is not a sane tick time.
const maxTsUs = 253402300799999999

// ErrNotATick marks a message that cannot be a valid Tick v1 event. It is wrapped with the reason.
var ErrNotATick = errors.New("not a valid Tick v1 event")

// Decode parses and checks one message value. It accepts exactly what the schema accepts, plus
// rules of ours for what the schema allows but the ticks table cannot store, so that a message that
// can never be stored does not block its partition: price and qty must be positive (the schema
// allows "0.00000000"), tsUs must be a year up to 9999, and datasetId must not contain NUL.
func Decode(value []byte) (Tick, error) {
	var ev wireEvent
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ev); err != nil {
		return Tick{}, fmt.Errorf("%w: %w", ErrNotATick, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) { // More() does not see a stray } or ]
		return Tick{}, fmt.Errorf("%w: data after the event", ErrNotATick)
	}
	bad := func(format string, a ...any) (Tick, error) {
		return Tick{}, fmt.Errorf("%w: %s", ErrNotATick, fmt.Sprintf(format, a...))
	}
	switch {
	case ev.EventID == nil || ev.Type == nil || ev.Version == nil || ev.OccurredAt == nil || ev.Payload == nil:
		return bad("a required field of the event is missing")
	case !uuidRe.MatchString(*ev.EventID):
		return bad("eventId is not a UUID")
	case *ev.Type != "Tick":
		return bad("type is %q, not Tick", *ev.Type)
	case *ev.Version != 1:
		return bad("version is %d, this consumer reads version 1", *ev.Version)
	}
	if _, err := time.Parse(time.RFC3339Nano, *ev.OccurredAt); err != nil {
		return bad("occurredAt is not a date-time")
	}
	p := ev.Payload
	if p.Symbol == nil || p.TsUs == nil || p.Seq == nil || p.Price == nil || p.Qty == nil || p.Side == nil || p.DatasetID == nil {
		return bad("a required field of the payload is missing")
	}
	switch {
	case !symbolRe.MatchString(*p.Symbol):
		return bad("symbol %q is not [A-Z0-9]{2,20}", *p.Symbol)
	case *p.TsUs < 0 || *p.TsUs > maxTsUs:
		return bad("tsUs %d is outside 1970 to 9999", *p.TsUs)
	case *p.Seq < 1:
		return bad("seq is %d, at least 1 is required", *p.Seq)
	case *p.Side != "buy" && *p.Side != "sell" && *p.Side != "unknown":
		return bad("side %q is not buy, sell or unknown", *p.Side)
	case *p.DatasetID == "":
		return bad("datasetId is empty")
	case strings.ContainsRune(*p.DatasetID, 0):
		return bad("datasetId contains a NUL character, which a text column cannot hold")
	}
	price, err := parse8(*p.Price)
	if err != nil {
		return bad("price: %v", err)
	}
	qty, err := parse8(*p.Qty)
	if err != nil {
		return bad("qty: %v", err)
	}
	return Tick{
		Symbol: *p.Symbol, TsUs: *p.TsUs, Seq: *p.Seq, Price: price, Qty: qty,
		Side: *p.Side, DatasetID: *p.DatasetID, EventID: *ev.EventID,
	}, nil
}

// parse8 turns "65432.10000000" into 6543210000000 with integer arithmetic, and refuses zero and
// anything that does not fit an int64.
func parse8(s string) (int64, error) {
	if !scale8Re.MatchString(s) {
		return 0, fmt.Errorf("%q is not a decimal with 8 places", s)
	}
	whole, frac, _ := strings.Cut(s, ".")
	w, err := strconv.ParseInt(whole, 10, 64)
	f, _ := strconv.ParseInt(frac, 10, 64)
	if err != nil || w > math.MaxInt64/100000000 || w*100000000 > math.MaxInt64-f {
		return 0, fmt.Errorf("%q is too large", s)
	}
	v := w*100000000 + f
	if v <= 0 {
		return 0, fmt.Errorf("%q is not positive", s)
	}
	return v, nil
}
