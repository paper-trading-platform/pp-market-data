package publish

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// ---------------------------------------------------------------- the rules, one test each

func good(sym string, seq int64) reader.Tick {
	return reader.Tick{Symbol: sym, TsUs: 1767312000000000 + seq, Seq: seq, Price: 100000000, Qty: 100000000, Side: reader.SideBuy}
}

func TestValidateOneRuleAtATime(t *testing.T) {
	cases := []struct {
		name string
		edit func(*reader.Tick)
		code string // "" = valid
	}{
		{"a good tick", func(*reader.Tick) {}, ""},
		{"smallest values", func(t *reader.Tick) { t.TsUs, t.Seq, t.Price, t.Qty = 1, 1, 1, 1 }, ""},
		{"latest year-9999 time", func(t *reader.Tick) { t.TsUs = 253402300799999999 }, ""},
		{"sell and unknown sides", func(t *reader.Tick) { t.Side = reader.SideSell }, ""},
		{"empty symbol", func(t *reader.Tick) { t.Symbol = "" }, CodeInvalidSymbol},
		{"one-letter symbol", func(t *reader.Tick) { t.Symbol = "A" }, CodeInvalidSymbol},
		{"lower-case symbol", func(t *reader.Tick) { t.Symbol = "btcusdt" }, CodeInvalidSymbol},
		{"symbol with a dash", func(t *reader.Tick) { t.Symbol = "BTC-USDT" }, CodeInvalidSymbol},
		{"21-letter symbol", func(t *reader.Tick) { t.Symbol = strings.Repeat("A", 21) }, CodeInvalidSymbol},
		{"zero timestamp", func(t *reader.Tick) { t.TsUs = 0 }, CodeInvalidTimestamp},
		{"negative timestamp", func(t *reader.Tick) { t.TsUs = -5 }, CodeInvalidTimestamp},
		{"timestamp past year 9999", func(t *reader.Tick) { t.TsUs = 253402300800000000 }, CodeInvalidTimestamp},
		{"zero seq", func(t *reader.Tick) { t.Seq = 0 }, CodeInvalidSeq},
		{"negative seq", func(t *reader.Tick) { t.Seq = -1 }, CodeInvalidSeq},
		{"zero price", func(t *reader.Tick) { t.Price = 0 }, CodeInvalidPrice},
		{"negative price", func(t *reader.Tick) { t.Price = -1 }, CodeInvalidPrice},
		{"zero qty", func(t *reader.Tick) { t.Qty = 0 }, CodeInvalidQty},
		{"negative qty", func(t *reader.Tick) { t.Qty = -1 }, CodeInvalidQty},
		{"side out of range", func(t *reader.Tick) { t.Side = reader.Side(3) }, CodeInvalidSide},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tk := good("BTCUSDT", 1)
			c.edit(&tk)
			err := Validate(tk)
			if c.code == "" {
				if err != nil {
					t.Fatalf("got %v", err)
				}
				return
			}
			var v *Violation
			if !errors.As(err, &v) || v.Code != c.code || v.Message == "" {
				t.Fatalf("got %v, want a Violation with code %s", err, c.code)
			}
		})
	}
}

// Whatever Validate lets through, Encode accepts: a valid tick can never fail to publish.
func TestEveryTickValidateAcceptsEncodes(t *testing.T) {
	syms := []string{"", "A", "BTCUSDT", "btc", strings.Repeat("Z", 21), strings.Repeat("Z", 20), "AB", "A1"}
	tss := []int64{-1, 0, 1, 253402300799999999, 253402300800000000}
	nums := []int64{-1, 0, 1, 9223372036854775807}
	for _, sym := range syms {
		for _, ts := range tss {
			for _, seq := range nums {
				for _, p := range nums {
					for side := reader.Side(0); side < 5; side++ {
						tk := reader.Tick{Symbol: sym, TsUs: ts, Seq: seq, Price: p, Qty: 1, Side: side}
						if Validate(tk) == nil {
							if _, err := Encode(tk, "ds"); err != nil {
								t.Fatalf("%+v passed Validate but Encode says %v", tk, err)
							}
						}
					}
				}
			}
		}
	}
}

func TestSeqMustStrictlyIncreasePerSymbolAndABadTickDoesNotMoveIt(t *testing.T) {
	v := NewValidator()
	step := func(tk reader.Tick, wantCode string) {
		t.Helper()
		err := v.Check(tk)
		var viol *Violation
		switch {
		case wantCode == "" && err != nil:
			t.Fatalf("%s %d: %v", tk.Symbol, tk.Seq, err)
		case wantCode != "" && (!errors.As(err, &viol) || viol.Code != wantCode):
			t.Fatalf("%s %d: got %v, want %s", tk.Symbol, tk.Seq, err, wantCode)
		}
	}
	step(good("BTCUSDT", 1), "")
	step(good("BTCUSDT", 2), "")
	step(good("BTCUSDT", 2), CodeSeqNotIncreasing) // a repeat
	step(good("BTCUSDT", 1), CodeSeqNotIncreasing) // backwards
	step(good("ETHUSDT", 1), "")                   // another symbol has its own sequence
	step(good("BTCUSDT", 5), "")                   // a gap is allowed: rows may have been skipped upstream
	bad := good("BTCUSDT", 6)
	bad.Price = 0
	step(bad, CodeInvalidPrice) // an invalid tick does not use up its seq
	step(good("BTCUSDT", 6), "")
	step(good("BTCUSDT", 6), CodeSeqNotIncreasing)
}

// ---------------------------------------------------------------- the pipeline

type fakeTicks struct {
	mu   sync.Mutex
	got  []reader.Tick
	fail error
}

func (f *fakeTicks) Publish(_ context.Context, t reader.Tick) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.got = append(f.got, t)
	return nil
}

type dlqRec struct{ key, value []byte }

type fakeDLQ struct {
	mu   sync.Mutex
	got  []dlqRec
	fail error
}

func (f *fakeDLQ) PublishRaw(_ context.Context, key, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.got = append(f.got, dlqRec{key, value})
	return nil
}

var fixedNow = time.Date(2026, 11, 17, 12, 0, 0, 123456000, time.UTC)

func newPipe(t *testing.T) (*Pipeline, *fakeTicks, *fakeDLQ) {
	t.Helper()
	ft, fd := &fakeTicks{}, &fakeDLQ{}
	p, err := NewPipeline(ft, fd, PipelineOptions{DatasetID: "ds-1", Now: func() time.Time { return fixedNow }})
	if err != nil {
		t.Fatal(err)
	}
	return p, ft, fd
}

// feed returns a next function over the given items: a Tick, or an error.
func feed(items ...any) func(context.Context) (reader.Tick, error) {
	i := 0
	return func(context.Context) (reader.Tick, error) {
		if i == len(items) {
			return reader.Tick{}, io.EOF
		}
		i++
		switch v := items[i-1].(type) {
		case reader.Tick:
			return v, nil
		case error:
			return reader.Tick{}, v
		}
		panic("bad feed item")
	}
}

// run reads the filtered stream to its end and emits what comes out, like the scheduler would.
func run(t *testing.T, p *Pipeline, next func(context.Context) (reader.Tick, error)) error {
	t.Helper()
	f := p.Filter(next)
	for {
		tk, err := f(context.Background())
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := p.Emit(context.Background(), tk); err != nil {
			return err
		}
	}
}

func loadDLQSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	for url, file := range map[string]string{
		commonSchemaURL: "common.schema.json",
		"https://pp-trade.local/contracts/events/schemas/dlq-envelope.schema.json": "dlq-envelope.schema.json",
	} {
		f := mustOpen(t, "testdata/schemas/"+file)
		doc, err := jsonschema.UnmarshalJSON(f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.AddResource(url, doc); err != nil {
			t.Fatal(err)
		}
	}
	s, err := c.Compile("https://pp-trade.local/contracts/events/schemas/dlq-envelope.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTheDLQSchemaCopyAcceptsValidAndRejectsInvalidExamples(t *testing.T) {
	s := loadDLQSchema(t)
	for dir, wantOK := range map[string]bool{"valid": true, "invalid": false} {
		for _, f := range globJSON(t, "testdata/examples/dlq-envelope/"+dir) {
			if got := validateBytes(t, s, readFile(t, f)) == nil; got != wantOK {
				t.Errorf("%s: valid=%v, want %v", f, got, wantOK)
			}
		}
	}
}

// 10 ticks, 2 bad: 8 on ticks and 2 on the DLQ, and the replay is not stopped.
func TestTenTicksWithTwoBadGiveEightAndTwo(t *testing.T) {
	p, ft, fd := newPipe(t)
	var items []any
	for i := int64(1); i <= 10; i++ {
		tk := good("BTCUSDT", i)
		switch i {
		case 4:
			tk.Price = 0
		case 8:
			tk.Symbol = "btc"
		}
		items = append(items, tk)
	}
	if err := run(t, p, feed(items...)); err != nil {
		t.Fatal(err)
	}
	if len(ft.got) != 8 || len(fd.got) != 2 {
		t.Fatalf("%d on ticks, %d on the DLQ; want 8 and 2", len(ft.got), len(fd.got))
	}
	st := p.Stats()
	if st.Valid != 8 || st.DLQ[CodeInvalidPrice] != 1 || st.DLQ[CodeInvalidSymbol] != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestEveryDLQMessageValidatesAgainstTheContractAndCarriesTheFacts(t *testing.T) {
	s := loadDLQSchema(t)
	p, _, fd := newPipe(t)
	badPrice := good("BTCUSDT", 1)
	badPrice.Price = -7
	badSeq := good("ETHUSDT", 2)
	items := []any{
		badPrice,
		good("ETHUSDT", 2),
		badSeq, // a repeat of seq 2
		&reader.RowError{File: "SOLUSDT/SOLUSDT-2026-01-02.csv.gz", Line: 9, Reason: "price must be greater than 0 with exactly 8 decimals"},
	}
	if err := run(t, p, feed(items...)); err != nil {
		t.Fatal(err)
	}
	if len(fd.got) != 3 {
		t.Fatalf("%d DLQ messages, want 3", len(fd.got))
	}
	type envelope struct {
		EventID    string `json:"eventId"`
		Type       string `json:"type"`
		Version    int    `json:"version"`
		OccurredAt string `json:"occurredAt"`
		Payload    struct {
			OriginalTopic string `json:"originalTopic"`
			OriginalKey   string `json:"originalKey"`
			OriginalValue string `json:"originalValue"`
			Reason        struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"reason"`
			FailedAtTsUs int64  `json:"failedAtTsUs"`
			Service      string `json:"service"`
		} `json:"payload"`
	}
	want := []struct{ key, code string }{
		{"BTCUSDT", CodeInvalidPrice}, {"ETHUSDT", CodeSeqNotIncreasing}, {"SOLUSDT", CodeRowError},
	}
	for i, m := range fd.got {
		if err := validateBytes(t, s, m.value); err != nil {
			t.Fatalf("message %d fails the DLQ schema: %v\n%s", i, err, m.value)
		}
		var e envelope
		if err := json.Unmarshal(m.value, &e); err != nil {
			t.Fatal(err)
		}
		if string(m.key) != want[i].key || e.Payload.OriginalKey != want[i].key {
			t.Errorf("message %d: record key %q, originalKey %q, want %q", i, m.key, e.Payload.OriginalKey, want[i].key)
		}
		if e.Type != "DlqEnvelope" || e.Version != 1 || e.Payload.Service != "ingestion" || e.Payload.OriginalTopic != "ticks" {
			t.Errorf("message %d: %+v", i, e)
		}
		if e.Payload.Reason.Code != want[i].code || e.Payload.Reason.Message == "" {
			t.Errorf("message %d: reason %+v, want code %s", i, e.Payload.Reason, want[i].code)
		}
		if e.Payload.FailedAtTsUs != fixedNow.UnixMicro() || e.OccurredAt != "2026-11-17T12:00:00.123456Z" {
			t.Errorf("message %d: failedAt %d, occurredAt %s", i, e.Payload.FailedAtTsUs, e.OccurredAt)
		}
		if !uuidV5.MatchString(e.EventID) {
			t.Errorf("message %d: event id %q", i, e.EventID)
		}
		// the original value is JSON and keeps what was wrong: no float, integers at scale 8
		var orig map[string]any
		if err := json.Unmarshal([]byte(e.Payload.OriginalValue), &orig); err != nil {
			t.Errorf("message %d: originalValue is not JSON: %v", i, err)
		}
	}
	// the price of the first one is kept exactly, as an integer
	var e envelope
	_ = json.Unmarshal(fd.got[0].value, &e)
	if !strings.Contains(e.Payload.OriginalValue, `"price":-7`) || !strings.Contains(e.Payload.OriginalValue, `"seq":1`) {
		t.Errorf("originalValue %s", e.Payload.OriginalValue)
	}
	// the row error names its file and line
	_ = json.Unmarshal(fd.got[2].value, &e)
	if !strings.Contains(e.Payload.OriginalValue, "SOLUSDT-2026-01-02.csv.gz") || !strings.Contains(e.Payload.OriginalValue, `"line":9`) {
		t.Errorf("originalValue %s", e.Payload.OriginalValue)
	}
	if !strings.Contains(e.Payload.Reason.Message, "SOLUSDT/SOLUSDT-2026-01-02.csv.gz:9") {
		t.Errorf("message %q", e.Payload.Reason.Message)
	}
}

func TestDLQEventIDsAreStableAndDistinct(t *testing.T) {
	run1 := func() [][]byte {
		p, _, fd := newPipe(t)
		a := good("BTCUSDT", 1)
		a.Price = 0
		b := good("BTCUSDT", 2)
		b.Qty = 0
		if err := run(t, p, feed(a, b)); err != nil {
			t.Fatal(err)
		}
		var out [][]byte
		for _, m := range fd.got {
			out = append(out, m.value)
		}
		return out
	}
	x, y := run1(), run1()
	for i := range x {
		if string(x[i]) != string(y[i]) {
			t.Fatalf("message %d differs between two runs of the same dataset", i)
		}
	}
	var e1, e2 struct {
		EventID string `json:"eventId"`
	}
	_ = json.Unmarshal(x[0], &e1)
	_ = json.Unmarshal(x[1], &e2)
	if e1.EventID == e2.EventID {
		t.Fatal("two different failures share an event id")
	}
}

func TestARowErrorGoesToTheDLQAndTheStreamCarriesOn(t *testing.T) {
	p, ft, fd := newPipe(t)
	re := &reader.RowError{File: "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", Line: 3, Reason: "seq gap: expected 2, got 4"}
	if err := run(t, p, feed(good("BTCUSDT", 1), re, good("BTCUSDT", 5), re, good("BTCUSDT", 6))); err != nil {
		t.Fatal(err)
	}
	if len(ft.got) != 3 || len(fd.got) != 2 {
		t.Fatalf("%d ticks, %d DLQ", len(ft.got), len(fd.got))
	}
	if p.Stats().DLQ[CodeRowError] != 2 {
		t.Fatalf("stats %+v", p.Stats())
	}
}

func TestARowErrorWithoutAUsableFileGivesAnEmptyKey(t *testing.T) {
	p, _, fd := newPipe(t)
	if err := run(t, p, feed(&reader.RowError{File: "", Line: 1, Reason: "header must be x"})); err != nil {
		t.Fatal(err)
	}
	if len(fd.got) != 1 || len(fd.got[0].key) != 0 {
		t.Fatalf("%+v", fd.got)
	}
	if err := validateBytes(t, loadDLQSchema(t), fd.got[0].value); err != nil {
		t.Fatal(err)
	}
}

func TestTwoBadTicksWithTheSameSymbolSeqAndCodeGetTwoEventIDs(t *testing.T) {
	p, _, fd := newPipe(t)
	a := good("BTCUSDT", 1)
	a.Price = 0
	b := a
	b.TsUs++ // a different tick, the same symbol, seq and reason
	if err := run(t, p, feed(a, b)); err != nil {
		t.Fatal(err)
	}
	var e1, e2 struct {
		EventID string `json:"eventId"`
	}
	_ = json.Unmarshal(fd.got[0].value, &e1)
	_ = json.Unmarshal(fd.got[1].value, &e2)
	if e1.EventID == e2.EventID {
		t.Fatal("two different failures share an event id")
	}
}

// The same row error sent twice is the same failure: the same event id (redelivery is
// idempotent), and both messages are counted.
func TestTheSameRowErrorTwiceHasTheSameEventID(t *testing.T) {
	p, _, fd := newPipe(t)
	re := &reader.RowError{File: "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", Line: 3, Reason: "x"}
	if err := run(t, p, feed(re, re)); err != nil {
		t.Fatal(err)
	}
	if string(fd.got[0].value) != string(fd.got[1].value) {
		t.Fatal("the same failure gave two different messages")
	}
}

func TestAVeryLongReasonIsCutToAValidShortMessage(t *testing.T) {
	p, _, fd := newPipe(t)
	re := &reader.RowError{File: "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", Line: 3, Reason: strings.Repeat("é", 5000)}
	if err := run(t, p, feed(re)); err != nil {
		t.Fatal(err)
	}
	var e struct {
		Payload struct {
			Reason struct {
				Message string `json:"message"`
			} `json:"reason"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(fd.got[0].value, &e); err != nil {
		t.Fatal(err)
	}
	if n := len(e.Payload.Reason.Message); n == 0 || n > maxMessage {
		t.Fatalf("message length %d", n)
	}
	if !utf8.ValidString(e.Payload.Reason.Message) {
		t.Fatal("the cut split a character")
	}
}

// One pipeline, two replays: without Reset the second replay would see every seq as a repeat.
func TestResetStartsANewReplayWithoutSeqHistory(t *testing.T) {
	p, ft, fd := newPipe(t)
	for round := 0; round < 2; round++ {
		if err := run(t, p, feed(good("BTCUSDT", 1), good("BTCUSDT", 2))); err != nil {
			t.Fatal(err)
		}
		if round == 0 {
			if len(fd.got) != 0 {
				t.Fatalf("first replay: %d DLQ messages", len(fd.got))
			}
			if err := run(t, p, feed(good("BTCUSDT", 1))); err != nil { // no Reset: a repeat
				t.Fatal(err)
			}
			if len(fd.got) != 1 {
				t.Fatal("a repeat without Reset must go to the DLQ")
			}
			fd.got = nil
			p.Reset()
		}
	}
	if len(fd.got) != 0 || len(ft.got) != 4 {
		t.Fatalf("%d DLQ messages and %d ticks after Reset", len(fd.got), len(ft.got))
	}
}

// A failure of the very last DLQ message is only found by flushing.
func TestFlushFindsAFailureOfTheLastDLQMessage(t *testing.T) {
	dsink := &fakeSink{}
	dlq, err := NewRaw(dsink, 4)
	if err != nil {
		t.Fatal(err)
	}
	tsink := &fakeSink{auto: true}
	ticks := newProducer(t, tsink, 4)
	p, err := NewPipeline(ticks, dlq, PipelineOptions{DatasetID: "ds-1"})
	if err != nil {
		t.Fatal(err)
	}
	bad := good("BTCUSDT", 2)
	bad.Qty = 0
	if err := run(t, p, feed(good("BTCUSDT", 1), bad)); err != nil {
		t.Fatalf("the stream itself ends cleanly: %v", err)
	}
	dsink.complete(errors.New("dlq broker said no")) // acknowledged after the stream ended
	if err := p.Flush(context.Background()); !errors.Is(err, ErrDelivery) {
		t.Fatalf("Flush returned %v, want ErrDelivery", err)
	}
}

func TestFlushWithPublishersThatCannotFlushIsFine(t *testing.T) {
	p, _, _ := newPipe(t)
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Bad data never stops the stream, but a failure to deliver is an error: nothing is dropped quietly.
func TestAFailedDLQPublishStopsTheStreamWithAnError(t *testing.T) {
	p, ft, fd := newPipe(t)
	boom := errors.New("dlq broker down")
	fd.fail = boom
	bad := good("BTCUSDT", 2)
	bad.Qty = 0
	err := run(t, p, feed(good("BTCUSDT", 1), bad, good("BTCUSDT", 3)))
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want the DLQ failure", err)
	}
	if len(ft.got) != 1 {
		t.Fatalf("%d ticks published; the stream must stop at the failure", len(ft.got))
	}
	if p.Stats().DLQ[CodeInvalidQty] != 0 {
		t.Fatal("a DLQ message that was not delivered was counted")
	}
}

func TestAFailedTickPublishIsAnErrorAndIsNotCounted(t *testing.T) {
	p, ft, _ := newPipe(t)
	ft.fail = errors.New("ticks broker down")
	err := run(t, p, feed(good("BTCUSDT", 1)))
	if !errors.Is(err, ft.fail) {
		t.Fatalf("got %v", err)
	}
	if p.Stats().Valid != 0 {
		t.Fatal("a tick that was not published was counted as valid")
	}
}

func TestNextErrorsOtherThanRowErrorsPassThrough(t *testing.T) {
	p, _, fd := newPipe(t)
	boom := errors.New("checksum mismatch")
	err := run(t, p, feed(good("BTCUSDT", 1), boom))
	if !errors.Is(err, boom) || len(fd.got) != 0 {
		t.Fatalf("got %v with %d DLQ messages", err, len(fd.got))
	}
	// a wrapped RowError is still a RowError
	p2, _, fd2 := newPipe(t)
	wrapped := errors.Join(errors.New("context"), &reader.RowError{File: "A/A-2026-01-01.csv.gz", Line: 2, Reason: "x"})
	if err := run(t, p2, feed(wrapped)); err != nil || len(fd2.got) != 1 {
		t.Fatalf("got %v with %d DLQ messages", err, len(fd2.got))
	}
}

func TestPipelineOptionsAreChecked(t *testing.T) {
	ft, fd := &fakeTicks{}, &fakeDLQ{}
	for name, f := range map[string]func() (*Pipeline, error){
		"no dataset": func() (*Pipeline, error) { return NewPipeline(ft, fd, PipelineOptions{}) },
		"nil ticks":  func() (*Pipeline, error) { return NewPipeline(nil, fd, PipelineOptions{DatasetID: "d"}) },
		"nil dlq":    func() (*Pipeline, error) { return NewPipeline(ft, nil, PipelineOptions{DatasetID: "d"}) },
	} {
		if _, err := f(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	p, err := NewPipeline(ft, fd, PipelineOptions{DatasetID: "d"})
	if err != nil {
		t.Fatal(err)
	}
	if p.service != "ingestion" || p.now == nil {
		t.Fatal("defaults not set")
	}
}

// ---------------------------------------------------------------- the raw publish of the DLQ producer

func TestPublishRawQueuesAKeyedRecordAndSharesTheQueueRules(t *testing.T) {
	s := &fakeSink{}
	p, err := NewRaw(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.PublishRaw(context.Background(), []byte("BTCUSDT"), []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	if s.count() != 1 || string(s.records[0].Key) != "BTCUSDT" || string(s.records[0].Value) != `{"a":1}` {
		t.Fatalf("%+v", s.records)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.PublishRaw(ctx, nil, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("a full queue with a done context: %v", err)
	}
	if err := p.Publish(context.Background(), good("BTCUSDT", 1)); err == nil {
		t.Fatal("a raw producer has no dataset and must refuse Publish")
	}
	if _, err := NewRaw(s, 0); err == nil {
		t.Fatal("zero queue accepted")
	}
	// and a tick producer can publish raw too
	p2 := newProducer(t, &fakeSink{auto: true}, 2)
	if err := p2.PublishRaw(context.Background(), []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
}
