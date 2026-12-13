package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// recPub is the trivial fake of the ticks publisher: it records what it is given and whether the
// tick came through Publish (the dataset of the replay, so the original) or PublishAs (a copy).
type recPub struct {
	mu        sync.Mutex
	got       []pubRec
	failAfter int // fail the publish with this index (counted from 1); 0 = never
	n         int
}

type pubRec struct {
	t       reader.Tick
	dataset string // "" for Publish
}

func (r *recPub) add(t reader.Tick, ds string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n++
	if r.failAfter > 0 && r.n == r.failAfter {
		return errors.New("broker is gone")
	}
	r.got = append(r.got, pubRec{t, ds})
	return nil
}
func (r *recPub) Publish(_ context.Context, t reader.Tick) error { return r.add(t, "") }
func (r *recPub) PublishAs(_ context.Context, t reader.Tick, ds string) error {
	return r.add(t, ds)
}

func newLoadPipe(t *testing.T, n int) (*Pipeline, *recPub, *fakeDLQ) {
	t.Helper()
	rp, fd := &recPub{}, &fakeDLQ{}
	p, err := NewPipeline(rp, fd, PipelineOptions{DatasetID: "ds-1", LoadMultiplier: n, Now: func() time.Time { return fixedNow }})
	if err != nil {
		t.Fatal(err)
	}
	return p, rp, fd
}

func TestLoadModeIsOffByDefaultAndPublishesExactlyTheOriginal(t *testing.T) {
	for _, n := range []int{0, 1} {
		t.Run(fmt.Sprintf("multiplier %d", n), func(t *testing.T) {
			p, rp, _ := newLoadPipe(t, n)
			orig := good("BTCUSDT", 1)
			if err := p.Emit(context.Background(), orig); err != nil {
				t.Fatal(err)
			}
			if len(rp.got) != 1 || rp.got[0].t != orig || rp.got[0].dataset != "" {
				t.Fatalf("got %+v, want exactly the original through Publish", rp.got)
			}
			if st := p.Stats(); st.Valid != 1 || st.Synthetic != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}

func TestLoadModeEmitsTheOriginalAndNMinusOneCopiesWithTheRightSymbols(t *testing.T) {
	p, rp, _ := newLoadPipe(t, 4)
	if err := p.Emit(context.Background(), good("BTCUSDT", 7)); err != nil {
		t.Fatal(err)
	}
	var syms []string
	for _, g := range rp.got {
		syms = append(syms, g.t.Symbol)
	}
	want := []string{"BTCUSDT", "BTCUSDTX001", "BTCUSDTX002", "BTCUSDTX003"}
	if strings.Join(syms, ",") != strings.Join(want, ",") {
		t.Fatalf("symbols %v, want %v", syms, want)
	}
	if rp.got[0].dataset != "" {
		t.Fatalf("the original must keep the replay's own dataset id, got %q", rp.got[0].dataset)
	}
}

func TestLoadModeTheLargestMultiplierEndsAtX999(t *testing.T) {
	p, rp, _ := newLoadPipe(t, MaxLoadMultiplier)
	if err := p.Emit(context.Background(), good("ETHUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	if len(rp.got) != 1000 {
		t.Fatalf("%d ticks, want 1000", len(rp.got))
	}
	if last := rp.got[999].t.Symbol; last != "ETHUSDTX999" {
		t.Fatalf("last symbol %q", last)
	}
	if p.Stats().Synthetic != 999 {
		t.Fatalf("synthetic %d", p.Stats().Synthetic)
	}
}

func TestLoadModeCopiesKeepSeqTsPriceQtyAndSide(t *testing.T) {
	p, rp, _ := newLoadPipe(t, 5)
	orig := reader.Tick{Symbol: "SOLUSDT", TsUs: 1767312000123456, Seq: 42, Price: 12345678901, Qty: 987654321, Side: reader.SideSell}
	if err := p.Emit(context.Background(), orig); err != nil {
		t.Fatal(err)
	}
	for _, g := range rp.got[1:] {
		c := g.t
		if c.Seq != orig.Seq || c.TsUs != orig.TsUs || c.Price != orig.Price || c.Qty != orig.Qty || c.Side != orig.Side {
			t.Errorf("copy %s changed a field: %+v vs %+v", c.Symbol, c, orig)
		}
	}
}

func TestLoadModeCopiesCarryTheSyntheticDatasetIDAndTheOriginalDoesNot(t *testing.T) {
	p, rp, _ := newLoadPipe(t, 3)
	if err := p.Emit(context.Background(), good("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	if rp.got[0].dataset != "" {
		t.Fatalf("original dataset %q", rp.got[0].dataset)
	}
	for _, g := range rp.got[1:] {
		if g.dataset != "ds-1.synthetic" {
			t.Errorf("copy %s has dataset id %q, want ds-1.synthetic", g.t.Symbol, g.dataset)
		}
	}
}

// The real producer end: the encoded events carry the marker, the key is the copy's symbol, and
// the event ids are the ones EventID gives for the copy's own values.
func TestLoadModeEncodedCopiesAreValidTickEventsWithDistinctDeterministicIDs(t *testing.T) {
	schema := loadSchema(t)
	run := func() []Record {
		sink := &fakeSink{auto: true}
		prod, err := New(sink, Options{DatasetID: "ds-1", QueueSize: 10})
		if err != nil {
			t.Fatal(err)
		}
		p, err := NewPipeline(prod, &fakeDLQ{}, PipelineOptions{DatasetID: "ds-1", LoadMultiplier: 50})
		if err != nil {
			t.Fatal(err)
		}
		for seq := int64(1); seq <= 3; seq++ {
			if err := p.Emit(context.Background(), good("BTCUSDT", seq)); err != nil {
				t.Fatal(err)
			}
		}
		return sink.records
	}
	recs := run()
	if len(recs) != 150 {
		t.Fatalf("%d records, want 150", len(recs))
	}
	ids := map[string]bool{}
	for i, r := range recs {
		if err := validate(t, schema, r.Value); err != nil {
			t.Fatalf("record %d fails the tick schema: %v\n%s", i, err, r.Value)
		}
		var e struct {
			EventID string `json:"eventId"`
			Payload struct {
				Symbol    string `json:"symbol"`
				Seq       int64  `json:"seq"`
				DatasetID string `json:"datasetId"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(r.Value, &e); err != nil {
			t.Fatal(err)
		}
		isOriginal := e.Payload.Symbol == "BTCUSDT"
		wantDS := "ds-1.synthetic"
		if isOriginal {
			wantDS = "ds-1"
		}
		if e.Payload.DatasetID != wantDS {
			t.Errorf("%s: dataset id %q, want %q", e.Payload.Symbol, e.Payload.DatasetID, wantDS)
		}
		if string(r.Key) != e.Payload.Symbol {
			t.Errorf("key %q is not the symbol %q", r.Key, e.Payload.Symbol)
		}
		if want := EventID(wantDS, e.Payload.Symbol, e.Payload.Seq); e.EventID != want {
			t.Errorf("%s: event id %s, want %s", e.Payload.Symbol, e.EventID, want)
		}
		if ids[e.EventID] {
			t.Errorf("event id %s appears twice", e.EventID)
		}
		ids[e.EventID] = true
	}
	// a second run of the same ticks gives the same bytes
	again := run()
	for i := range recs {
		if string(recs[i].Value) != string(again[i].Value) {
			t.Fatalf("record %d differs between two runs", i)
		}
	}
}

func TestLoadModeCopiesPassTheSameValidationAsOriginals(t *testing.T) {
	for _, sym := range []string{"AB", "BTCUSDT", strings.Repeat("Z", 16), "A1"} {
		for k := 1; k < MaxLoadMultiplier; k++ {
			c := good(SyntheticSymbol(sym, k), 3)
			if err := Validate(c); err != nil {
				t.Fatalf("copy %s of %s: %v", c.Symbol, sym, err)
			}
		}
	}
}

func TestLoadModeSymbolSchemeIsOriginalPlusXAndThreeDigits(t *testing.T) {
	for _, c := range []struct {
		sym  string
		k    int
		want string
	}{{"BTCUSDT", 1, "BTCUSDTX001"}, {"BTCUSDT", 10, "BTCUSDTX010"}, {"BTCUSDT", 999, "BTCUSDTX999"}, {"AB", 123, "ABX123"}} {
		if got := SyntheticSymbol(c.sym, c.k); got != c.want {
			t.Errorf("SyntheticSymbol(%q, %d) = %q, want %q", c.sym, c.k, got, c.want)
		}
	}
}

// Copies are new symbols, so each has its own seq history: through the real Filter, a stream with
// rising seq per symbol and a multiplier never meets the gap check and never goes to the DLQ.
func TestLoadModeCopiesDoNotTripTheSeqCheckOrGoToTheDLQ(t *testing.T) {
	p, rp, fd := newLoadPipe(t, 10)
	ticks := []reader.Tick{good("BTCUSDT", 1), good("ETHUSDT", 1), good("BTCUSDT", 2), good("ETHUSDT", 2), good("BTCUSDT", 3)}
	i := 0
	next := func(context.Context) (reader.Tick, error) {
		if i == len(ticks) {
			return reader.Tick{}, io.EOF
		}
		i++
		return ticks[i-1], nil
	}
	filtered := p.Filter(next)
	for {
		tk, err := filtered(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Emit(context.Background(), tk); err != nil {
			t.Fatal(err)
		}
	}
	if len(fd.got) != 0 || len(p.Stats().DLQ) != 0 {
		t.Fatalf("%d DLQ messages", len(fd.got))
	}
	if len(rp.got) != 50 || p.Stats().Valid != 5 || p.Stats().Synthetic != 45 {
		t.Fatalf("published %d, stats %+v", len(rp.got), p.Stats())
	}
}

func TestLoadModeRefusesASymbolThatCannotTakeTheSuffix(t *testing.T) {
	long := strings.Repeat("A", 17) // 17 + 4 = 21
	fits := strings.Repeat("A", 16) // 16 + 4 = 20
	if err := CheckLoadSymbols([]string{"BTCUSDT", fits}, 5); err != nil {
		t.Fatalf("a 16-letter symbol fits: %v", err)
	}
	err := CheckLoadSymbols([]string{"BTCUSDT", long}, 5)
	if err == nil || !strings.Contains(err.Error(), long) {
		t.Fatalf("want an error naming %s, got %v", long, err)
	}
	if err := CheckLoadSymbols([]string{long}, 1); err != nil {
		t.Fatalf("with the mode off nothing is refused: %v", err)
	}
	// and the pipeline itself never publishes an invalid copy
	p, rp, _ := newLoadPipe(t, 3)
	err = p.Emit(context.Background(), good(long, 1))
	if err == nil || !strings.Contains(err.Error(), long) {
		t.Fatalf("Emit: want an error naming %s, got %v", long, err)
	}
	for _, g := range rp.got {
		if g.t.Symbol != long {
			t.Fatalf("an invalid copy %q was published", g.t.Symbol)
		}
	}
}

func TestLoadModeCountsOnlyTheCopiesInTheSyntheticCounter(t *testing.T) {
	p, _, _ := newLoadPipe(t, 6)
	for seq := int64(1); seq <= 4; seq++ {
		if err := p.Emit(context.Background(), good("BTCUSDT", seq)); err != nil {
			t.Fatal(err)
		}
	}
	if st := p.Stats(); st.Valid != 4 || st.Synthetic != 20 {
		t.Fatalf("stats %+v, want 4 valid and 20 synthetic", st)
	}
}

func TestLoadModeAFailedCopyEndsTheStreamWithAnErrorAndCountsWhatWasQueued(t *testing.T) {
	p, rp, _ := newLoadPipe(t, 5)
	rp.failAfter = 3 // the original and one copy go through, the second copy fails
	err := p.Emit(context.Background(), good("BTCUSDT", 1))
	if err == nil || !strings.Contains(err.Error(), "broker is gone") {
		t.Fatalf("got %v", err)
	}
	if st := p.Stats(); st.Valid != 1 || st.Synthetic != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestLoadModePipelineOptionsAreChecked(t *testing.T) {
	for _, n := range []int{-1, MaxLoadMultiplier + 1} {
		if _, err := NewPipeline(&recPub{}, &fakeDLQ{}, PipelineOptions{DatasetID: "d", LoadMultiplier: n}); err == nil {
			t.Errorf("multiplier %d accepted", n)
		}
	}
	// a publisher that cannot publish under another dataset id cannot take part in load mode
	if _, err := NewPipeline(&fakeTicks{}, &fakeDLQ{}, PipelineOptions{DatasetID: "d", LoadMultiplier: 2}); err == nil {
		t.Error("a ticks publisher without PublishAs was accepted with a multiplier")
	}
	if _, err := NewPipeline(&fakeTicks{}, &fakeDLQ{}, PipelineOptions{DatasetID: "d", LoadMultiplier: 1}); err != nil {
		t.Errorf("multiplier 1 needs no PublishAs: %v", err)
	}
}

func TestPublishAsEncodesUnderTheGivenDatasetAndPublishIsUnchanged(t *testing.T) {
	sink := &fakeSink{auto: true}
	prod, err := New(sink, Options{DatasetID: "ds-1", QueueSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := prod.PublishAs(context.Background(), good("BTCUSDTX001", 1), "ds-1.synthetic"); err != nil {
		t.Fatal(err)
	}
	if err := prod.Publish(context.Background(), good("BTCUSDT", 1)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(sink.records[0].Value), `"datasetId":"ds-1.synthetic"`) || !strings.Contains(string(sink.records[1].Value), `"datasetId":"ds-1"`) {
		t.Fatalf("%s\n%s", sink.records[0].Value, sink.records[1].Value)
	}
	if err := prod.PublishAs(context.Background(), good("BTCUSDT", 2), ""); err == nil {
		t.Fatal("an empty dataset id was accepted")
	}
	raw, _ := NewRaw(&fakeSink{auto: true}, 1)
	if err := raw.PublishAs(context.Background(), good("BTCUSDT", 1), "x"); err == nil {
		t.Fatal("a producer made with NewRaw published a tick")
	}
}

// ---------------------------------------------------------------- throughput (part 5)

// BenchmarkLoadModeMultiplyAndEncode drives the whole multiplication path (copy, validation by
// the encoder, JSON, event id, the producer's queue) into a sink that acknowledges at once, so
// what is measured is this service's own cost per tick and not Kafka. It fails below 100,000
// ticks per second, the target of E13.5. Run it without -race:
//
//	go test -run '^$' -bench LoadMode -benchtime 3s ./internal/publish/
func BenchmarkLoadModeMultiplyAndEncode(b *testing.B) {
	const multiplier = 100
	prod, err := New(discardSink{}, Options{DatasetID: "bench-1", QueueSize: 10000})
	if err != nil {
		b.Fatal(err)
	}
	p, err := NewPipeline(prod, &fakeDLQ{}, PipelineOptions{DatasetID: "bench-1", LoadMultiplier: multiplier})
	if err != nil {
		b.Fatal(err)
	}
	syms := []string{"BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	var sent int64
	for i := 0; sent < int64(b.N); i++ {
		tk := good(syms[i%len(syms)], int64(i/len(syms))+1)
		if err := p.Emit(ctx, tk); err != nil {
			b.Fatal(err)
		}
		sent += multiplier
	}
	elapsed := time.Since(start)
	rate := float64(sent) / elapsed.Seconds()
	b.ReportMetric(rate, "ticks/s")
	if rate < 100_000 {
		b.Fatalf("%.0f ticks per second, want at least 100000", rate)
	}
}

// discardSink acknowledges every record at once and keeps nothing: the fake stays trivial.
type discardSink struct{}

func (discardSink) Produce(_ context.Context, _ Record, done func(error)) { done(nil) }
func (discardSink) Flush(context.Context) error                           { return nil }
func (discardSink) Close()                                                {}

func TestLoadModeRefusesARealSymbolThatACopyWouldCollideWith(t *testing.T) {
	// copy 1 of AB is ABX001, a real symbol here: refused while the multiplier makes copy 1
	err := CheckLoadSymbols([]string{"AB", "ABX001"}, 2)
	if err == nil || !strings.Contains(err.Error(), `"ABX001"`) {
		t.Fatalf("got %v, want a refusal naming ABX001", err)
	}
	// ABX005 is only reached from a multiplier of 6
	if err := CheckLoadSymbols([]string{"AB", "ABX005"}, 5); err != nil {
		t.Fatalf("multiplier 5 never makes ABX005, got %v", err)
	}
	if err := CheckLoadSymbols([]string{"AB", "ABX005"}, 6); err == nil {
		t.Fatal("multiplier 6 makes ABX005: want a refusal")
	}
	// the shape alone is fine when its stem is not a symbol of the dataset
	if err := CheckLoadSymbols([]string{"CDX001", "AB"}, 10); err != nil {
		t.Fatalf("CDX001 has no stem CD in the dataset, got %v", err)
	}
}
