package quality

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

var wallClock = time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC) // the injected "now"

func us(t time.Time) int64 { return t.UnixMicro() }

func tick(ts int64) consume.Tick {
	return consume.Tick{Symbol: "BTCUSDT", TsUs: ts, Seq: 1, Price: 100_000_000, Qty: 100_000_000, Side: "buy", DatasetID: "d"}
}

func rules() Rules { return Rules{Now: func() time.Time { return wallClock }} }

func TestEveryRuleHasItsOwnCase(t *testing.T) {
	genesis := time.Date(2009, 1, 3, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		tick consume.Tick
		code string // "" means accepted
	}{
		{"a normal tick", tick(us(wallClock)), ""},
		{"price zero", func() consume.Tick { x := tick(us(wallClock)); x.Price = 0; return x }(), CodePriceNotPositive},
		{"price negative", func() consume.Tick { x := tick(us(wallClock)); x.Price = -1; return x }(), CodePriceNotPositive},
		{"price one unit", func() consume.Tick { x := tick(us(wallClock)); x.Price = 1; return x }(), ""},
		{"qty zero", func() consume.Tick { x := tick(us(wallClock)); x.Qty = 0; return x }(), CodeQtyNotPositive},
		{"qty negative", func() consume.Tick { x := tick(us(wallClock)); x.Qty = -5; return x }(), CodeQtyNotPositive},
		{"qty one unit", func() consume.Tick { x := tick(us(wallClock)); x.Qty = 1; return x }(), ""},
		{"the epoch", tick(0), CodeTimestampTooOld},
		{"one microsecond before 2009-01-03", tick(us(genesis) - 1), CodeTimestampTooOld},
		{"exactly 2009-01-03 is accepted", tick(us(genesis)), ""},
		{"an old replay dataset (2017) is valid", tick(us(time.Date(2017, 8, 17, 4, 0, 0, 0, time.UTC))), ""},
		{"exactly one day ahead is accepted", tick(us(wallClock.Add(24 * time.Hour))), ""},
		{"one microsecond past one day ahead", tick(us(wallClock.Add(24*time.Hour)) + 1), CodeTimestampTooFarAhead},
		{"year 9000", tick(us(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC))), CodeTimestampTooFarAhead},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := rules().Check(c.tick)
			switch {
			case c.code == "" && got != nil:
				t.Fatalf("refused: %+v", got)
			case c.code != "" && got == nil:
				t.Fatalf("accepted, want %s", c.code)
			case c.code != "" && (got.Code != c.code || got.Message == ""):
				t.Fatalf("got %+v, want code %s with a message", got, c.code)
			}
		})
	}
}

func TestTheBoundsAreConfigurableAndTheWallClockIsInjected(t *testing.T) {
	r := Rules{MinTsUs: 1_000, MaxAhead: time.Minute, Now: func() time.Time { return time.UnixMicro(5_000_000) }}
	if r.Check(tick(999)) == nil || r.Check(tick(1_000)) != nil {
		t.Fatal("the lower bound is not the configured one")
	}
	if r.Check(tick(5_000_000+60_000_000)) != nil || r.Check(tick(5_000_000+60_000_001)) == nil {
		t.Fatal("the upper bound is not the configured one")
	}
}

func TestACheckerWithNoClockUsesTheWallClock(t *testing.T) {
	var r Rules // all defaults
	if r.Check(tick(us(time.Now()))) != nil {
		t.Fatal("a tick of this moment was refused")
	}
	if r.Check(tick(us(time.Now().Add(48*time.Hour)))) == nil {
		t.Fatal("a tick two days ahead was accepted")
	}
}

// ---- the DLQ publisher ----

type published struct {
	topic string
	key   []byte
	value []byte
}

type fakeProducer struct {
	got  []published
	fail error
}

func (f *fakeProducer) Publish(_ context.Context, topic string, key, value []byte) error {
	if f.fail != nil {
		return f.fail
	}
	f.got = append(f.got, published{topic, key, value})
	return nil
}

func dlq(p Producer, reg prometheus.Registerer) *DLQ {
	return NewDLQ(DLQConfig{Producer: p, Now: func() time.Time { return wallClock }, Metrics: NewMetrics(reg)})
}

func schemaOf(t *testing.T) *jsonschema.Schema {
	t.Helper()
	dir := contractsDir(t)
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	for _, f := range []string{"common.schema.json", "dlq-envelope.schema.json"} {
		raw, err := os.ReadFile(filepath.Join(dir, f))
		if err != nil {
			t.Fatal(err)
		}
		var doc any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if err := c.AddResource("https://pp-trade.local/contracts/events/schemas/"+f, doc); err != nil {
			t.Fatal(err)
		}
	}
	s, err := c.Compile("https://pp-trade.local/contracts/events/schemas/dlq-envelope.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// contractsDir finds the umbrella's contracts/events/schemas (this repo is cloned inside it).
func contractsDir(t *testing.T) string {
	t.Helper()
	dir, _ := os.Getwd()
	for i := 0; i < 8; i++ {
		for _, rel := range []string{"contracts/events/schemas", "../contracts/events/schemas"} {
			p := filepath.Join(dir, rel)
			if _, err := os.Stat(filepath.Join(p, "dlq-envelope.schema.json")); err == nil {
				return p
			}
		}
		dir = filepath.Dir(dir)
	}
	t.Fatal("contracts/events/schemas not found")
	return ""
}

func decodeEnvelope(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestADlqMessageValidatesAgainstThePinnedSchemaAndKeepsTheOriginal(t *testing.T) {
	schema := schemaOf(t)
	p := &fakeProducer{}
	d := dlq(p, prometheus.NewRegistry())
	original := consume.Rejected{
		Record: consume.Record{Topic: "ticks", Partition: 2, Offset: 77, Key: []byte("BTCUSDT"), Value: []byte(`{"eventId":"x","note":"héllo ✓"}`)},
		Code:   CodePriceNotPositive, Reason: "price is 0",
	}
	if err := d.Reject(context.Background(), original); err != nil {
		t.Fatal(err)
	}
	if len(p.got) != 1 {
		t.Fatalf("published %d", len(p.got))
	}
	m := p.got[0]
	if m.topic != "ticks.dlq" || string(m.key) != "BTCUSDT" {
		t.Fatalf("topic %q key %q: the DLQ record keeps the original key (topics.yaml)", m.topic, m.key)
	}
	doc := decodeEnvelope(t, m.value)
	if err := schema.Validate(doc); err != nil {
		t.Fatalf("not a valid DlqEnvelope: %v\n%s", err, m.value)
	}
	payload := doc["payload"].(map[string]any)
	if payload["service"] != "tick-writer" || payload["originalTopic"] != "ticks" || payload["originalKey"] != "BTCUSDT" || payload["originalValue"] != string(original.Value) {
		t.Fatalf("payload %v", payload)
	}
	reason := payload["reason"].(map[string]any)
	if reason["code"] != CodePriceNotPositive || reason["message"] != "price is 0" {
		t.Fatalf("reason %v", reason)
	}
	if payload["failedAtTsUs"].(json.Number).String() != strconv.FormatInt(us(wallClock), 10) {
		t.Fatalf("failedAtTsUs %v", payload["failedAtTsUs"])
	}
	if doc["occurredAt"] != "2026-11-22T12:00:00Z" || doc["type"] != "DlqEnvelope" {
		t.Fatalf("envelope %v", doc)
	}
}

func TestEveryRejectionCodeProducesAValidMessage(t *testing.T) {
	schema := schemaOf(t)
	for _, code := range []string{consume.CodeInvalidTick, CodePriceNotPositive, CodeQtyNotPositive, CodeTimestampTooOld, CodeTimestampTooFarAhead} {
		p := &fakeProducer{}
		if err := dlq(p, prometheus.NewRegistry()).Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: []byte("x")}, Code: code, Reason: "why"}); err != nil {
			t.Fatal(err)
		}
		if err := schema.Validate(decodeEnvelope(t, p.got[0].value)); err != nil {
			t.Fatalf("%s: %v", code, err)
		}
	}
}

func TestAMalformedJsonPayloadIsKeptByteForByte(t *testing.T) {
	schema := schemaOf(t)
	p := &fakeProducer{}
	raw := []byte("{\"symbol\": \"BTCUSDT\", \"tsUs\": 12,, }") // not JSON
	err := dlq(p, prometheus.NewRegistry()).Reject(context.Background(), consume.Rejected{
		Record: consume.Record{Topic: "ticks", Key: nil, Value: raw}, Code: consume.CodeInvalidTick, Reason: "not a valid Tick v1 event: invalid character ','",
	})
	if err != nil {
		t.Fatal(err)
	}
	doc := decodeEnvelope(t, p.got[0].value)
	if err := schema.Validate(doc); err != nil {
		t.Fatal(err)
	}
	if doc["payload"].(map[string]any)["originalValue"] != string(raw) {
		t.Fatal("the original payload was changed")
	}
	if doc["payload"].(map[string]any)["originalKey"] != "" {
		t.Fatal("a missing key is the empty string")
	}
}

func TestBytesThatAreNotUtf8AreKeptAsBase64WithAPrefix(t *testing.T) {
	schema := schemaOf(t)
	p := &fakeProducer{}
	raw := []byte{0xff, 0xfe, 'x', 0x00, 0x80}
	if err := dlq(p, prometheus.NewRegistry()).Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: raw}, Code: consume.CodeInvalidTick, Reason: "binary"}); err != nil {
		t.Fatal(err)
	}
	doc := decodeEnvelope(t, p.got[0].value)
	if err := schema.Validate(doc); err != nil {
		t.Fatal(err)
	}
	want := "base64:" + base64.StdEncoding.EncodeToString(raw)
	if got := doc["payload"].(map[string]any)["originalValue"]; got != want {
		t.Fatalf("got %v, want %s: the original bytes must be recoverable", got, want)
	}
}

func TestAnEmptyReasonStillMakesAValidMessage(t *testing.T) {
	schema := schemaOf(t)
	p := &fakeProducer{}
	if err := dlq(p, prometheus.NewRegistry()).Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(decodeEnvelope(t, p.got[0].value)); err != nil {
		t.Fatalf("the schema needs a non-empty code and message: %v", err)
	}
}

func TestAFailedPublishIsAnErrorAndIsNotCounted(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	d := NewDLQ(DLQConfig{Producer: &fakeProducer{fail: errors.New("broker down")}, Now: func() time.Time { return wallClock }, Metrics: m})
	err := d.Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: []byte("x")}, Code: CodeQtyNotPositive, Reason: "r"})
	if err == nil {
		t.Fatal("a DLQ publish that failed was reported as done: the batch would be committed and the message lost")
	}
	if got := testutil.ToFloat64(m.Rejected.WithLabelValues(CodeQtyNotPositive)); got != 0 {
		t.Fatalf("counted %v failed publishes as rejected", got)
	}
	if got := testutil.ToFloat64(m.PublishFailures); got != 1 {
		t.Fatalf("publish failures %v", got)
	}
}

func TestCountersAreByReason(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	d := NewDLQ(DLQConfig{Producer: &fakeProducer{}, Now: func() time.Time { return wallClock }, Metrics: m})
	for _, code := range []string{CodePriceNotPositive, CodePriceNotPositive, consume.CodeInvalidTick} {
		if err := d.Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: []byte("x")}, Code: code, Reason: "r"}); err != nil {
			t.Fatal(err)
		}
	}
	if testutil.ToFloat64(m.Rejected.WithLabelValues(CodePriceNotPositive)) != 2 || testutil.ToFloat64(m.Rejected.WithLabelValues(consume.CodeInvalidTick)) != 1 {
		t.Fatal("the counters do not match what was published")
	}
}

func TestADifferentTopicIsUsedWhenConfigured(t *testing.T) {
	p := &fakeProducer{}
	d := NewDLQ(DLQConfig{Producer: p, Topic: "other.dlq", Now: func() time.Time { return wallClock }})
	if err := d.Reject(context.Background(), consume.Rejected{Record: consume.Record{Topic: "ticks", Value: []byte("x")}, Code: "c", Reason: "r"}); err != nil {
		t.Fatal(err)
	}
	if p.got[0].topic != "other.dlq" {
		t.Fatalf("topic %q", p.got[0].topic)
	}
}
