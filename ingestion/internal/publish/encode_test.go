package publish

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

const (
	tickSchemaURL   = "https://pp-trade.local/contracts/events/schemas/tick.v1.schema.json"
	commonSchemaURL = "https://pp-trade.local/contracts/events/schemas/common.schema.json"
)

func loadSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	c := jsonschema.NewCompiler()
	c.AssertFormat() // uuid and date-time are checked, not just annotated
	for url, file := range map[string]string{
		commonSchemaURL: "common.schema.json",
		tickSchemaURL:   "tick.v1.schema.json",
	} {
		f, err := os.Open(filepath.Join("testdata", "schemas", file))
		if err != nil {
			t.Fatal(err)
		}
		doc, err := jsonschema.UnmarshalJSON(f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.AddResource(url, doc); err != nil {
			t.Fatal(err)
		}
	}
	s, err := c.Compile(tickSchemaURL)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func validate(t *testing.T, s *jsonschema.Schema, doc []byte) error {
	t.Helper()
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		t.Fatalf("not JSON: %v", err)
	}
	return s.Validate(v)
}

func sampleTick() reader.Tick {
	return reader.Tick{Symbol: "BTCUSDT", TsUs: 1767323045000000, Seq: 1, Price: 6543210000000, Qty: 1000000, Side: reader.SideBuy}
}

// The schema the encoder is held to is the contract's, copied here: the valid examples pass it
// and the invalid ones fail it, so a pass of an encoded event means something.
func TestTheSchemaCopyAcceptsValidAndRejectsInvalidExamples(t *testing.T) {
	s := loadSchema(t)
	for dir, wantOK := range map[string]bool{"valid": true, "invalid": false} {
		files, err := filepath.Glob(filepath.Join("testdata", "examples", dir, "*.json"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no %s examples (%v)", dir, err)
		}
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if got := validate(t, s, b) == nil; got != wantOK {
				t.Errorf("%s: valid=%v, want %v", f, got, wantOK)
			}
		}
	}
}

// Every valid example is re-created from its own fields: the encoded event equals the example,
// but for the eventId (the contract's examples carry arbitrary ids; ours is deterministic).
func TestEncodeReproducesTheValidExamples(t *testing.T) {
	s := loadSchema(t)
	files, _ := filepath.Glob(filepath.Join("testdata", "examples", "valid", "*.json"))
	if len(files) < 2 {
		t.Fatalf("expected the contract's valid examples, found %d", len(files))
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var ex struct {
			OccurredAt string `json:"occurredAt"`
			Payload    struct {
				Symbol    string `json:"symbol"`
				TsUs      int64  `json:"tsUs"`
				Seq       int64  `json:"seq"`
				Price     string `json:"price"`
				Qty       string `json:"qty"`
				Side      string `json:"side"`
				DatasetID string `json:"datasetId"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(raw, &ex); err != nil {
			t.Fatal(err)
		}
		price, ok1 := scaled(ex.Payload.Price)
		qty, ok2 := scaled(ex.Payload.Qty)
		if !ok1 || !ok2 {
			t.Fatalf("%s: example price or qty not at scale 8", f)
		}
		side := map[string]reader.Side{"buy": reader.SideBuy, "sell": reader.SideSell, "unknown": reader.SideUnknown}[ex.Payload.Side]
		got, err := Encode(reader.Tick{Symbol: ex.Payload.Symbol, TsUs: ex.Payload.TsUs, Seq: ex.Payload.Seq, Price: price, Qty: qty, Side: side}, ex.Payload.DatasetID)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		if err := validate(t, s, got); err != nil {
			t.Fatalf("%s: encoded event fails the schema: %v\n%s", f, err, got)
		}
		var a, b map[string]any
		_ = json.Unmarshal(raw, &a)
		_ = json.Unmarshal(got, &b)
		delete(a, "eventId")
		delete(b, "eventId")
		na, _ := json.Marshal(a)
		nb, _ := json.Marshal(b)
		if !bytes.Equal(na, nb) {
			t.Fatalf("%s:\nexample %s\nencoded %s", f, na, nb)
		}
	}
}

// scaled parses "123.45600000" into an integer at scale 8 with string and integer arithmetic.
func scaled(s string) (int64, bool) {
	whole, frac, ok := strings.Cut(s, ".")
	if !ok || len(frac) != 8 {
		return 0, false
	}
	var n int64
	for _, c := range whole + frac {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	return n, true
}

func TestEncodeOccurredAtIsTheTicksOwnTimeWithMicroseconds(t *testing.T) {
	cases := map[int64]string{
		1767323045000000: "2026-01-02T03:04:05Z",
		1767323045000001: "2026-01-02T03:04:05.000001Z",
		1767323045123450: "2026-01-02T03:04:05.12345Z",
		0:                "1970-01-01T00:00:00Z",
	}
	for ts, want := range cases {
		tk := sampleTick()
		tk.TsUs = ts
		b, err := Encode(tk, "ds")
		if err != nil {
			t.Fatal(err)
		}
		var e struct {
			OccurredAt string `json:"occurredAt"`
			Payload    struct {
				TsUs int64 `json:"tsUs"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(b, &e); err != nil {
			t.Fatal(err)
		}
		if e.OccurredAt != want || e.Payload.TsUs != ts {
			t.Errorf("ts %d: occurredAt %q, tsUs %d; want %q", ts, e.OccurredAt, e.Payload.TsUs, want)
		}
	}
}

func TestEncodePricesAndQuantitiesAreEightDecimalStringsFromIntegers(t *testing.T) {
	cases := []struct {
		v    int64
		want string
	}{
		{1, "0.00000001"}, {100000000, "1.00000000"}, {6543210000000, "65432.10000000"},
		{9223372036854775807, "92233720368.54775807"}, {50, "0.00000050"},
	}
	s := loadSchema(t)
	for _, c := range cases {
		tk := sampleTick()
		tk.Price, tk.Qty = c.v, c.v
		b, err := Encode(tk, "ds")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"price":"`+c.want+`"`) || !strings.Contains(string(b), `"qty":"`+c.want+`"`) {
			t.Errorf("%d: %s", c.v, b)
		}
		if err := validate(t, s, b); err != nil {
			t.Errorf("%d: %v", c.v, err)
		}
	}
}

func TestEncodeEveryRandomTickValidatesAgainstTheSchema(t *testing.T) {
	s := loadSchema(t)
	sides := []reader.Side{reader.SideBuy, reader.SideSell, reader.SideUnknown}
	for i := int64(1); i <= 300; i++ {
		tk := reader.Tick{Symbol: []string{"BTCUSDT", "ETHUSDT", "AB"}[i%3], TsUs: 1767312000000000 + i*7919,
			Seq: i, Price: i * 12345679, Qty: i * 3, Side: sides[i%3]}
		b, err := Encode(tk, "ds-1")
		if err != nil {
			t.Fatal(err)
		}
		if err := validate(t, s, b); err != nil {
			t.Fatalf("tick %+v: %v\n%s", tk, err, b)
		}
	}
}

var uuidV5 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestEventIDIsAStableUUIDv5OfDatasetSymbolSeq(t *testing.T) {
	a := EventID("ds", "BTCUSDT", 7)
	if !uuidV5.MatchString(a) {
		t.Fatalf("%q is not a UUIDv5", a)
	}
	if a != EventID("ds", "BTCUSDT", 7) {
		t.Fatal("not stable")
	}
	seen := map[string]string{a: "base"}
	for name, id := range map[string]string{
		"dataset": EventID("ds2", "BTCUSDT", 7), "symbol": EventID("ds", "ETHUSDT", 7), "seq": EventID("ds", "BTCUSDT", 8),
		"no ambiguity between fields": EventID("ds", "BTCUSDT1", 7), "and again": EventID("ds1", "BTCUSDT", 7),
	} {
		if prev, dup := seen[id]; dup {
			t.Errorf("%s collides with %s", name, prev)
		}
		seen[id] = name
	}
	// fixed forever (and the same as Python uuid.uuid5 gives): a replay of the same dataset must give the same ids
	if want := "bed3d32e-a121-5e99-aa81-51fe1ec148c3"; a != want {
		t.Logf("pinned id for (ds, BTCUSDT, 7) is %s", a)
		t.Fatalf("event id changed: got %s, want %s", a, want)
	}
}

func TestEncodeIsDeterministicAndKeepsSeq(t *testing.T) {
	tk := sampleTick()
	tk.Seq = 987654321
	a, _ := Encode(tk, "ds")
	b, _ := Encode(tk, "ds")
	if !bytes.Equal(a, b) {
		t.Fatal("same tick, different bytes")
	}
	if !strings.Contains(string(a), `"seq":987654321`) {
		t.Fatalf("seq changed: %s", a)
	}
}

func TestEncodeRefusesWhatTheSchemaWouldRefuse(t *testing.T) {
	bad := map[string]func(*reader.Tick){
		"empty symbol":   func(t *reader.Tick) { t.Symbol = "" },
		"lower symbol":   func(t *reader.Tick) { t.Symbol = "btcusdt" },
		"long symbol":    func(t *reader.Tick) { t.Symbol = strings.Repeat("A", 21) },
		"negative ts":    func(t *reader.Tick) { t.TsUs = -1 },
		"zero seq":       func(t *reader.Tick) { t.Seq = 0 },
		"zero price":     func(t *reader.Tick) { t.Price = 0 },
		"negative price": func(t *reader.Tick) { t.Price = -5 },
		"zero qty":       func(t *reader.Tick) { t.Qty = 0 },
		"unknown side":   func(t *reader.Tick) { t.Side = reader.Side(9) },
		"symbol quote":   func(t *reader.Tick) { t.Symbol = `A"B` },
		"symbol newline": func(t *reader.Tick) { t.Symbol = "AB\n" },
		"year 10000":     func(t *reader.Tick) { t.TsUs = 253402300800000000 },
		"huge ts":        func(t *reader.Tick) { t.TsUs = 9223372036854775807 },
	}
	for name, f := range bad {
		tk := sampleTick()
		f(&tk)
		if b, err := Encode(tk, "ds"); err == nil {
			t.Errorf("%s: accepted: %s", name, b)
		}
	}
	if _, err := Encode(sampleTick(), ""); err == nil {
		t.Error("empty dataset id accepted")
	}
	if _, err := Encode(sampleTick(), "ds\"x"); err != nil {
		t.Errorf("a dataset id with a quote must be escaped, not refused: %v", err)
	}
}

func TestEncodeEscapesTheDatasetID(t *testing.T) {
	b, err := Encode(sampleTick(), "a\"b\\c\n")
	if err != nil {
		t.Fatal(err)
	}
	var e struct {
		Payload struct {
			DatasetID string `json:"datasetId"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, b)
	}
	if e.Payload.DatasetID != "a\"b\\c\n" {
		t.Fatalf("got %q", e.Payload.DatasetID)
	}
}
