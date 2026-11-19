package consume

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readAll(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("testdata", "tick.v1", dir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no examples in %s: %v", dir, err)
	}
	out := map[string][]byte{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		out[filepath.Base(f)] = b
	}
	return out
}

func TestEveryValidExampleDecodes(t *testing.T) {
	for name, b := range readAll(t, "valid") {
		tick, err := Decode(b)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if tick.Symbol == "" || tick.Price <= 0 || tick.Qty <= 0 || tick.Seq < 1 || tick.DatasetID != "sample-v1" {
			t.Fatalf("%s: %+v", name, tick)
		}
	}
}

func TestValidExampleValuesAreExact(t *testing.T) {
	tick, err := Decode(readAll(t, "valid")["1.json"])
	if err != nil {
		t.Fatal(err)
	}
	if tick.Price != 6543210000000 || tick.Qty != 1000000 || tick.TsUs != 1767323045000000 || tick.Seq != 1 || tick.Side != "buy" {
		t.Fatalf("%+v", tick)
	}
}

func TestEveryInvalidExampleIsRefused(t *testing.T) {
	for name, b := range readAll(t, "invalid") {
		if _, err := Decode(b); !errors.Is(err, ErrNotATick) {
			t.Errorf("%s: err %v; want ErrNotATick", name, err)
		}
	}
}

func event(payload string) []byte {
	return []byte(`{"eventId":"0e4d8fc8-3f37-4d39-b55e-1605df1da302","type":"Tick","version":1,"occurredAt":"2026-01-02T03:04:05Z","payload":` + payload + `}`)
}

const goodPayload = `{"symbol":"BTCUSDT","tsUs":1767323045000000,"seq":1,"price":"65432.10000000","qty":"0.01000000","side":"buy","datasetId":"d"}`

func TestRefusedMessages(t *testing.T) {
	good := string(event(goodPayload))
	cases := map[string][]byte{
		"empty":                 nil,
		"not json":              []byte("tick"),
		"two events":            []byte(good + good),
		"a second version":      []byte(strings.Replace(good, `"version":1`, `"version":2`, 1)),
		"another type":          []byte(strings.Replace(good, `"Tick"`, `"Quote"`, 1)),
		"event id not a uuid":   []byte(strings.Replace(good, "0e4d8fc8-3f37-4d39-b55e-1605df1da302", "nope", 1)),
		"bad time":              []byte(strings.Replace(good, "2026-01-02T03:04:05Z", "yesterday", 1)),
		"price zero":            event(strings.Replace(goodPayload, "65432.10000000", "0.00000000", 1)),
		"qty zero":              event(strings.Replace(goodPayload, "0.01000000", "0.00000000", 1)),
		"price 9 decimals":      event(strings.Replace(goodPayload, "65432.10000000", "1.123456789", 1)),
		"price negative":        event(strings.Replace(goodPayload, "65432.10000000", "-1.00000000", 1)),
		"price overflows int64": event(strings.Replace(goodPayload, "65432.10000000", "92233720369.00000000", 1)),
		"seq 0":                 event(strings.Replace(goodPayload, `"seq":1`, `"seq":0`, 1)),
		"tsUs negative":         event(strings.Replace(goodPayload, `1767323045000000`, `-1`, 1)),
		"lower-case symbol":     event(strings.Replace(goodPayload, "BTCUSDT", "btcusdt", 1)),
		"empty dataset":         event(strings.Replace(goodPayload, `"datasetId":"d"`, `"datasetId":""`, 1)),
		"null payload":          event("null"),
		"null field":            event(strings.Replace(goodPayload, `"seq":1`, `"seq":null`, 1)),
	}
	for name, b := range cases {
		if _, err := Decode(b); !errors.Is(err, ErrNotATick) {
			t.Errorf("%s: err %v; want ErrNotATick", name, err)
		}
	}
	if _, err := Decode([]byte(good)); err != nil {
		t.Fatalf("the base event must decode: %v", err)
	}
}

func TestLargestAcceptedPrice(t *testing.T) {
	tick, err := Decode(event(strings.Replace(goodPayload, "65432.10000000", "92233720368.54775807", 1)))
	if err != nil || tick.Price != 9223372036854775807 {
		t.Fatalf("%+v %v", tick, err)
	}
}

func TestMoreRefusedMessages(t *testing.T) {
	good := string(event(goodPayload))
	cases := map[string][]byte{
		"a stray closing brace":   []byte(good + "}"),
		"a stray closing bracket": []byte(good + "]"),
		"trailing text":           []byte(good + " x"),
		"NUL in the dataset id":   event(strings.Replace(goodPayload, `"datasetId":"d"`, `"datasetId":"a\u0000b"`, 1)),
		"a time after year 9999":  event(strings.Replace(goodPayload, `1767323045000000`, `253402300800000000`, 1)),
	}
	for name, b := range cases {
		if _, err := Decode(b); !errors.Is(err, ErrNotATick) {
			t.Errorf("%s: err %v; want ErrNotATick", name, err)
		}
	}
	if _, err := Decode([]byte(good + "\n")); err != nil {
		t.Fatalf("a trailing newline must be fine: %v", err)
	}
	if _, err := Decode(event(strings.Replace(goodPayload, `1767323045000000`, `253402300799999999`, 1))); err != nil {
		t.Fatalf("the last microsecond of 9999 must be fine: %v", err)
	}
}
