package reader

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const testdata = "../../testdata"

// drain reads the stream to its end. Row errors are collected and reading goes on; any other
// error ends the read and is returned.
func drain(t *testing.T, s *Stream) (ticks []Tick, rowErrs []*RowError, final error) {
	t.Helper()
	for {
		tick, err := s.Next(context.Background())
		var re *RowError
		switch {
		case err == nil:
			ticks = append(ticks, tick)
		case errors.As(err, &re):
			rowErrs = append(rowErrs, re)
		case errors.Is(err, io.EOF):
			return ticks, rowErrs, nil
		default:
			return ticks, rowErrs, err
		}
	}
}

func openStream(t *testing.T, root, id string) *Stream {
	t.Helper()
	ds, err := OpenDataset(context.Background(), NewFSSource(root), id)
	if err != nil {
		t.Fatalf("OpenDataset(%s): %v", id, err)
	}
	s, err := ds.Stream(context.Background())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// naiveRead parses every file of a dataset with plain strings and strconv, no streaming and
// no shared code with the reader beyond the Tick type.
func naiveRead(t *testing.T, root, id string) []Tick {
	t.Helper()
	var m genManifest
	b, err := os.ReadFile(filepath.Join(root, id, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	var all []Tick
	for _, sym := range m.Symbols {
		for _, f := range sym.Files {
			fh, err := os.Open(filepath.Join(root, id, filepath.FromSlash(f.Path)))
			if err != nil {
				t.Fatal(err)
			}
			zr, err := gzip.NewReader(fh)
			if err != nil {
				t.Fatal(err)
			}
			text, err := io.ReadAll(zr)
			if err != nil {
				t.Fatal(err)
			}
			_ = fh.Close()
			lines := strings.Split(strings.TrimSuffix(string(text), "\n"), "\n")
			for _, ln := range lines[1:] {
				p := strings.Split(ln, ",")
				ts, _ := strconv.ParseInt(p[1], 10, 64)
				seq, _ := strconv.ParseInt(p[2], 10, 64)
				price, _ := strconv.ParseInt(strings.Replace(p[3], ".", "", 1), 10, 64)
				qty, _ := strconv.ParseInt(strings.Replace(p[4], ".", "", 1), 10, 64)
				side, _ := parseSide([]byte(p[5]))
				all = append(all, Tick{Symbol: p[0], TsUs: ts, Seq: seq, Price: price, Qty: qty, Side: side})
			}
		}
	}
	return all
}

func sameTicks(t *testing.T, got, want []Tick) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d ticks, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("tick %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestValidSampleEqualsNaiveReadAndSort(t *testing.T) {
	for _, id := range []string{"valid", "valid-small-decimals"} {
		t.Run(id, func(t *testing.T) {
			ticks, rowErrs, err := drain(t, openStream(t, testdata, id))
			if err != nil || len(rowErrs) != 0 {
				t.Fatalf("clean sample gave errors: %v %v", err, rowErrs)
			}
			want := naiveSort(naiveRead(t, testdata, id))
			if len(want) == 0 {
				t.Fatal("reference is empty")
			}
			sameTicks(t, ticks, want)
		})
	}
}

func TestValidSampleHasEightyTicksAndExactFirstTick(t *testing.T) {
	ticks, _, _ := drain(t, openStream(t, testdata, "valid"))
	if len(ticks) != 80 {
		t.Fatalf("got %d ticks, want 80", len(ticks))
	}
	first := Tick{Symbol: "BTCUSDT", TsUs: 1767312000000000, Seq: 1, Price: 95000_00000000, Qty: 1_00000000, Side: SideUnknown}
	if ticks[0] != first {
		t.Fatalf("first tick %+v, want %+v", ticks[0], first)
	}
}

func TestEqualTimestampsSortBySymbolThenSeq(t *testing.T) {
	// Both symbols of the sample start at the same microsecond: BTCUSDT must come first.
	ticks, _, _ := drain(t, openStream(t, testdata, "valid"))
	if ticks[0].TsUs != ticks[1].TsUs || ticks[0].Symbol != "BTCUSDT" || ticks[1].Symbol != "ETHUSDT" {
		t.Fatalf("tie not broken by symbol: %+v %+v", ticks[0], ticks[1])
	}
}

func TestInvalidSamples(t *testing.T) {
	type want struct {
		open  string // the error OpenDataset returns, if any
		row   string // the first RowError: "<line>:<reason fragment>"
		final string // the error that ends the stream, if any
	}
	cases := map[string]want{
		"missing-file":       {open: "BTCUSDT/BTCUSDT-2026-01-02.csv.gz"},
		"manifest-row-count": {final: "rows"},
		"wrong-sha256":       {final: "sha256"},
		"wrong-header":       {row: "1:header"},
		"price-zero":         {row: "2:price"},
		"price-negative":     {row: "2:price"},
		"price-9-decimals":   {row: "2:price"},
		"symbol-mismatch":    {row: "2:symbol"},
		"row-outside-day":    {row: "2:ts_us"},
		"unsorted-rows":      {row: "4:ts_us"},
		"seq-gap":            {row: "4:seq"},
		"seq-not-restart":    {row: "2:seq"},
	}
	entries, err := os.ReadDir(filepath.Join(testdata, "invalid"))
	if err != nil || len(entries) != len(cases) {
		t.Fatalf("testdata/invalid has %d cases, the test knows %d (%v)", len(entries), len(cases), err)
	}
	for name, w := range cases {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(testdata, "invalid")
			ds, err := OpenDataset(context.Background(), NewFSSource(root), name)
			if w.open != "" {
				if err == nil || !strings.Contains(err.Error(), w.open) {
					t.Fatalf("OpenDataset error %v, want one naming %q", err, w.open)
				}
				return
			}
			if err != nil {
				t.Fatalf("OpenDataset: %v", err)
			}
			s, err := ds.Stream(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			_, rowErrs, final := drain(t, s)
			if w.row != "" {
				if len(rowErrs) == 0 {
					t.Fatalf("no RowError, final %v", final)
				}
				line, frag, _ := strings.Cut(w.row, ":")
				if got := strconv.Itoa(rowErrs[0].Line); got != line || !strings.Contains(rowErrs[0].Reason, frag) {
					t.Fatalf("first RowError %v, want line %s and %q", rowErrs[0], line, frag)
				}
				if !strings.Contains(rowErrs[0].Error(), rowErrs[0].File+":"+line+": ") {
					t.Fatalf("error text %q is not <file>:<line>: <reason>", rowErrs[0].Error())
				}
				return
			}
			if final == nil || !strings.Contains(final.Error(), w.final) {
				t.Fatalf("final error %v, want one naming %q", final, w.final)
			}
		})
	}
}

func TestRowErrorSkipsTheRowAndTheStreamContinues(t *testing.T) {
	ticks, rowErrs, final := drain(t, openStream(t, filepath.Join(testdata, "invalid"), "price-zero"))
	if final != nil {
		t.Fatalf("a bad row must not end the stream: %v", final)
	}
	if len(rowErrs) != 1 || len(ticks) != 79 {
		t.Fatalf("got %d ticks and %d row errors, want 79 and 1", len(ticks), len(rowErrs))
	}
	// the rows after the bad one still arrive, in order
	for i := 1; i < len(ticks); i++ {
		a, b := ticks[i-1], ticks[i]
		if b.TsUs < a.TsUs {
			t.Fatalf("order broken at %d", i)
		}
	}
}

func TestChecksumMismatchComesAfterAllRowsOfThatFileAndIsSticky(t *testing.T) {
	s := openStream(t, filepath.Join(testdata, "invalid"), "wrong-sha256")
	ticks, _, final := drain(t, s)
	var ce *ChecksumError
	if !errors.As(final, &ce) {
		t.Fatalf("final %v, want *ChecksumError", final)
	}
	// The file is emitted before its checksum is known: its 20 rows arrive, then the error.
	btc := 0
	for _, tk := range ticks {
		if tk.Symbol == "BTCUSDT" {
			btc++
		}
	}
	if btc < 20 {
		t.Fatalf("only %d BTCUSDT rows before the checksum error, want the whole file (20)", btc)
	}
	if !strings.Contains(ce.File, "BTCUSDT-2026-01-02") {
		t.Fatalf("error names %q", ce.File)
	}
	for i := 0; i < 3; i++ {
		if _, err := s.Next(context.Background()); !errors.Is(err, ce) {
			t.Fatalf("Next after the error returned %v, want the same error again", err)
		}
	}
}

func TestUnlistedTickFileIsRefused(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(1, 1))
	writeDataset(t, dir, "d", genSpec{symbols: []string{"AAA"}, days: 1, rows: func(int, int) int { return 3 }, maxStep: 2}, rng)
	if err := os.WriteFile(filepath.Join(dir, "d", "AAA", "AAA-2026-01-09.csv.gz"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := OpenDataset(context.Background(), NewFSSource(dir), "d")
	if err == nil || !strings.Contains(err.Error(), "AAA-2026-01-09.csv.gz") || !strings.Contains(err.Error(), "not listed") {
		t.Fatalf("got %v, want an error naming the unlisted file", err)
	}
	// a file that is not a tick file is none of our business
	if err := os.Remove(filepath.Join(dir, "d", "AAA", "AAA-2026-01-09.csv.gz")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "d", "NOTES.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDataset(context.Background(), NewFSSource(dir), "d"); err != nil {
		t.Fatalf("a stray text file must not matter: %v", err)
	}
}

func TestManifestProblemsAreRefused(t *testing.T) {
	mutate := map[string]func(m map[string]any){
		"format version":    func(m map[string]any) { m["formatVersion"] = "2" },
		"price scale":       func(m map[string]any) { m["priceScale"] = 6 },
		"qty scale":         func(m map[string]any) { m["qtyScale"] = 9.0 },
		"no symbols":        func(m map[string]any) { m["symbols"] = []any{} },
		"bad symbol":        func(m map[string]any) { first(m)["symbol"] = "btc usdt" },
		"duplicate symbol":  func(m map[string]any) { s := m["symbols"].([]any); m["symbols"] = append(s, s[0]) },
		"path escapes":      func(m map[string]any) { firstFile(m)["path"] = "../x.csv.gz" },
		"absolute path":     func(m map[string]any) { firstFile(m)["path"] = "/etc/x.csv.gz" },
		"backslash path":    func(m map[string]any) { firstFile(m)["path"] = `BTCUSDT\x.csv.gz` },
		"path in wrong dir": func(m map[string]any) { firstFile(m)["path"] = "ETHUSDT/BTCUSDT-2026-01-02.csv.gz" },
		"zero rows":         func(m map[string]any) { firstFile(m)["rows"] = 0 },
		"bad date":          func(m map[string]any) { firstFile(m)["date"] = "2026-13-01" },
		"bad sha":           func(m map[string]any) { firstFile(m)["sha256"] = "abc" },
	}
	for name, f := range mutate {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			copyTree(t, filepath.Join(testdata, "valid"), filepath.Join(dir, "d"))
			var m map[string]any
			b, _ := os.ReadFile(filepath.Join(dir, "d", "manifest.json"))
			if err := json.Unmarshal(b, &m); err != nil {
				t.Fatal(err)
			}
			f(m)
			writeManifest(t, filepath.Join(dir, "d"), m)
			if _, err := OpenDataset(context.Background(), NewFSSource(dir), "d"); err == nil {
				t.Fatal("expected an error")
			} else if !errors.Is(err, ErrInvalidDataset) {
				t.Fatalf("error %v does not wrap ErrInvalidDataset", err)
			}
		})
	}
	t.Run("not json", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "d"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "d", "manifest.json"), []byte("{"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenDataset(context.Background(), NewFSSource(dir), "d"); !errors.Is(err, ErrInvalidDataset) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("no manifest", func(t *testing.T) {
		if _, err := OpenDataset(context.Background(), NewFSSource(t.TempDir()), "d"); err == nil {
			t.Fatal("expected an error")
		}
	})
}

func first(m map[string]any) map[string]any { return m["symbols"].([]any)[0].(map[string]any) }
func firstFile(m map[string]any) map[string]any {
	return first(m)["files"].([]any)[0].(map[string]any)
}

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		dst := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCancelledContextStopsNext(t *testing.T) {
	s := openStream(t, testdata, "valid")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestNextAfterEOFStaysEOF(t *testing.T) {
	s := openStream(t, testdata, "valid-small-decimals")
	_, _, _ = drain(t, s)
	for i := 0; i < 3; i++ {
		if _, err := s.Next(context.Background()); !errors.Is(err, io.EOF) {
			t.Fatalf("got %v, want io.EOF", err)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	s := openStream(t, testdata, "valid")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(context.Background()); err == nil {
		t.Fatal("Next after Close must fail")
	}
}

// The property: for random multi-symbol datasets, with many equal timestamps, the stream is
// exactly the naive "read all, sort" order.
func TestMergeEqualsNaiveSortOnRandomDatasets(t *testing.T) {
	iterations := 120
	if testing.Short() {
		iterations = 20
	}
	for i := 0; i < iterations; i++ {
		seed := uint64(i + 1)
		rng := rand.New(rand.NewPCG(seed, seed*7919))
		n := 1 + rng.IntN(5)
		syms := []string{"AAA", "BBB", "CCC", "DDD", "EEE"}[:n]
		rows := make([][]int, n)
		for s := range rows {
			rows[s] = make([]int, 3)
			for d := range rows[s] {
				rows[s][d] = 1 + rng.IntN(40)
			}
		}
		spec := genSpec{symbols: syms, days: 1 + rng.IntN(3), maxStep: rng.IntN(4), keep: true,
			rows: func(s, d int) int { return rows[s][d] }}
		dir := t.TempDir()
		kept := writeDataset(t, dir, "p", spec, rng)
		ticks, rowErrs, err := drain(t, openStream(t, dir, "p"))
		if err != nil || len(rowErrs) != 0 {
			t.Fatalf("seed %d: %v %v", seed, err, rowErrs)
		}
		want := naiveSort(kept)
		if len(ticks) != len(want) {
			t.Fatalf("seed %d: %d ticks, want %d", seed, len(ticks), len(want))
		}
		for k := range ticks {
			if ticks[k] != want[k] {
				t.Fatalf("seed %d: tick %d is %+v, want %+v", seed, k, ticks[k], want[k])
			}
		}
	}
}
