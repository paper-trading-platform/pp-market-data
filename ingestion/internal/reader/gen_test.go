package reader

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"
)

// dayZero is 2026-01-02 00:00:00 UTC in microseconds, the first day the generator writes.
const dayZero = int64(1767312000000000)

const dayUs = int64(86_400_000_000)

type genFile struct {
	Path      string `json:"path"`
	Date      string `json:"date"`
	Rows      int    `json:"rows"`
	FirstSeq  int64  `json:"firstSeq"`
	LastSeq   int64  `json:"lastSeq"`
	FirstTsUs int64  `json:"firstTsUs"`
	LastTsUs  int64  `json:"lastTsUs"`
	Sha256    string `json:"sha256"`
}

type genSymbol struct {
	Symbol string    `json:"symbol"`
	Files  []genFile `json:"files"`
}

type genManifest struct {
	FormatVersion string      `json:"formatVersion"`
	DatasetID     string      `json:"datasetId"`
	CreatedAt     string      `json:"createdAt"`
	Source        string      `json:"source"`
	Synthetic     bool        `json:"synthetic"`
	Seed          *int        `json:"seed"`
	PriceScale    int         `json:"priceScale"`
	QtyScale      int         `json:"qtyScale"`
	Symbols       []genSymbol `json:"symbols"`
}

// genSpec describes a generated dataset. rows(symbol index, day) is the row count of a file.
type genSpec struct {
	symbols []string
	days    int
	rows    func(symbol, day int) int
	maxStep int  // timestamps advance by 0..maxStep microseconds, so ties are common when small
	keep    bool // return the ticks (small datasets only)
}

// writeDataset writes a valid dataset named id under root and returns its ticks in
// per-symbol order (nil unless keep). Everything but the data is fixed, and rng drives the rest.
func writeDataset(tb testing.TB, root, id string, spec genSpec, rng *rand.Rand) []Tick {
	tb.Helper()
	m := genManifest{FormatVersion: "1", DatasetID: id, CreatedAt: "2026-01-04T00:00:00Z",
		Source: "synthetic", Synthetic: true, PriceScale: 8, QtyScale: 8}
	var kept []Tick
	for si, sym := range spec.symbols {
		gs := genSymbol{Symbol: sym}
		seq := int64(1)
		if err := os.MkdirAll(filepath.Join(root, id, sym), 0o755); err != nil {
			tb.Fatal(err)
		}
		for d := 0; d < spec.days; d++ {
			n := spec.rows(si, d)
			date := time.UnixMicro(dayZero + int64(d)*dayUs).UTC().Format("2006-01-02")
			rel := fmt.Sprintf("%s/%s-%s.csv.gz", sym, sym, date)
			f, err := os.Create(filepath.Join(root, id, rel))
			if err != nil {
				tb.Fatal(err)
			}
			h := sha256.New()
			zw, _ := gzip.NewWriterLevel(io.MultiWriter(f, h), gzip.BestSpeed)
			w := bufio.NewWriterSize(zw, 1<<20)
			_, _ = w.WriteString("symbol,ts_us,seq,price,qty,side\n") // bufio keeps the error for Flush
			gf := genFile{Path: rel, Date: date, Rows: n, FirstSeq: seq}
			ts := dayZero + int64(d)*dayUs
			var line []byte
			for i := 0; i < n; i++ {
				ts += int64(rng.IntN(spec.maxStep + 1))
				price := int64(100_00000000) + rng.Int64N(1_000_00000000)
				qty := int64(1) + rng.Int64N(10_00000000)
				side := Side(rng.IntN(3))
				line = line[:0]
				line = append(line, sym...)
				line = append(line, ',')
				line = strconv.AppendInt(line, ts, 10)
				line = append(line, ',')
				line = strconv.AppendInt(line, seq, 10)
				line = append(line, ',')
				line = appendDecimal8(line, price)
				line = append(line, ',')
				line = appendDecimal8(line, qty)
				line = append(line, ',')
				line = append(line, side.String()...)
				line = append(line, '\n')
				_, _ = w.Write(line) // bufio keeps the error for Flush
				if i == 0 {
					gf.FirstTsUs = ts
				}
				gf.LastTsUs, gf.LastSeq = ts, seq
				if spec.keep {
					kept = append(kept, Tick{Symbol: sym, TsUs: ts, Seq: seq, Price: price, Qty: qty, Side: side})
				}
				seq++
			}
			if err := w.Flush(); err != nil {
				tb.Fatal(err)
			}
			if err := zw.Close(); err != nil {
				tb.Fatal(err)
			}
			if err := f.Close(); err != nil {
				tb.Fatal(err)
			}
			gf.Sha256 = hex.EncodeToString(h.Sum(nil))
			gs.Files = append(gs.Files, gf)
		}
		m.Symbols = append(m.Symbols, gs)
	}
	writeManifest(tb, filepath.Join(root, id), m)
	return kept
}

func writeManifest(tb testing.TB, dir string, m any) {
	tb.Helper()
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0o644); err != nil {
		tb.Fatal(err)
	}
}

// appendDecimal8 prints a scale-8 integer as "123.45600000", with integer arithmetic only.
func appendDecimal8(b []byte, v int64) []byte {
	b = strconv.AppendInt(b, v/100_000_000, 10)
	b = append(b, '.')
	frac := strconv.FormatInt(v%100_000_000, 10)
	for i := len(frac); i < 8; i++ {
		b = append(b, '0')
	}
	return append(b, frac...)
}

// naiveSort is the reference the merge is compared with: all ticks, sorted by (ts, symbol, seq).
func naiveSort(ticks []Tick) []Tick {
	out := append([]Tick(nil), ticks...)
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.TsUs != b.TsUs {
			return a.TsUs < b.TsUs
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		return a.Seq < b.Seq
	})
	return out
}

func newRng(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, seed*7919)) }
