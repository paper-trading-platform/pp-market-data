package reader

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const rawHeader = "symbol,ts_us,seq,price,qty,side\n"

// row is a valid line for symbol AAA on dayZero's day, with the given seq.
func row(seq string, tsOffset int) string {
	return fmt.Sprintf("AAA,%d,%s,10.00000000,1.00000000,buy\n", dayZero+int64(tsOffset), seq)
}

func gz(t *testing.T, text string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// rawDataset writes a one-symbol, one-file dataset "d" whose file is exactly the given bytes
// (so it can be malformed), with a manifest that has the right checksum for those bytes and
// the stated number of rows.
func rawDataset(t *testing.T, file []byte, rows int) string {
	t.Helper()
	dir := t.TempDir()
	date := "2026-01-02"
	rel := "AAA/AAA-" + date + ".csv.gz"
	if err := os.MkdirAll(filepath.Join(dir, "d", "AAA"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "d", rel), file, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(file)
	m := genManifest{FormatVersion: "1", DatasetID: "d", CreatedAt: "2026-01-04T00:00:00Z", Source: "synthetic",
		Synthetic: true, PriceScale: 8, QtyScale: 8,
		Symbols: []genSymbol{{Symbol: "AAA", Files: []genFile{{Path: rel, Date: date, Rows: rows, FirstSeq: 1, LastSeq: int64(rows),
			FirstTsUs: dayZero, LastTsUs: dayZero + int64(rows), Sha256: hex.EncodeToString(sum[:])}}}}}
	writeManifest(t, filepath.Join(dir, "d"), m)
	return dir
}

func seqs(ticks []Tick) []int64 {
	var out []int64
	for _, t := range ticks {
		out = append(out, t.Seq)
	}
	return out
}

func TestFinalLineWithoutLFIsRead(t *testing.T) {
	text := rawHeader + row("1", 1) + row("2", 2) + strings.TrimSuffix(row("3", 3), "\n")
	ticks, rowErrs, final := drain(t, openStream(t, rawDataset(t, gz(t, text), 3), "d"))
	if final != nil || len(rowErrs) != 0 || len(ticks) != 3 {
		t.Fatalf("ticks %d, row errors %v, final %v", len(ticks), rowErrs, final)
	}
}

func TestMultiMemberGzipIsReadAndChecksummed(t *testing.T) {
	file := append(gz(t, rawHeader+row("1", 1)), gz(t, row("2", 2)+row("3", 3))...)
	ticks, rowErrs, final := drain(t, openStream(t, rawDataset(t, file, 3), "d"))
	if final != nil || len(rowErrs) != 0 || len(ticks) != 3 {
		t.Fatalf("ticks %d, row errors %v, final %v", len(ticks), rowErrs, final)
	}
}

func TestBytesAfterTheGzipMemberAreAnErrorNotASilentPass(t *testing.T) {
	file := append(gz(t, rawHeader+row("1", 1)), bytes.Repeat([]byte{0}, 64)...)
	_, _, final := drain(t, openStream(t, rawDataset(t, file, 1), "d"))
	var fe *FileError
	if !errors.As(final, &fe) {
		t.Fatalf("final %v, want *FileError", final)
	}
}

func TestEmptyAndHeaderOnlyFiles(t *testing.T) {
	t.Run("zero bytes", func(t *testing.T) {
		_, _, final := drain(t, openStream(t, rawDataset(t, nil, 1), "d"))
		var fe *FileError
		if !errors.As(final, &fe) {
			t.Fatalf("final %v, want *FileError", final)
		}
	})
	t.Run("header only", func(t *testing.T) {
		ticks, _, final := drain(t, openStream(t, rawDataset(t, gz(t, rawHeader), 1), "d"))
		var fe *FileError
		if len(ticks) != 0 || !errors.As(final, &fe) || !strings.Contains(fe.Reason, "rows") {
			t.Fatalf("ticks %d, final %v, want a *FileError about rows", len(ticks), final)
		}
	})
	t.Run("not gzip at all", func(t *testing.T) {
		_, _, final := drain(t, openStream(t, rawDataset(t, []byte("symbol,ts_us\n"), 1), "d"))
		var fe *FileError
		if !errors.As(final, &fe) {
			t.Fatalf("final %v, want *FileError", final)
		}
	})
	t.Run("truncated gzip", func(t *testing.T) {
		full := gz(t, rawHeader+row("1", 1)+row("2", 2))
		_, _, final := drain(t, openStream(t, rawDataset(t, full[:len(full)-12], 2), "d"))
		var fe *FileError
		if !errors.As(final, &fe) {
			t.Fatalf("final %v, want *FileError", final)
		}
	})
}

func TestALineLongerThanTheBufferIsOneRowErrorAndReadingGoesOn(t *testing.T) {
	text := rawHeader + row("1", 1) + "AAA," + strings.Repeat("9", 200_000) + "\n" + row("2", 2) + row("3", 3)
	ticks, rowErrs, final := drain(t, openStream(t, rawDataset(t, gz(t, text), 4), "d"))
	if final != nil || len(rowErrs) != 1 || len(ticks) != 3 {
		t.Fatalf("ticks %d, row errors %v, final %v", len(ticks), rowErrs, final)
	}
	if rowErrs[0].Line != 3 || !strings.Contains(rowErrs[0].Reason, "longer") {
		t.Fatalf("row error %v", rowErrs[0])
	}
}

func TestOneBadRowIsOneErrorAndTheRowsAroundItArriveInOrder(t *testing.T) {
	text := rawHeader + row("1", 1) + "AAA,x,2,10.00000000,1.00000000,buy\n" + row("3", 3) + row("4", 4)
	// the bad row (line 3) has an unreadable ts_us; its seq 2 is not readable as used, so
	// the row after it, seq 3, is a gap from 2
	ticks, rowErrs, final := drain(t, openStream(t, rawDataset(t, gz(t, text), 4), "d"))
	if final != nil {
		t.Fatal(final)
	}
	if len(rowErrs) != 1 || rowErrs[0].Line != 3 {
		t.Fatalf("row errors %v, want exactly one, at line 3", rowErrs)
	}
	// seq 2 was used by the bad row, so 3 and 4 are good
	if got := seqs(ticks); len(got) != 3 || got[0] != 1 || got[1] != 3 || got[2] != 4 {
		t.Fatalf("seqs %v, want [1 3 4]", got)
	}
}

func TestSeqCornerCases(t *testing.T) {
	cases := []struct {
		name    string
		rows    []string // seq values, one per line
		wantSeq []int64  // ticks returned
		wantErr int      // row errors
	}{
		{"a corrupt huge seq costs one row and not the rest of the symbol", []string{"1", "2", "10000", "3", "4"}, []int64{1, 2, 3, 4}, 1},
		{"rows really lost: one error, then the symbol goes on", []string{"1", "2", "4", "5", "6"}, []int64{1, 2, 5, 6}, 1},
		{"a duplicate seq is one error", []string{"1", "2", "2", "3"}, []int64{1, 2, 3}, 1},
		{"a seq of MaxInt64 is refused and does not switch the checking off", []string{"1", fmt.Sprint(int64(math.MaxInt64)), "2", "9", "4"}, []int64{1, 2}, 3},
		{"a leading zero is refused", []string{"1", "02", "2"}, []int64{1, 2}, 1},
		{"zero is refused", []string{"0", "1"}, []int64{1}, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			text := rawHeader
			for i, s := range c.rows {
				text += row(s, i+1)
			}
			ticks, rowErrs, final := drain(t, openStream(t, rawDataset(t, gz(t, text), len(c.rows)), "d"))
			if final != nil {
				t.Fatal(final)
			}
			got := seqs(ticks)
			if fmt.Sprint(got) != fmt.Sprint(c.wantSeq) || len(rowErrs) != c.wantErr {
				t.Fatalf("seqs %v with %d row errors %v; want %v with %d", got, len(rowErrs), rowErrs, c.wantSeq, c.wantErr)
			}
		})
	}
}

// A file of nothing but bad rows must not be held in memory: the errors are handed out one at a
// time, and the stream reads on only when asked for the next.
func TestManyBadRowsAreHandedOutOneAtATime(t *testing.T) {
	const bad = 300_000
	var sb strings.Builder
	sb.WriteString(rawHeader)
	for i := 0; i < bad; i++ {
		sb.WriteString("BBB,1,2,10.00000000,1.00000000,buy\n") // wrong symbol, and not the seq that is due
	}
	sb.WriteString(row("1", 1))
	s := openStream(t, rawDataset(t, gz(t, sb.String()), bad+1), "d")
	n := 0
	for {
		_, err := s.Next(context.Background())
		var re *RowError
		if errors.As(err, &re) {
			n++
			if len(s.heads) > 1 {
				t.Fatalf("heap has %d entries", len(s.heads))
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		break // the one good tick
	}
	if n != bad {
		t.Fatalf("got %d row errors, want %d", n, bad)
	}
}

func TestCancelledCallsLoseNothingAndTheStreamResumes(t *testing.T) {
	rng := newRng(5)
	dir := t.TempDir()
	kept := writeDataset(t, dir, "p", genSpec{symbols: []string{"AAA", "BBB", "CCC"}, days: 2, maxStep: 3, keep: true,
		rows: func(int, int) int { return 200 }}, rng)
	s := openStream(t, dir, "p")
	var got []Tick
	calls := 0
	for {
		calls++
		ctx := context.Background()
		if calls%5 == 0 { // every fifth call arrives already cancelled
			c, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := s.Next(c); !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want context.Canceled", err)
			}
		}
		tick, err := s.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, tick)
	}
	sameTicks(t, got, naiveSort(kept))
}

func TestTheContextOfOneNextCallDoesNotBindTheFilesOpenedDuringIt(t *testing.T) {
	// Over S3 an object is tied to the context it was opened with. Each call here gets its own
	// context, cancelled as soon as the call returns; later files must still read.
	_, cfg := newFakeS3(t, testdata)
	src, err := NewS3Source(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ds, err := OpenDataset(context.Background(), src, "valid")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ds.Stream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	var got []Tick
	for {
		ctx, cancel := context.WithCancel(context.Background())
		tick, err := s.Next(ctx)
		cancel()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("after %d ticks: %v", len(got), err)
		}
		got = append(got, tick)
	}
	want, _, _ := drain(t, openStream(t, testdata, "valid"))
	sameTicks(t, got, want)
}

func TestDatasetIDsThatEscapeTheRootAreRefused(t *testing.T) {
	src := NewFSSource(t.TempDir())
	for _, id := range []string{"", ".", "..", "a/b", `..\x`, `a\b`, "C:foo", "a\x00b", "/abs"} {
		if _, err := OpenDataset(context.Background(), src, id); err == nil {
			t.Errorf("id %q was accepted", id)
		}
	}
	for _, p := range []string{`..\x`, "C:foo", "a\x00b", "../x", "/abs"} {
		if _, err := src.Open(context.Background(), p); err == nil {
			t.Errorf("Open(%q) was accepted", p)
		}
	}
}

func TestManifestExtraDataAndBadSourceAreRefused(t *testing.T) {
	for name, edit := range map[string]func(string) string{
		"trailing data": func(s string) string { return s + "{}" },
		"bad source":    func(s string) string { return strings.Replace(s, `"synthetic",`, `"made-up",`, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			copyTree(t, filepath.Join(testdata, "valid"), filepath.Join(dir, "d"))
			p := filepath.Join(dir, "d", "manifest.json")
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(edit(string(b))), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenDataset(context.Background(), NewFSSource(dir), "d"); !errors.Is(err, ErrInvalidDataset) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestEachInvalidSampleGivesExactlyTheExpectedRowErrors(t *testing.T) {
	// How many row errors each sample produces, so a bad row is one error and not a chain.
	want := map[string]int{
		"wrong-header": 1, "price-zero": 1, "price-negative": 1, "price-9-decimals": 1,
		"symbol-mismatch": 1, "row-outside-day": 1, "unsorted-rows": 1, "seq-gap": 2, "seq-not-restart": 2,
	}
	for name, n := range want {
		t.Run(name, func(t *testing.T) {
			_, rowErrs, final := drain(t, openStream(t, filepath.Join(testdata, "invalid"), name))
			if final != nil {
				t.Fatal(final)
			}
			if len(rowErrs) != n {
				t.Fatalf("got %d row errors %v, want %d", len(rowErrs), rowErrs, n)
			}
		})
	}
}
