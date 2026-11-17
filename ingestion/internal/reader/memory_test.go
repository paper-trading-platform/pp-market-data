package reader

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"runtime"
	"strconv"
	"testing"
)

// heapBoundBytes is the most the heap may grow while a large dataset is streamed.
const heapBoundBytes = 64 << 20

// TestConstantMemory streams a dataset of more than 1 GiB uncompressed (4 symbols, 3 days,
// 1.7 million rows per file, about 1.1 GiB) and checks the heap does not grow with it. The
// heap is measured after a forced collection every 250,000 rows, so garbage does not count
// but anything the reader holds on to does. It builds the dataset in a temp dir, which takes a
// while, so it is skipped with -short.
func TestConstantMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a dataset of more than 1 GiB; skipped with -short")
	}
	const rowsPerFile, days = 1_700_000, 3
	syms := []string{"BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT"}
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(7, 7))
	writeDataset(t, dir, "big", genSpec{symbols: syms, days: days, maxStep: 40,
		rows: func(int, int) int { return rowsPerFile }}, rng)

	ds, err := OpenDataset(context.Background(), NewFSSource(dir), "big")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ds.Stream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	var ms runtime.MemStats
	measure := func() uint64 {
		runtime.GC()
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}
	base := measure()
	var peak uint64
	var n, bytes int64
	var last Tick
	for {
		tick, err := s.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("after %d rows: %v", n, err)
		}
		if n > 0 && (tick.TsUs < last.TsUs) {
			t.Fatalf("order broken at row %d", n)
		}
		last = tick
		n++
		bytes += rowBytes(tick)
		if n%250_000 == 0 {
			if h := measure(); h > peak {
				peak = h
			}
		}
	}
	want := int64(len(syms) * days * rowsPerFile)
	if n != want {
		t.Fatalf("read %d rows, want %d", n, want)
	}
	if bytes < 1<<30 {
		t.Fatalf("the dataset is only about %d MiB uncompressed, the test needs at least 1024", bytes>>20)
	}
	growth := uint64(0)
	if peak > base {
		growth = peak - base
	}
	t.Logf("%d rows (%d MiB of text), heap at start %d KiB, peak %d KiB, growth %d KiB (bound %d MiB)",
		n, bytes>>20, base>>10, peak>>10, growth>>10, heapBoundBytes>>20)
	if growth > heapBoundBytes {
		t.Fatalf("heap grew by %d MiB, bound is %d MiB", growth>>20, heapBoundBytes>>20)
	}
}

// rowBytes is the exact length of the tick's line in the file, the LF included.
func rowBytes(t Tick) int64 {
	var b [32]byte
	n := len(t.Symbol) + 1 + len(strconv.AppendInt(b[:0], t.TsUs, 10)) + 1 + len(strconv.AppendInt(b[:0], t.Seq, 10)) + 1
	n += len(appendDecimal8(b[:0], t.Price)) + 1 + len(appendDecimal8(b[:0], t.Qty)) + 1
	return int64(n + len(t.Side.String()) + 1)
}
