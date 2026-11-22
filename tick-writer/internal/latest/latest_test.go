package latest

import (
	"testing"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

func tk(sym string, ts, seq, price int64) consume.Tick {
	return consume.Tick{Symbol: sym, TsUs: ts, Seq: seq, Price: price}
}

func TestReducePicksNewestPerSymbolByTsThenSeq(t *testing.T) {
	got := Reduce([]consume.Tick{
		tk("AAA", 10, 1, 100), tk("AAA", 30, 1, 300), tk("AAA", 20, 9, 200),
		tk("BBB", 5, 1, 1), tk("BBB", 5, 3, 3), tk("BBB", 5, 2, 2), // tie on tsUs: higher seq wins
	})
	want := map[string]consume.Tick{"AAA": tk("AAA", 30, 1, 300), "BBB": tk("BBB", 5, 3, 3)}
	if len(got) != len(want) {
		t.Fatalf("got %d ticks, want %d: %+v", len(got), len(want), got)
	}
	for _, g := range got {
		if g != want[g.Symbol] {
			t.Errorf("%s: got %+v, want %+v", g.Symbol, g, want[g.Symbol])
		}
	}
}

func TestReduceIsIndependentOfOrder(t *testing.T) {
	a := []consume.Tick{tk("AAA", 1, 1, 1), tk("AAA", 2, 1, 2), tk("AAA", 2, 2, 3)}
	b := []consume.Tick{a[2], a[0], a[1]}
	ra, rb := Reduce(a), Reduce(b)
	if len(ra) != 1 || len(rb) != 1 || ra[0] != rb[0] || ra[0].Price != 3 {
		t.Fatalf("a=%+v b=%+v", ra, rb)
	}
}

func TestReduceEmptyAndDoesNotChangeTheInput(t *testing.T) {
	if got := Reduce(nil); len(got) != 0 {
		t.Fatalf("got %+v", got)
	}
	in := []consume.Tick{tk("AAA", 2, 1, 2), tk("AAA", 1, 1, 1)}
	_ = Reduce(in)
	if in[0].TsUs != 2 || in[1].TsUs != 1 {
		t.Fatalf("input changed: %+v", in)
	}
}

func TestFormatPriceIsEightDecimalsWithoutFloats(t *testing.T) {
	for in, want := range map[int64]string{0: "0.00000000", 1: "0.00000001", 100000000: "1.00000000", 6543210012345: "65432.10012345", 9223372036854775807: "92233720368.54775807"} {
		if got := FormatPrice(in); got != want {
			t.Errorf("FormatPrice(%d) = %s, want %s", in, got, want)
		}
	}
}
