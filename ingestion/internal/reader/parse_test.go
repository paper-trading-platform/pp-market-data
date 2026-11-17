package reader

import "testing"

func TestParseDecimal8(t *testing.T) {
	good := map[string]int64{
		"95000.00000000":       95000_00000000,
		"0.50000000":           50_000_000,
		"0.00000001":           1,
		"1.00100000":           100_100_000,
		"92233720368.54775807": 9223372036854775807,
	}
	for in, want := range good {
		got, ok := parseDecimal8([]byte(in))
		if !ok || got != want {
			t.Errorf("parseDecimal8(%q) = %d, %v; want %d", in, got, ok, want)
		}
	}
	bad := []string{
		"", ".", "1", "1.", "1.5", "1.500000000", // not exactly 8 decimals
		"0.00000000", "00.50000000", "01.00000000", // zero or leading zeros
		"-1.00000000", "+1.00000000", " 1.00000000", "1.00000000 ", "1e3.00000000",
		"1,00000000", "١.00000000",
		"92233720368.54775808", "99999999999999999999.00000000", // past int64
	}
	for _, in := range bad {
		if got, ok := parseDecimal8([]byte(in)); ok {
			t.Errorf("parseDecimal8(%q) = %d, true; want a failure", in, got)
		}
	}
}

func TestParseInt(t *testing.T) {
	good := map[string]int64{"0": 0, "1": 1, "1767312000000000": 1767312000000000, "9223372036854775807": 9223372036854775807}
	for in, want := range good {
		got, ok := parseUint([]byte(in))
		if !ok || got != want {
			t.Errorf("parseUint(%q) = %d, %v; want %d", in, got, ok, want)
		}
	}
	for _, in := range []string{"", "-1", "+1", "1.0", "1e3", "9223372036854775808", "12a", " 1"} {
		if got, ok := parseUint([]byte(in)); ok {
			t.Errorf("parseUint(%q) = %d, true; want a failure", in, got)
		}
	}
}

func TestSideRoundTrip(t *testing.T) {
	for _, s := range []string{"buy", "sell", "unknown"} {
		side, ok := parseSide([]byte(s))
		if !ok || side.String() != s {
			t.Errorf("side %q: got %v, %v", s, side, ok)
		}
	}
	for _, s := range []string{"", "BUY", "b", "buy "} {
		if _, ok := parseSide([]byte(s)); ok {
			t.Errorf("side %q should be refused", s)
		}
	}
}
