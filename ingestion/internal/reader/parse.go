package reader

import "math"

// parseUint parses a plain non-negative decimal integer that fits in int64: digits only, no
// sign, no spaces, no exponent.
func parseUint(b []byte) (int64, bool) {
	if len(b) == 0 || len(b) > 19 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + uint64(c-'0')
	}
	if n > math.MaxInt64 {
		return 0, false
	}
	return int64(n), true
}

// parseDecimal8 parses a price or quantity: a positive decimal with exactly 8 fractional
// digits and no leading zeros ("95000.00000000", "0.50000000"), into an integer at scale 8.
// It uses integer arithmetic only. Zero, signs, a missing or longer fraction and anything that
// does not fit in int64 are refused.
func parseDecimal8(b []byte) (int64, bool) {
	dot := -1
	for i, c := range b {
		if c == '.' {
			dot = i
			break
		}
	}
	if dot < 1 || len(b)-dot-1 != 8 {
		return 0, false
	}
	whole, frac := b[:dot], b[dot+1:]
	if len(whole) > 1 && whole[0] == '0' {
		return 0, false
	}
	w, ok := parseUint(whole)
	if !ok {
		return 0, false
	}
	f, ok := parseUint(frac)
	if !ok {
		return 0, false
	}
	if w > (math.MaxInt64-f)/100_000_000 {
		return 0, false
	}
	v := w*100_000_000 + f
	if v == 0 {
		return 0, false
	}
	return v, true
}

// parseSeq parses a seq: a positive integer without leading zeros, below the largest int64 so
// that "the next seq" can always be computed.
func parseSeq(b []byte) (int64, bool) {
	if len(b) > 1 && b[0] == '0' {
		return 0, false
	}
	n, ok := parseUint(b)
	if !ok || n < 1 || n == math.MaxInt64 {
		return 0, false
	}
	return n, true
}
