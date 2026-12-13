package publish

import (
	"context"
	"fmt"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// The load mode (E13.1) turns every valid tick into N ticks for N distinct synthetic symbols, so
// the pipeline can be driven past what one replayed dataset gives. Copy k (1 to N-1) of a tick:
//
//   - has the symbol <SYMBOL>X<k as 3 digits> (BTCUSDT gives BTCUSDTX001 to BTCUSDTX999), which
//     fits the contract's pattern without a contract change;
//   - keeps seq, tsUs, price, qty and side (ingestion never renumbers; seq is per symbol, and a
//     copy symbol is a new symbol with its own sequence);
//   - has the datasetId <original>.synthetic, so every synthetic event is recognisable downstream
//     (the tick schema is closed: a new field would be a contract change);
//   - gets its event id from EventID with its own dataset id, symbol and seq.
const (
	// MaxLoadMultiplier is the largest N: the copy number has three digits.
	MaxLoadMultiplier = 1000
	// SyntheticDatasetSuffix is appended to the dataset id of every copy.
	SyntheticDatasetSuffix = ".synthetic"

	syntheticSymbolExtra = 4 // "X" and three digits
	maxSymbolLen         = 20
)

// DatasetPublisher is a TickPublisher that can publish under a dataset id other than its own (a
// *Producer). The load mode needs it for the copies.
type DatasetPublisher interface {
	PublishAs(ctx context.Context, t reader.Tick, datasetID string) error
}

// SyntheticSymbol is the symbol of copy k (1 to MaxLoadMultiplier-1) of symbol.
func SyntheticSymbol(symbol string, k int) string {
	return fmt.Sprintf("%sX%03d", symbol, k)
}

// CheckLoadSymbols refuses a multiplier above 1 when some symbol plus the 4 characters of the copy
// suffix would be longer than the contract's 20, naming the first such symbol. Call it when the
// symbols are first known (the start of a replay): the alternative is an invalid tick later.
func CheckLoadSymbols(symbols []string, multiplier int) error {
	if multiplier <= 1 {
		return nil
	}
	known := make(map[string]bool, len(symbols))
	for _, s := range symbols {
		if err := checkLoadSymbol(s); err != nil {
			return err
		}
		known[s] = true
	}
	// a real symbol that looks like a copy of another real one (AB and ABX001) would share its key
	// and symbol with that copy, two seq streams in one: refuse instead of mixing them
	for _, s := range symbols {
		if stem, k, ok := copyOf(s); ok && known[stem] && k < multiplier {
			return fmt.Errorf("publish: load mode cannot copy symbol %q: copy %d of it would be %q, which is a real symbol of this dataset (turn LOAD_MULTIPLIER down to %d or off)",
				stem, k, s, k)
		}
	}
	return nil
}

// copyOf reports whether symbol has the shape of a copy (<stem>X<nnn>, nnn from 001) and returns the stem and nnn.
func copyOf(symbol string) (string, int, bool) {
	n := len(symbol)
	if n < 2+syntheticSymbolExtra || symbol[n-4] != 'X' {
		return "", 0, false
	}
	k := 0
	for _, c := range symbol[n-3:] {
		if c < '0' || c > '9' {
			return "", 0, false
		}
		k = k*10 + int(c-'0')
	}
	return symbol[:n-4], k, k >= 1
}

func checkLoadSymbol(symbol string) error {
	if len(symbol)+syntheticSymbolExtra > maxSymbolLen {
		return fmt.Errorf("publish: load mode cannot copy symbol %q: %d letters plus the %d of the copy suffix are more than the %d the contract allows (shorten the symbol or turn LOAD_MULTIPLIER off)",
			symbol, len(symbol), syntheticSymbolExtra, maxSymbolLen)
	}
	return nil
}

// copySymbols returns the symbols of copies 1 to N-1 of symbol, built once per symbol. Only Emit
// uses it, and Emit is called from one goroutine at a time (the scheduler's).
func (p *Pipeline) copySymbols(symbol string) ([]string, error) {
	if c, ok := p.copies[symbol]; ok {
		return c, nil
	}
	if err := checkLoadSymbol(symbol); err != nil {
		return nil, err
	}
	c := make([]string, p.multiplier-1)
	for k := range c {
		c[k] = SyntheticSymbol(symbol, k+1)
	}
	p.copies[symbol] = c
	return c, nil
}

// emitCopies publishes the N-1 copies of t right after it. It returns how many were queued, also
// when it fails part-way.
func (p *Pipeline) emitCopies(ctx context.Context, t reader.Tick) (uint64, error) {
	syms, err := p.copySymbols(t.Symbol)
	if err != nil {
		return 0, err
	}
	var n uint64
	for _, s := range syms {
		t.Symbol = s
		if err := p.synth.PublishAs(ctx, t, p.synthDataset); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
