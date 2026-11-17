package publish

import (
	"fmt"
	"sync"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// The reason codes of a DLQ message from ingestion (the envelope's reason.code).
const (
	CodeInvalidSymbol    = "INVALID_SYMBOL"
	CodeInvalidTimestamp = "INVALID_TIMESTAMP"
	CodeInvalidSeq       = "INVALID_SEQ"
	CodeSeqNotIncreasing = "SEQ_NOT_INCREASING"
	CodeInvalidPrice     = "INVALID_PRICE"
	CodeInvalidQty       = "INVALID_QTY"
	CodeInvalidSide      = "INVALID_SIDE"
	CodeRowError         = "ROW_ERROR" // a row the reader could not parse or check (a *reader.RowError)
)

// Violation is the first rule a tick breaks.
type Violation struct {
	Code    string
	Message string
}

func (v *Violation) Error() string { return v.Code + ": " + v.Message }

func violation(code, format string, args ...any) *Violation {
	return &Violation{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Validate checks one tick on its own: the symbol pattern, a timestamp from 1970 (exclusive) to
// year 9999, seq of at least 1, a positive price and quantity, a known side. What it accepts,
// Encode accepts. The order of the rules is the order of the codes above.
func Validate(t reader.Tick) error {
	switch {
	case !symbolRe.MatchString(t.Symbol):
		return violation(CodeInvalidSymbol, "symbol %q is not upper-case [A-Z0-9]{2,20}", t.Symbol)
	case t.TsUs < 1 || t.TsUs > maxTsUs:
		return violation(CodeInvalidTimestamp, "ts_us %d is outside 1 to %d", t.TsUs, int64(maxTsUs))
	case t.Seq < 1:
		return violation(CodeInvalidSeq, "seq must be at least 1, got %d", t.Seq)
	case t.Price < 1:
		return violation(CodeInvalidPrice, "price must be positive, got %d (scale 8)", t.Price)
	case t.Qty < 1:
		return violation(CodeInvalidQty, "qty must be positive, got %d (scale 8)", t.Qty)
	case t.Side > reader.SideSell:
		return violation(CodeInvalidSide, "side %d is not buy, sell or unknown", t.Side)
	}
	return nil
}

// Validator adds the one rule that needs memory: for each symbol, seq must strictly increase
// within a replay (a file can pass the format check and still go backwards, and a repeat after a
// restart or a doubled file is caught here). A gap is allowed, since rows may have been
// diverted upstream. A tick that fails does not use up its seq. It is safe for concurrent use.
type Validator struct {
	mu   sync.Mutex
	last map[string]int64
}

// NewValidator returns a validator with no history.
func NewValidator() *Validator { return &Validator{last: map[string]int64{}} }

// Reset forgets the history: the next replay starts every symbol again.
func (v *Validator) Reset() {
	v.mu.Lock()
	v.last = map[string]int64{}
	v.mu.Unlock()
}

// Check applies Validate, then the seq rule, and remembers the seq of a good tick.
func (v *Validator) Check(t reader.Tick) error {
	if err := Validate(t); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if last, seen := v.last[t.Symbol]; seen && t.Seq <= last {
		return violation(CodeSeqNotIncreasing, "%s seq %d does not follow %d", t.Symbol, t.Seq, last)
	}
	v.last[t.Symbol] = t.Seq
	return nil
}
