// Package latest keeps price:latest:<SYMBOL> in Valkey equal to the newest tick per symbol (the
// read model of contracts/read-models/README.md, and each symbol's replay clock, ADR-017).
//
// "Newer" is decided by (tsUs, seq), never by arrival order, and the comparison runs inside one Lua
// script so that concurrent writers cannot interleave a read and a write.
package latest

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

// KeyPrefix is the key of a symbol's hash, followed by the symbol.
const KeyPrefix = "price:latest:"

// script writes the hash only when (tsUs, seq) is newer than the stored one. The numbers arrive as
// decimal strings and are compared as strings (a longer one is larger, equal lengths compare by
// digits): Lua numbers are doubles and lose exactness above 2^53, and tsUs may go to 2.5e17. Only
// non-negative integers without leading zeros are ever stored (Go's strconv writes them), so this is
// exact. A missing or malformed stored value counts as older.
const script = `
local function canon(s) return s and string.match(s, '^[1-9]%d*$') or (s == '0' and '0') or nil end
local function gt(a, b)
  if #a ~= #b then return #a > #b end
  return a > b
end
local cur = redis.call('HMGET', KEYS[1], 'tsUs', 'seq')
local ts, sq = canon(cur[1]), canon(cur[2])
if ts and sq then
  if gt(ts, ARGV[2]) then return 0 end
  if ts == ARGV[2] and not gt(ARGV[3], sq) then return 0 end
end
redis.call('HSET', KEYS[1], 'price', ARGV[1], 'tsUs', ARGV[2], 'seq', ARGV[3])
return 1
`

// Reduce returns the newest tick of each symbol in the batch by (TsUs, Seq). The order of the result
// is the order in which the symbols first appear. The input is not changed.
func Reduce(batch []consume.Tick) []consume.Tick {
	idx := make(map[string]int, 16)
	out := make([]consume.Tick, 0, 16)
	for _, t := range batch {
		i, ok := idx[t.Symbol]
		if !ok {
			idx[t.Symbol] = len(out)
			out = append(out, t)
			continue
		}
		if cur := out[i]; t.TsUs > cur.TsUs || (t.TsUs == cur.TsUs && t.Seq > cur.Seq) {
			out[i] = t
		}
	}
	return out
}

// FormatPrice writes a scale-8 integer as the Price8 string, with integer arithmetic only.
func FormatPrice(p int64) string {
	sign := ""
	u := uint64(p)
	if p < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%08d", sign, u/100000000, u%100000000)
}

// Config of the Updater.
type Config struct {
	Client redis.UniversalClient
}

// New makes an Updater.
func New(cfg Config) *Updater { return &Updater{cl: cfg.Client} }

// Updater is a consume.Handler. Redelivery is harmless: a tick that is not newer changes nothing.
type Updater struct {
	cl redis.UniversalClient
}

// Handle writes the newest tick of every symbol of the batch, one script call per symbol in one
// pipeline round trip. Any failure is returned, so the harness hands the batch over again.
func (u *Updater) Handle(ctx context.Context, batch []consume.Tick) error {
	newest := Reduce(batch)
	if len(newest) == 0 {
		return nil
	}
	pipe := u.cl.Pipeline()
	for _, t := range newest {
		pipe.Eval(ctx, script, []string{KeyPrefix + t.Symbol},
			FormatPrice(t.Price), strconv.FormatInt(t.TsUs, 10), strconv.FormatInt(t.Seq, 10))
	}
	cmds, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("latest price update: %w", err)
	}
	var errs []error
	for _, c := range cmds {
		if c.Err() != nil {
			errs = append(errs, c.Err())
		}
	}
	return errors.Join(errs...)
}
