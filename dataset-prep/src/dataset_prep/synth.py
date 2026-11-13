"""Seeded synthetic tick generator: plan D, the guaranteed fallback when no provider works.

Everything is integer arithmetic, so a seed gives the same ticks on every machine and no
binary fraction ever reaches a tick. Fixed-point values have scale `SC` (10**15).

Per symbol, one `random.Random` derived from (seed, symbol) feeds, tick by tick:

- the arrival gap: exponential with the configured mean rate (the negative log of a
  uniform draw, computed with an integer series);
- the price: a log random walk. The log-return is `sigma * z`, where `z` is a standard
  normal approximated by 12 uniform draws (Irwin-Hall, tails cut at 6 sigma) and `sigma`
  follows GARCH(1,1), which produces volatility clustering:
  `var = omega + alpha * r**2 + beta * var`. The walk is kept in a high-precision price,
  and the tick price is that price rounded to a multiple of the tick size, in ONE place
  (`_tick_price`). Positivity holds by construction: the return is clamped to
  `max_move` in log space, and `exp` is a series of even degree, which is positive for
  every argument. The price is also floored at one tick;
- the quantity (a heavy-tailed number of lots) and the side.

There is no wall clock and no global random state.
"""

import hashlib
import random
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from fractions import Fraction
from math import isqrt
from typing import Any, NamedTuple

from dataset_prep.tickfile import Side, Tick

SC = 10**15  # fixed-point scale of every internal value
LN2 = 693_147_180_559_945  # ln 2 at scale SC
UBITS = 40  # bits of one uniform draw
UNIT = 1 << UBITS
MASK = UNIT - 1
NORMAL_TERMS = 12  # Irwin-Hall: the sum of 12 uniforms minus 6 is about N(0, 1)
MAX_RATE = 1_000_000  # trades per second: one per microsecond
MAX_SEED = 2**53  # a seed JSON readers can hold exactly
SIDES: tuple[Side, Side] = ("buy", "sell")
_NUMBER = re.compile(r"[0-9]{1,20}(\.[0-9]{1,30})?")


def _fraction(name: str, value: Any) -> Fraction:
    """An int, a Fraction, or a plain decimal string such as "0.05". Binary fractions (the
    float type) and exponent notation are refused, so no number is a surprise or a huge one."""
    if isinstance(value, Fraction):
        return value
    if type(value) is int:
        return Fraction(value)
    if isinstance(value, str) and _NUMBER.fullmatch(value):
        return Fraction(value)
    raise ValueError(f"{name} must be an int, a Fraction or a plain decimal string, got {value!r}")


class _Scaled(NamedTuple):
    rate_num: int
    rate_den: int
    tick_size: int
    qty_lot: int
    start_price: int | None
    omega: int
    alpha: int
    beta: int
    max_move: int


@dataclass(frozen=True)
class SynthParams:
    """Knobs of the generator. Numbers may be given as int, str ("0.05") or Fraction.

    rate: mean trades per second per symbol (exponential gaps, whole-microsecond stamps).
    tick_size, qty_lot, start_price: integers at scale 8 (0.01 is 1_000_000).
    start_price: None picks a price between 10 and 500 per symbol from its own stream.
    omega, alpha, beta: GARCH(1,1) on the per-trade log-return variance. The defaults give
        a long-run per-trade return of about 0.05 percent.
    max_move: the largest log-return of one trade, 1 at most (about a 2.7x move), which
        also bounds the volatility.
    """

    rate: Fraction | int | str = 1
    tick_size: int = 1_000_000
    qty_lot: int = 1_000_000
    start_price: int | None = None
    omega: Fraction | int | str = "0.0000000125"
    alpha: Fraction | int | str = "0.10"
    beta: Fraction | int | str = "0.85"
    max_move: Fraction | int | str = "0.05"

    def __post_init__(self) -> None:
        rate = _fraction("rate", self.rate)
        if not 0 < rate <= MAX_RATE:
            raise ValueError(f"rate must be above 0 and at most {MAX_RATE} per second")
        for name in ("tick_size", "qty_lot"):
            v = getattr(self, name)
            if type(v) is not int or v < 1:
                raise ValueError(f"{name} must be an int of at least 1")
        if self.start_price is not None and (
            type(self.start_price) is not int or self.start_price < 1
        ):
            raise ValueError("start_price must be None or an int of at least 1")
        for name in ("omega", "alpha", "beta"):
            if _fraction(name, getattr(self, name)) < 0:
                raise ValueError(f"{name} must not be negative")
        if not 0 < _fraction("max_move", self.max_move) <= 1:
            raise ValueError("max_move must be above 0 and at most 1")

    def _scaled(self) -> _Scaled:
        def fp(x: Fraction | int | str) -> int:
            f = Fraction(x)
            return f.numerator * SC // f.denominator

        rate = Fraction(self.rate)
        return _Scaled(
            rate.numerator,
            rate.denominator,
            self.tick_size,
            self.qty_lot,
            self.start_price,
            fp(self.omega),
            fp(self.alpha),
            fp(self.beta),
            max(fp(self.max_move), 1),
        )


# ---------------------------------------------------------------- integer maths


def _exp_fp(r: int) -> int:
    """exp(r) at scale SC for r at scale SC. A degree-6 series of r/8, squared three times.

    The degree is even, so the series is positive for any argument, and so is its square:
    the result is always above zero. Relative error about 7e-10 at |r| = 1 and smaller
    below; it grows beyond that (the generator never goes past 1, see `max_move`).
    """
    x = r // 8
    term = total = SC
    for k in range(1, 7):
        term = term * x // (SC * k)
        total += term
    for _ in range(3):
        total = total * total // SC
    return total


def _neg_ln_unit(u: int) -> int:
    """-ln(u / 2**40) at scale SC, for an integer u in [1, 2**40]. Always 0 or more.

    u = m * 2**k with m in [1, 2): ln(u) = k ln 2 + 2 atanh((m - 1) / (m + 1)), and the
    atanh series converges quickly because (m - 1) / (m + 1) is below 1/3.
    """
    k = u.bit_length() - 1
    m = (u << 60) >> k  # m at scale 2**60
    y = (m - (1 << 60)) * SC // (m + (1 << 60))
    y2 = y * y // SC
    term, total = y, 0
    for j in range(12):
        total += term // (2 * j + 1)
        term = term * y2 // SC
    return UBITS * LN2 - (k * LN2 + 2 * total)


def _tick_price(p: int, tick: int) -> int:
    """The one place the walk is rounded to the grid: p is the price at scale 8 times SC."""
    return max((p + SC * tick // 2) // (SC * tick), 1) * tick


# ---------------------------------------------------------------- generator


def generate(
    seed: int,
    symbols: Sequence[str],
    start_us: int,
    end_us: int,
    params: SynthParams | None = None,
) -> dict[str, Iterator[Tick]]:
    """One lazy tick iterator per symbol over [start_us, end_us), seq from 1.

    A symbol's ticks depend only on (seed, symbol, range, params): adding, removing or
    reordering other symbols changes nothing.
    """
    if type(seed) is not int or not 0 <= seed < MAX_SEED:
        raise ValueError(f"seed must be an int from 0 to {MAX_SEED - 1}")
    if not symbols or isinstance(symbols, str):
        raise ValueError("symbols must be a non-empty list")
    if len(set(symbols)) != len(symbols):
        raise ValueError("symbols must not repeat")
    for s in symbols:
        Tick(s, 0, 1, 1, 1, "buy")  # raises ValueError for a symbol the format does not allow
    if type(start_us) is not int or type(end_us) is not int or start_us < 0 or end_us <= start_us:
        raise ValueError("need 0 <= start_us < end_us, both ints")
    scaled = (params or SynthParams())._scaled()
    return {s: _walk(seed, s, start_us, end_us, scaled) for s in symbols}


def _walk(seed: int, symbol: str, start_us: int, end_us: int, sc: _Scaled) -> Iterator[Tick]:
    digest = hashlib.sha256(f"{seed}:{symbol}".encode()).digest()
    rng = random.Random(int.from_bytes(digest, "big"))  # noqa: S311  not for security
    tick = sc.tick_size
    drawn_price = (10 + rng.randrange(491)) * 10**8  # always drawn: the stream never shifts
    price = sc.start_price if sc.start_price is not None else drawn_price
    p = max(price * SC, tick * SC)  # the walk's price at scale 8 times SC
    floor = tick * SC
    cap = sc.max_move * sc.max_move // SC  # variance cap: sigma never exceeds max_move
    persistence = sc.alpha + sc.beta
    var = sc.omega * SC // (SC - persistence) if persistence < SC else sc.omega
    var = min(var, cap)
    clock = start_us * SC  # microseconds at scale SC: the sub-microsecond part is carried
    seq = 0
    while True:
        u = rng.getrandbits(UBITS) + 1
        clock += _neg_ln_unit(u) * 1_000_000 * sc.rate_den // sc.rate_num
        ts = clock // SC
        if ts >= end_us:
            return
        bits = rng.getrandbits(NORMAL_TERMS * UBITS)
        total = 0
        for i in range(NORMAL_TERMS):
            total += (bits >> (i * UBITS)) & MASK
        z = (total - (NORMAL_TERMS // 2) * UNIT) * SC >> UBITS
        r = isqrt(var * SC) * z // SC
        r = max(-sc.max_move, min(sc.max_move, r))
        p = max(p * _exp_fp(r) // SC, floor)
        var = min(sc.omega + sc.alpha * r * r // (SC * SC) + sc.beta * var // SC, cap)
        lots = 1 + rng.getrandbits(10)
        qty = (lots * lots // 64 + 1) * sc.qty_lot
        side = SIDES[rng.getrandbits(1)]
        seq += 1
        yield Tick(symbol, ts, seq, _tick_price(p, tick), qty, side)
