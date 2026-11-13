import random
from decimal import Decimal
from fractions import Fraction
from itertools import islice

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from dataset_prep.synth import (
    SynthParams,
    _exp_fp,
    _neg_ln_unit,
    generate,
)
from dataset_prep.tickfile import DAY_US, Tick

START = 20_089 * DAY_US  # 2025-01-02 00:00:00 UTC
HOUR = 3_600_000_000
SC = 10**15  # the fixed-point scale of the helpers


def run(symbols: list[str], seed: int = 42, hours: int = 1, **p: object) -> dict[str, list[Tick]]:
    got = generate(seed, symbols, START, START + hours * HOUR, SynthParams(**p))  # type: ignore[arg-type]
    return {s: list(it) for s, it in got.items()}


# ------------------------------------------------------------ helpers


@pytest.mark.parametrize("r", [-5, -1, -0.5, -0.05, -0.0001, 0, 0.0001, 0.05, 0.5, 1, 5])
def test_exp_helper_is_close_and_always_positive(r: float) -> None:
    fp = _exp_fp(int(Fraction(r) * SC))
    assert fp > 0  # for any argument, which is what keeps prices above zero
    if abs(r) <= 1:
        exact = Decimal(str(r)).exp()
        assert abs(Decimal(fp) / SC - exact) / exact < Decimal("1e-8")


@pytest.mark.parametrize("u", [1, 2, 3, 1000, 2**39, 2**40 - 1, 2**40])
def test_negative_log_helper(u: int) -> None:
    got = Decimal(_neg_ln_unit(u)) / SC
    exact = -(Decimal(u) / Decimal(2**40)).ln()
    assert abs(got - exact) < Decimal("1e-9")


# ------------------------------------------------------------ shape


def test_basic_shape_and_types() -> None:
    data = run(["SYN001", "SYN002"], rate=2)
    assert sorted(data) == ["SYN001", "SYN002"]
    for sym, ticks in data.items():
        assert len(ticks) > 1000
        for i, t in enumerate(ticks, 1):
            assert t.symbol == sym
            assert t.seq == i
            for v in (t.ts_us, t.seq, t.price, t.qty):
                assert type(v) is int  # never a binary fraction
            assert t.side in ("buy", "sell")
            assert START <= t.ts_us < START + HOUR


def test_generate_is_lazy() -> None:
    got = generate(1, ["SYN001"], START, START + 30 * DAY_US, SynthParams())
    first = list(islice(got["SYN001"], 3))  # a month of ticks is not built to take three
    assert [t.seq for t in first] == [1, 2, 3]


def test_mean_arrival_rate_and_exponential_gaps() -> None:
    ticks = run(["SYN001"], hours=4, rate=5)["SYN001"]
    n = len(ticks)
    assert abs(n - 5 * 4 * 3600) < 6 * (5 * 4 * 3600) ** 0.5  # Poisson, six sigma
    gaps = [b.ts_us - a.ts_us for a, b in zip(ticks, ticks[1:], strict=False)]
    mean = sum(gaps) / len(gaps)
    var = sum((g - mean) ** 2 for g in gaps) / len(gaps)
    assert abs(mean - 200_000) / 200_000 < 0.03
    assert abs(var**0.5 / mean - 1) < 0.05  # an exponential has std == mean


def test_prices_are_multiples_of_the_tick_size() -> None:
    for t in run(["SYN001"], tick_size=25_000_000)["SYN001"]:
        assert t.price % 25_000_000 == 0
        assert t.price >= 25_000_000


def test_quantities_are_positive_lots() -> None:
    qtys = [t.qty for t in run(["SYN001"], qty_lot=500_000)["SYN001"]]
    assert min(qtys) >= 500_000
    assert all(q % 500_000 == 0 for q in qtys)
    assert len(set(qtys)) > 20  # it varies


def test_both_sides_occur_about_equally() -> None:
    ticks = run(["SYN001"], rate=5)["SYN001"]
    buys = sum(t.side == "buy" for t in ticks)
    assert 0.45 < buys / len(ticks) < 0.55


def test_explicit_start_price_is_the_start() -> None:
    ticks = run(["SYN001"], start_price=100_00000000, tick_size=1_000_000, max_move="0.0001")
    assert abs(ticks["SYN001"][0].price - 100_00000000) < 100_00000000 // 100


# ------------------------------------------------------------ determinism and independence


def test_same_seed_same_ticks_and_other_seed_differs() -> None:
    a = run(["SYN001", "SYN002"], seed=7)
    assert a == run(["SYN001", "SYN002"], seed=7)
    b = run(["SYN001", "SYN002"], seed=8)
    assert a["SYN001"] != b["SYN001"]
    assert a["SYN002"] != b["SYN002"]


def test_a_symbol_does_not_depend_on_the_others() -> None:
    alone = run(["SYN002"])["SYN002"]
    among = run(["SYN001", "SYN002", "SYN003"])["SYN002"]
    other_order = run(["SYN003", "SYN002"])["SYN002"]
    assert alone == among == other_order


def test_symbols_differ_from_each_other() -> None:
    d = run(["SYN001", "SYN002"])
    assert [t.price for t in d["SYN001"][:50]] != [t.price for t in d["SYN002"][:50]]


def test_global_random_state_is_untouched() -> None:
    random.seed(123)
    state = random.getstate()
    run(["SYN001"])
    assert random.getstate() == state  # no global randomness


# ------------------------------------------------------------ volatility clustering


def autocorr(xs: list[float], lag: int = 1) -> float:
    n = len(xs)
    mean = sum(xs) / n
    num = sum((xs[i] - mean) * (xs[i + lag] - mean) for i in range(n - lag))
    den = sum((x - mean) ** 2 for x in xs)
    return num / den


def abs_returns(ticks: list[Tick]) -> list[float]:
    return [abs(b.price - a.price) / a.price for a, b in zip(ticks, ticks[1:], strict=False)]


def test_volatility_clusters() -> None:
    """The lag-1 autocorrelation of absolute returns is clearly positive, while the same
    returns shuffled (no clustering left) have none. Over 150k trades the standard error of
    an autocorrelation is about 0.003, so 0.05 is far from chance."""
    ticks = run(
        ["SYN001"],
        hours=10,
        rate=5,
        tick_size=1,  # near-exact prices, so rounding does not hide the clusters
        start_price=100_00000000,
        omega="0.00000002",
        alpha="0.2",
        beta="0.75",
    )["SYN001"]
    rets = abs_returns(ticks)
    assert len(rets) > 150_000
    assert autocorr(rets) > 0.05
    shuffled = rets[:]
    random.Random(1).shuffle(shuffled)  # noqa: S311
    assert abs(autocorr(shuffled)) < 0.02


# ------------------------------------------------------------ properties


params = st.fixed_dictionaries(
    {
        "rate": st.sampled_from(["0.5", "1", "3", "20"]),
        "tick_size": st.sampled_from([1, 1_000, 1_000_000, 50_000_000]),
        "omega": st.sampled_from(["0", "0.00000001", "0.001", "5"]),
        "alpha": st.sampled_from(["0", "0.1", "0.5", "3"]),
        "beta": st.sampled_from(["0", "0.8", "0.99", "4"]),  # 3 and 4 are explosive
        "max_move": st.sampled_from(["0.001", "0.05", "0.5", "1"]),
    }
)


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(seed=st.integers(min_value=0, max_value=2**53 - 1), p=params)
def test_invariants_hold_for_any_seed_and_parameters(seed: int, p: dict[str, object]) -> None:
    data = generate(seed, ["SYN001", "SYN002"], START, START + 120_000_000, SynthParams(**p))  # type: ignore[arg-type]
    for sym, it in data.items():
        prev_ts = 0
        n = 0
        for t in it:
            n += 1
            assert t.symbol == sym
            assert t.seq == n  # strictly +1 from 1
            assert t.price >= max(1, int(p["tick_size"])) > 0  # type: ignore[call-overload]
            assert t.price % int(p["tick_size"]) == 0  # type: ignore[call-overload]
            assert t.qty > 0
            assert t.ts_us >= prev_ts  # non-decreasing
            assert START <= t.ts_us < START + 120_000_000
            prev_ts = t.ts_us


# ------------------------------------------------------------ bad arguments


@pytest.mark.parametrize(
    "kwargs",
    [
        {"seed": -1},
        {"seed": 2**53},
        {"seed": 1.5},
        {"symbols": ["btc"]},
        {"symbols": []},
        {"symbols": ["SYN001", "SYN001"]},
        {"start_us": START, "end_us": START},
        {"start_us": -1},
    ],
)
def test_generate_rejects_bad_arguments(kwargs: dict[str, object]) -> None:
    args: dict[str, object] = {
        "seed": 1,
        "symbols": ["SYN001"],
        "start_us": START,
        "end_us": START + HOUR,
        "params": SynthParams(),
    }
    args.update(kwargs)
    with pytest.raises((ValueError, TypeError)):
        generate(**args)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"rate": 0},
        {"rate": "-1"},
        {"rate": 2_000_000},  # more than one trade per microsecond
        {"tick_size": 0},
        {"qty_lot": 0},
        {"start_price": 0},
        {"omega": "-0.1"},
        {"alpha": "-1"},
        {"beta": "-1"},
        {"max_move": 0},
    ],
)
def test_params_reject_bad_values(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        SynthParams(**kwargs)  # type: ignore[arg-type]


# ------------------------------------------------------------ review follow-ups


def test_high_arrival_rates_keep_their_mean() -> None:
    """Gaps are not floored to whole microseconds one by one: the remainder is carried, so
    the effective rate matches the nominal one even near one trade per 10 microseconds."""

    got = generate(5, ["SYN001"], START, START + 2_000_000, SynthParams(rate=100_000))
    n = sum(1 for _ in got["SYN001"])
    assert abs(n - 200_000) < 3_000  # Poisson sigma is about 450; the old bias was +10 000


def test_max_move_bounds_every_return() -> None:
    p = SynthParams(tick_size=1, start_price=100_00000000, max_move="0.001", omega="1", alpha="1")
    got = generate(3, ["SYN001"], START, START + 600_000_000, p)
    ticks = list(got["SYN001"])
    assert len(ticks) > 300
    for a, b in zip(ticks, ticks[1:], strict=False):
        assert abs(b.price - a.price) <= a.price * 0.00101  # exp(0.001) - 1 plus a rounding unit


def test_max_move_above_one_is_refused() -> None:
    with pytest.raises(ValueError):
        SynthParams(max_move="1.5")


def test_start_price_below_the_tick_or_tick_above_the_price() -> None:
    low = run(["SYN001"], start_price=1, tick_size=1_000_000)["SYN001"]
    assert all(t.price >= 1_000_000 for t in low)
    high = run(["SYN001"], start_price=5, tick_size=10**30)["SYN001"]
    assert all(t.price % 10**30 == 0 and t.price >= 10**30 for t in high)


@pytest.mark.parametrize(
    "bad", [0.1, float("inf"), True, Decimal("0.1"), None, "1e100000000", "x", "", "1" * 40]
)
def test_numbers_must_be_int_str_or_fraction(bad: object) -> None:
    with pytest.raises(ValueError):
        SynthParams(rate=bad)  # type: ignore[arg-type]


def test_golden_vector_pins_the_stream() -> None:
    """A fixed hash of the first ticks for seed 42. If this fails, the generator's output
    changed: that is a change to every dataset made with a seed, so do it on purpose."""
    import hashlib

    got = generate(42, ["SYN001"], START, START + DAY_US, SynthParams(rate=2))
    h = hashlib.sha256()
    for t in islice(got["SYN001"], 2000):
        h.update(f"{t.ts_us},{t.seq},{t.price},{t.qty},{t.side}\n".encode())
    assert h.hexdigest() == GOLDEN


GOLDEN = "65611c2e450e12e07a3ecf5944c349a86fbdbcd875063a0a595b502170dc3a0f"
