import pytest
from hypothesis import given
from hypothesis import strategies as st

from dataset_prep.tickfile import Tick, format_decimal8, parse_decimal8


def test_parse_and_format_examples() -> None:
    assert parse_decimal8("95000.00000000") == 9_500_000_000_000
    assert parse_decimal8("0.00000001") == 1
    assert parse_decimal8("1.00100000") == 100_100_000
    assert format_decimal8(1) == "0.00000001"
    assert format_decimal8(9_500_000_000_000) == "95000.00000000"


@pytest.mark.parametrize(
    "bad",
    [
        "1.0",  # too few fractional digits
        "1.123456789",  # nine digits: no silent rounding
        "0.00000000",  # zero
        "-1.00000000",
        "+1.00000000",
        "1",
        "",
        "abc",
        " 1.00000000",
        "1.00000000 ",
        "1e5",
        ".50000000",
        "1,00000000",
        "٣.00000000",  # an Arabic-Indic digit is not an ASCII digit
        "1.0000000٣",
    ],
)
def test_parse_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_decimal8(bad)


@pytest.mark.parametrize("bad", [0, -1, -100_000_000])
def test_format_rejects_zero_and_negative(bad: int) -> None:
    with pytest.raises(ValueError):
        format_decimal8(bad)


def test_format_rejects_non_int() -> None:
    with pytest.raises(TypeError):
        format_decimal8(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        format_decimal8(True)


def test_last_digit_survives_eight_decimals() -> None:
    # 8-decimal prices must not lose the last digit (the folder's pitfall)
    s = "67890.12345679"
    assert format_decimal8(parse_decimal8(s)) == s


canonical = st.builds(
    lambda whole, frac: f"{whole}.{frac:08d}",
    st.integers(min_value=0, max_value=10**15),
    st.integers(min_value=0, max_value=10**8 - 1),
).filter(lambda s: s != "0.00000000")


@given(canonical)
def test_format_of_parse_is_identity(s: str) -> None:
    assert format_decimal8(parse_decimal8(s)) == s


@given(st.integers(min_value=1, max_value=10**24))
def test_parse_of_format_is_identity(n: int) -> None:
    assert parse_decimal8(format_decimal8(n)) == n


@pytest.mark.parametrize(
    "kwargs",
    [
        {"symbol": "btcusdt"},
        {"symbol": "B"},
        {"ts_us": -1},
        {"seq": 0},
        {"price": 0},
        {"qty": -5},
        {"side": "long"},
        {"price": 1.5},
    ],
)
def test_tick_rejects_invalid_fields(kwargs: dict[str, object]) -> None:
    base: dict[str, object] = {
        "symbol": "BTCUSDT",
        "ts_us": 0,
        "seq": 1,
        "price": 1,
        "qty": 1,
        "side": "buy",
    }
    base.update(kwargs)
    with pytest.raises((ValueError, TypeError)):
        Tick(**base)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", ["007.50000000", "00.50000000", "01.00000000"])
def test_leading_zeros_are_rejected(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_decimal8(bad)


def test_zero_before_the_point_is_fine() -> None:
    assert parse_decimal8("0.50000000") == 50_000_000
