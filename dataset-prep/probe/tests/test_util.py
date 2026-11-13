import pytest

from probe.util import detect_timestamp_unit, is_html, looks_like_header


@pytest.mark.parametrize(
    ("value", "unit"),
    [
        (1768348800, "seconds"),
        (1768348800123, "milliseconds"),
        (1768348800123456, "microseconds"),
        (1768348800123456789, "nanoseconds"),
    ],
)
def test_timestamp_unit_by_magnitude(value: int, unit: str) -> None:
    assert detect_timestamp_unit(value) == unit


def test_header_detection() -> None:
    assert looks_like_header(["agg_trade_id", "price"])
    assert not looks_like_header(["1", "43000.12"])


def test_html_detected_by_content_not_status() -> None:
    assert is_html(b"<!DOCTYPE html><html>", "")
    assert is_html(b"  <html>", "text/plain")
    assert is_html(b"x", "text/html; charset=utf-8")
    assert not is_html(b"Date,Open,High\n2026-01-14,1,2", "text/csv")
