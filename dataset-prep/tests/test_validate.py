from pathlib import Path
from typing import Any

import pytest

from dataset_prep.tickfile import Problem, total_rows, validate_dataset

from .conftest_helpers import FIXTURES, INVALID_CASES, rewrite_file, rewrite_manifest

# The reason each E0.2 invalid sample must be rejected with: the same words as contracts/Makefile.
EXPECTED = {
    "wrong-header": "header must",
    "unsorted-rows": "not sorted",
    "seq-gap": "seq gap",
    "seq-not-restart": "seq gap",
    "price-9-decimals": "price must",
    "price-zero": "price must",
    "symbol-mismatch": "symbol must",
    "row-outside-day": "outside the file",
    "wrong-sha256": "sha256 does not match",
    "manifest-row-count": "rows does not match",
    "missing-file": "file is missing",
}


def test_every_e02_invalid_sample_has_an_expectation() -> None:
    assert sorted(EXPECTED) == INVALID_CASES


def test_valid_sample_has_no_problems(valid_dir: Path) -> None:
    assert validate_dataset(valid_dir) == []
    assert total_rows(valid_dir) == 80


@pytest.mark.parametrize("case", INVALID_CASES)
def test_invalid_sample_is_rejected_with_its_reason(case: str) -> None:
    problems = validate_dataset(FIXTURES / "invalid" / case)
    assert problems, f"{case} passed"
    assert any(EXPECTED[case] in p.reason for p in problems), [str(p) for p in problems]
    for p in problems:  # the `<file>:<line>: <reason>` shape of contracts/ticks/validate.mjs
        assert str(p) == f"{p.file}:{p.line}: {p.reason}"
        assert p.line >= 1


def test_problem_lines_name_the_file_and_row() -> None:
    problems = validate_dataset(FIXTURES / "invalid" / "price-zero")
    assert str(problems[0]) == (
        "BTCUSDT/BTCUSDT-2026-01-02.csv.gz:2: price must be greater than 0 with exactly 8 decimals"
    )


def reasons(path: Path) -> list[str]:
    return [p.reason for p in validate_dataset(path)]


def test_unlisted_tick_file_is_invalid(valid_copy: Path) -> None:
    (valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-09.csv.gz").write_bytes(b"x")
    assert any("not listed" in r for r in reasons(valid_copy))


def test_missing_manifest_and_broken_json(tmp_path: Path) -> None:
    assert any("manifest" in r for r in reasons(tmp_path))
    (tmp_path / "manifest.json").write_text("{nope", encoding="utf-8")
    assert any("invalid JSON" in r for r in reasons(tmp_path))


def test_not_gzip_is_invalid(valid_copy: Path) -> None:
    (valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-02.csv.gz").write_bytes(b"plain text")
    assert any("invalid gzip" in r for r in reasons(valid_copy))


def test_truncated_gzip_is_invalid(valid_copy: Path) -> None:
    f = valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-02.csv.gz"
    f.write_bytes(f.read_bytes()[:-30])
    assert any("invalid gzip" in r for r in reasons(valid_copy))


def test_crlf_is_invalid(valid_copy: Path) -> None:
    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", lambda t: t.replace("\n", "\r\n"))
    assert any("CRLF" in r for r in reasons(valid_copy))


def test_empty_file_and_header_only_are_invalid(valid_copy: Path) -> None:
    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", lambda _t: "")
    assert any("empty" in r for r in reasons(valid_copy))
    rewrite_file(
        valid_copy,
        "ETHUSDT/ETHUSDT-2026-01-02.csv.gz",
        lambda t: t.split("\n")[0] + "\n",
    )
    assert any("at least one row" in r for r in reasons(valid_copy))


def test_wrong_field_count_and_bad_side(valid_copy: Path) -> None:
    def bad(t: str) -> str:
        lines = t.split("\n")
        lines[2] = "BTCUSDT,1767312001000000,2,95000.01000000,1.00100000"
        lines[3] = lines[3].rsplit(",", 1)[0] + ",long"
        return "\n".join(lines)

    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", bad)
    got = reasons(valid_copy)
    assert any("exactly 6" in r for r in got)
    assert any("side must be" in r for r in got)


def test_equal_timestamps_are_fine_but_going_back_is_not(valid_copy: Path) -> None:
    def same_ts(t: str) -> str:
        lines = t.split("\n")
        lines[3] = lines[3].replace("1767312002000000", "1767312001000000")
        return "\n".join(lines)

    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", same_ts)
    got = [r for r in reasons(valid_copy) if "sorted" in r]
    assert got == []  # equal timestamps are allowed; only the metadata (lastTsUs) is untouched


@pytest.mark.parametrize(
    ("mutate", "expected"),
    [
        (lambda m: m.update(formatVersion="2"), "formatVersion"),
        (lambda m: m.pop("datasetId"), "datasetId"),
        (lambda m: m.update(datasetId=""), "datasetId"),
        (lambda m: m.update(createdAt="not a date"), "createdAt"),
        (lambda m: m.update(source="kraken"), "source"),
        (lambda m: m.update(synthetic="yes"), "synthetic"),
        (lambda m: m.update(seed=1.5), "seed"),
        (lambda m: m.update(seed=True), "seed"),
        (lambda m: m.update(priceScale=6), "scale"),
        (lambda m: m.update(symbols={}), "symbols"),
        (lambda m: m["symbols"].append(m["symbols"][0]), "duplicate symbol"),
        (lambda m: m["symbols"][0].update(symbol="btc"), "symbol"),
        (lambda m: m["symbols"][0].update(files=[]), "must have files"),
        (lambda m: m["symbols"][0]["files"][0].update(path="../x.csv.gz"), "relative"),
        (lambda m: m["symbols"][0]["files"][0].update(path="C:\\x.csv.gz"), "relative"),
        (lambda m: m["symbols"][0]["files"][0].update(date="2026-13-45"), "date"),
        (lambda m: m["symbols"][0]["files"][0].update(rows="20"), "rows does not match"),
        (lambda m: m["symbols"][0]["files"][0].update(rows=True), "rows does not match"),
    ],
)
def test_manifest_problems(valid_copy: Path, mutate: Any, expected: str) -> None:
    rewrite_manifest(valid_copy, mutate)
    assert any(expected in r for r in reasons(valid_copy)), reasons(valid_copy)


def test_validator_never_raises_on_odd_manifest_shapes(valid_copy: Path) -> None:
    for text in ("[]", "null", '{"symbols": [1, null]}', '{"symbols": [{"files": 3}]}'):
        (valid_copy / "manifest.json").write_text(text, encoding="utf-8")
        assert validate_dataset(valid_copy)  # reported, not raised


def test_total_rows_of_a_broken_dataset_is_still_a_number(valid_copy: Path) -> None:
    (valid_copy / "manifest.json").write_text("{nope", encoding="utf-8")
    assert total_rows(valid_copy) == 0


def test_problem_is_a_plain_value() -> None:
    assert Problem("a", 1, "b") == Problem("a", 1, "b")


def test_validator_does_not_raise_on_huge_numbers_or_deep_json(valid_copy: Path) -> None:
    rewrite_file(
        valid_copy,
        "BTCUSDT/BTCUSDT-2026-01-02.csv.gz",
        lambda t: t.replace("1767312001000000", "9" * 5000, 1),
    )
    assert any("ts_us" in r for r in reasons(valid_copy))
    rewrite_file(
        valid_copy,
        "ETHUSDT/ETHUSDT-2026-01-02.csv.gz",
        lambda t: t.replace(",2,", "," + "9" * 5000 + ",", 1),
    )
    assert any("seq" in r for r in reasons(valid_copy))
    (valid_copy / "manifest.json").write_text("[" * 100_000, encoding="utf-8")
    assert validate_dataset(valid_copy)  # reported, not raised


def test_leading_zeros_in_a_price_are_invalid(valid_copy: Path) -> None:
    rewrite_file(
        valid_copy,
        "BTCUSDT/BTCUSDT-2026-01-02.csv.gz",
        lambda t: t.replace("95000.00000000", "095000.00000000", 1),
    )
    assert any("price must" in r for r in reasons(valid_copy))


def test_a_folder_named_like_a_tick_file_is_not_a_tick_file(valid_copy: Path) -> None:
    (valid_copy / "BTCUSDT" / "BTCUSDT-2026-01-09.csv.gz").mkdir()
    assert validate_dataset(valid_copy) == []


def test_going_back_in_time_is_rejected(valid_copy: Path) -> None:
    def back(t: str) -> str:
        lines = t.split("\n")
        lines[3] = lines[3].replace("1767312002000000", "1767312000500000")
        return "\n".join(lines)

    rewrite_file(valid_copy, "BTCUSDT/BTCUSDT-2026-01-02.csv.gz", back)
    assert any("not sorted" in r for r in reasons(valid_copy))
