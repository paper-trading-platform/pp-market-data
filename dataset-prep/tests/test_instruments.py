import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from dataset_prep.cli import main
from dataset_prep.instruments import dumps, load_curated
from dataset_prep.tickfile import read_dataset, read_manifest

FIX = Path(__file__).parent / "fixtures"
SCHEMAS = FIX / "instruments"
BINANCE = FIX / "binance"

SYMBOLS = [
    "ADAUSDT",
    "AVAXUSDT",
    "BNBUSDT",
    "BTCUSDT",
    "DOGEUSDT",
    "ETHUSDT",
    "LINKUSDT",
    "SOLUSDT",
    "TRXUSDT",
    "XRPUSDT",
]
# exchangeInfo PRICE_FILTER.tickSize of data-api.binance.vision, read 2026-11-16
TICKS = {
    "ADAUSDT": "0.00010000",
    "AVAXUSDT": "0.00100000",
    "BNBUSDT": "0.01000000",
    "BTCUSDT": "0.01000000",
    "DOGEUSDT": "0.00001000",
    "ETHUSDT": "0.01000000",
    "LINKUSDT": "0.00100000",
    "SOLUSDT": "0.01000000",
    "TRXUSDT": "0.00010000",
    "XRPUSDT": "0.00010000",
}


def schema_errors(doc: Any) -> list[str]:
    schema = json.loads((SCHEMAS / "instruments.schema.json").read_text(encoding="utf-8"))
    common = json.loads((SCHEMAS / "common.schema.json").read_text(encoding="utf-8"))
    registry: Registry[Any] = Registry().with_resource(
        common["$id"], Resource.from_contents(common)
    )
    validator = Draft202012Validator(schema, registry=registry)
    return [
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in validator.iter_errors(doc)
    ]


def check_rules(doc: dict[str, Any]) -> None:
    """The three rules the JSON schema cannot say (contracts/instruments/validate.mjs does)."""
    symbols = [i["symbol"] for i in doc["instruments"]]
    assert symbols == sorted(symbols), "sorted by symbol, plain code-point order"
    assert len(set(symbols)) == len(symbols), "symbols are unique"
    for i in doc["instruments"]:
        assert int(i["tickSize"].replace(".", "")) > 0, "tickSize above zero"


def no_floats(text: str) -> dict[str, Any]:
    def refuse(x: str) -> Any:
        raise AssertionError(f"a JSON number with a fraction: {x}")

    return json.loads(text, parse_float=refuse)  # type: ignore[no-any-return]


# ------------------------------------------------------------ the schema fixtures work


def test_the_contract_samples_behave_as_the_contract_says() -> None:
    valid = json.loads((SCHEMAS / "samples/valid/instruments.json").read_text(encoding="utf-8"))
    assert schema_errors(valid) == []
    for name in ("ticksize-number", "unknown-field"):
        bad = json.loads((SCHEMAS / f"samples/invalid/{name}.json").read_text(encoding="utf-8"))
        assert schema_errors(bad), name


# ------------------------------------------------------------ the curated list


def test_the_curated_list_is_the_ten_symbols_and_valid() -> None:
    doc = load_curated()
    assert schema_errors(doc) == []
    check_rules(doc)
    assert [i["symbol"] for i in doc["instruments"]] == SYMBOLS
    assert doc["formatVersion"] == "1"


def test_curated_entries_are_real_binance_usd_instruments() -> None:
    for i in load_curated()["instruments"]:
        assert i["exchange"] == "Binance"
        assert i["currency"] == "USD"
        assert i["status"] == "active"
        assert i["synthetic"] is False
        assert i["name"].strip() and i["name"] != f"Synthetic {i['symbol']}"


def test_curated_tick_sizes_are_the_exchange_values_as_strings() -> None:
    assert {i["symbol"]: i["tickSize"] for i in load_curated()["instruments"]} == TICKS


def test_real_prices_in_the_committed_sample_sit_on_the_btc_tick_grid() -> None:
    tick = int(TICKS["BTCUSDT"].replace(".", ""))
    ticks = list(read_dataset(BINANCE / "expected")["BTCUSDT"])
    assert len(ticks) == 500
    assert all(t.price % tick == 0 for t in ticks)


def test_the_file_is_written_the_same_way_every_time() -> None:
    text = dumps(load_curated())
    assert text == dumps(load_curated())
    assert text.endswith("}\n")
    assert "\r" not in text
    assert no_floats(text) == load_curated()


# ------------------------------------------------------------ the command: curated


def test_curated_command_writes_the_list(tmp_path: Path) -> None:
    out = tmp_path / "sub" / "i.json"
    assert main(["instruments", "curated", "--out", str(out)]) == 0
    doc = no_floats(out.read_text(encoding="utf-8"))
    assert len(doc["instruments"]) == 10
    assert schema_errors(doc) == []
    assert out.read_text(encoding="utf-8") == dumps(load_curated())


# ------------------------------------------------------------ the command: from-dataset


def make_synth(path: Path, symbols: str = "SYN001,SYN002") -> Path:
    args = ["synth", "--symbols", symbols, "--days", "1", "--rate", "0.01", "--out", str(path)]
    assert main(args) == 0
    return path


def run_from(dataset: Path) -> int:
    return main(["instruments", "from-dataset", str(dataset)])


def written(dataset: Path) -> dict[str, Any]:
    return no_floats((dataset / "instruments.json").read_text(encoding="utf-8"))


def test_a_synthetic_dataset_gets_synthetic_entries_for_exactly_its_symbols(tmp_path: Path) -> None:
    ds = make_synth(tmp_path / "s", "SYN002,SYN001,SYN003")
    assert run_from(ds) == 0
    doc = written(ds)
    assert schema_errors(doc) == []
    check_rules(doc)
    assert [i["symbol"] for i in doc["instruments"]] == ["SYN001", "SYN002", "SYN003"]
    for i in doc["instruments"]:
        assert i["name"] == f"Synthetic {i['symbol']}"
        assert i["exchange"] == "SYNTHETIC"
        assert i["tickSize"] == "0.01000000"
        assert (i["currency"], i["status"], i["synthetic"]) == ("USD", "active", True)


def test_the_e02_valid_sample_is_covered_and_marked_synthetic(valid_copy: Path) -> None:
    assert run_from(valid_copy) == 0
    doc = written(valid_copy)
    manifest_symbols = sorted(s["symbol"] for s in read_manifest(valid_copy)["symbols"])
    assert [i["symbol"] for i in doc["instruments"]] == manifest_symbols == ["BTCUSDT", "ETHUSDT"]
    assert schema_errors(doc) == []
    assert all(i["synthetic"] is True for i in doc["instruments"])  # the data is, so the label is
    btc = next(i for i in doc["instruments"] if i["symbol"] == "BTCUSDT")
    assert btc["name"] == "Bitcoin / Tether"  # the curated name and tick size are kept
    assert btc["tickSize"] == "0.01000000"


def test_a_real_dataset_gets_the_curated_entries_unchanged(tmp_path: Path) -> None:
    ds = tmp_path / "real"
    assert (
        main(
            [
                "binance",
                str(BINANCE),
                "--symbols",
                "BTCUSDT",
                "--out",
                str(ds),
                "--created-at",
                "2026-01-01T00:00:00Z",
            ]
        )
        == 0
    )
    assert run_from(ds) == 0
    doc = written(ds)
    assert doc["instruments"] == [
        next(i for i in load_curated()["instruments"] if i["symbol"] == "BTCUSDT")
    ]
    assert doc["instruments"][0]["synthetic"] is False


def test_an_unknown_symbol_in_a_real_dataset_is_an_error_and_nothing_is_written(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ds = tmp_path / "real"
    assert (
        main(
            [
                "binance",
                str(BINANCE),
                "--symbols",
                "BTCUSDT",
                "--out",
                str(ds),
                "--created-at",
                "2026-01-01T00:00:00Z",
            ]
        )
        == 0
    )
    manifest = json.loads((ds / "manifest.json").read_text(encoding="utf-8"))
    manifest["symbols"][0]["symbol"] = "NEWUSDT"
    (ds / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert run_from(ds) == 1
    err = capsys.readouterr().err
    assert "NEWUSDT" in err
    assert "curated" in err
    assert not (ds / "instruments.json").exists()


def test_the_output_is_deterministic_and_rewriting_gives_the_same_bytes(tmp_path: Path) -> None:
    ds = make_synth(tmp_path / "s")
    assert run_from(ds) == 0
    first = (ds / "instruments.json").read_bytes()
    assert run_from(ds) == 0
    assert (ds / "instruments.json").read_bytes() == first
    other = make_synth(tmp_path / "t")
    assert run_from(other) == 0
    assert (other / "instruments.json").read_bytes() == first


def test_a_folder_that_is_not_a_dataset_is_an_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run_from(tmp_path) == 1
    assert capsys.readouterr().err.startswith("error:")
    assert not (tmp_path / "instruments.json").exists()


def test_the_curated_option_reads_another_list(tmp_path: Path) -> None:
    ds = make_synth(tmp_path / "s", "AAA")
    custom = tmp_path / "c.json"
    doc = {
        "formatVersion": "1",
        "instruments": [
            {
                "symbol": "AAA",
                "name": "Custom",
                "exchange": "X",
                "currency": "USD",
                "tickSize": "0.50000000",
                "status": "active",
                "synthetic": False,
            }
        ],
    }
    custom.write_text(json.dumps(doc), encoding="utf-8")
    assert main(["instruments", "from-dataset", str(ds), "--curated", str(custom)]) == 0
    got = written(ds)["instruments"][0]
    assert (got["name"], got["tickSize"], got["synthetic"]) == ("Custom", "0.50000000", True)


def test_a_bad_curated_file_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    ds = make_synth(tmp_path / "s")
    bad = tmp_path / "bad.json"
    bad.write_text(
        json.dumps({"formatVersion": "1", "instruments": [{"symbol": "AAA", "tickSize": 0.5}]}),
        encoding="utf-8",
    )
    assert main(["instruments", "from-dataset", str(ds), "--curated", str(bad)]) == 1
    assert capsys.readouterr().err.startswith("error:")
    assert not (ds / "instruments.json").exists()


def test_bundled_curated_data_ships_in_the_package() -> None:
    from importlib.resources import files

    assert files("dataset_prep.instruments").joinpath("curated.json").is_file()
    assert files("dataset_prep.instruments").joinpath("README.md").is_file()
