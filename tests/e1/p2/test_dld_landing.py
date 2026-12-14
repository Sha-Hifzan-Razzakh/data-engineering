"""DLD landing folder and record step: dates, keys, aliases, discovery, atomic moves."""

from __future__ import annotations

import errno
import os
import shutil
from pathlib import Path

import pytest

from de_core.errors import ConfigError, ReturnCode
from e1.p2 import dld_landing
from e1.p2.dld import combine
from e1.p2.dld_landing import (
    DATASETS,
    LandingFile,
    archive_path,
    dataset_spec,
    discover,
    hash_key,
    iso_date,
    move_atomic,
    sha256_file,
)

FIXTURES = Path(__file__).parent / "fixtures" / "dld"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("05-01-2024", "2024-01-05"),  # Dubai Pulse DD-MM-YYYY
        ("5-1-2024", "2024-01-05"),
        ("31/12/2023", "2023-12-31"),  # day first, not the US order
        ("2024-01-05", "2024-01-05"),
        ("2024-01-05 10:30:00", "2024-01-05"),
        ("05.01.2024", "2024-01-05"),
        ("31-02-2024", None),  # not a real date
        ("", None),
        ("  ", None),
        (None, None),
        ("yesterday", None),
    ],
)
def test_iso_date(raw: str | None, expected: str | None) -> None:
    assert iso_date(raw) == expected


def test_hash_key_is_stable_and_normalised() -> None:
    parts = ("a", "b")
    first = hash_key({"a": "Marina Realty", "b": "15-06-2024"}, parts)
    assert first.startswith("h:") and len(first) == 2 + 64
    # case, surrounding spaces and Unicode composition don't change the key
    assert hash_key({"a": "  marina REALTY ", "b": "15-06-2024"}, parts) == first
    assert hash_key({"a": "Marina Realty", "b": "16-06-2024"}, parts) != first
    # field order is part of the definition
    assert hash_key({"a": "15-06-2024", "b": "Marina Realty"}, parts) != first
    # missing and blank fields hash the same
    assert hash_key({"a": "x"}, parts) == hash_key({"a": "x", "b": ""}, parts)


def test_transaction_record_step_keeps_raw_fields() -> None:
    spec = dataset_spec("transactions")
    raw = {
        "transaction_id": " 1-11-2024-1001 ",
        "instance_date": "05-01-2024",
        "reg_type_en": "Off-Plan Properties",
    }
    out = spec.prepare(raw)
    assert out["instance_date"] == "05-01-2024"  # raw value untouched
    assert out["instance_date_iso"] == "2024-01-05"
    assert out["dld_key"] == "1-11-2024-1001" and out["dld_key_is_hash"] == "false"
    assert out["is_off_plan"] == "true"
    assert spec.prepare({"reg_type_en": "Existing Properties"})["is_off_plan"] == "false"
    assert spec.prepare({})["is_off_plan"] is None
    assert raw["transaction_id"] == " 1-11-2024-1001 "  # the input dict is not mutated


def test_blank_transaction_id_gets_a_hash_key() -> None:
    spec = dataset_spec("transactions")
    record = {"transaction_id": "", "instance_date": "04-02-2024", "actual_worth": "500000"}
    out = spec.prepare(record)
    assert out["dld_key_is_hash"] == "true"
    assert out["dld_key"] == spec.prepare(dict(record))["dld_key"]  # deterministic
    assert out["dld_key"] != spec.prepare({**record, "actual_worth": "500001"})["dld_key"]


def test_portal_headers_map_onto_dubai_pulse_names() -> None:
    spec = dataset_spec("transactions")
    out = spec.prepare(
        {"transaction_number": "T-9", "transaction_date": "2024-03-01", "amount": "100"}
    )
    assert out["transaction_id"] == "T-9" and out["dld_key"] == "T-9"
    assert out["instance_date_iso"] == "2024-03-01"
    assert out["actual_worth"] == "100"
    # a Dubai Pulse field that is present wins over the alias
    both = spec.prepare({"transaction_id": "A", "transaction_number": "B"})
    assert both["dld_key"] == "A"


def test_unknown_dataset_is_a_config_error() -> None:
    with pytest.raises(ConfigError, match="unknown DLD dataset"):
        dataset_spec("valuations")
    assert set(DATASETS) == {"transactions", "projects", "brokers"}


def test_discover_skips_partial_hidden_and_other_files(tmp_path: Path) -> None:
    folder = tmp_path / "transactions"
    folder.mkdir()
    shutil.copy(FIXTURES / "transactions_2024_01.csv", folder / "b.csv")
    (folder / "a.CSV").write_text("transaction_id\nx\n")
    (folder / "c.csv.part").write_text("in flight")
    (folder / ".hidden.csv").write_text("x")
    (folder / "notes.txt").write_text("x")
    (folder / "sub").mkdir()
    files = discover(tmp_path, "transactions")
    assert [f.path.name for f in files] == ["a.CSV", "b.csv"]
    assert files[1].sha256 == sha256_file(folder / "b.csv")
    assert files[1].size_bytes == (folder / "b.csv").stat().st_size
    assert discover(tmp_path, "projects") == []  # missing folder


def test_archive_name_carries_date_and_checksum(tmp_path: Path) -> None:
    f = LandingFile("brokers", tmp_path / "brokers" / "x.csv", "ab" * 32, 10)
    path = archive_path(tmp_path, f)
    assert path.parent == tmp_path / "_archive" / "brokers"
    assert path.name.endswith("__abababababab__x.csv")
    assert archive_path(tmp_path, f, duplicate=True).parent.name == "duplicates"


def test_move_atomic_same_filesystem(tmp_path: Path) -> None:
    src = tmp_path / "in.csv"
    src.write_text("data")
    dest = move_atomic(src, tmp_path / "out" / "in.csv")
    assert dest.read_text() == "data" and not src.exists()


def test_move_atomic_across_filesystems(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    src = tmp_path / "in.csv"
    src.write_text("data")
    real_replace = os.replace
    calls: list[tuple[str, str]] = []

    def replace(a: str | Path, b: str | Path) -> None:
        calls.append((str(a), str(b)))
        if len(calls) == 1:  # the direct rename crosses devices
            raise OSError(errno.EXDEV, "cross-device link")
        real_replace(a, b)

    monkeypatch.setattr(dld_landing.os, "replace", replace)
    dest = move_atomic(src, tmp_path / "archive" / "in.csv")
    assert dest.read_text() == "data" and not src.exists()
    assert calls[1][0].endswith("in.csv.part")  # copied beside the target, then renamed
    assert not (tmp_path / "archive" / "in.csv.part").exists()


def test_move_atomic_reraises_other_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def replace(a: str | Path, b: str | Path) -> None:
        raise OSError(errno.EACCES, "denied")

    monkeypatch.setattr(dld_landing.os, "replace", replace)
    src = tmp_path / "in.csv"
    src.write_text("x")
    with pytest.raises(OSError, match="denied"):
        move_atomic(src, tmp_path / "a" / "in.csv")
    assert src.exists()


def test_combine_codes() -> None:
    assert combine([]) == ReturnCode.NO_NEW_DATA
    assert combine([ReturnCode.NO_NEW_DATA]) == ReturnCode.NO_NEW_DATA
    assert combine([ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA]) == ReturnCode.SUCCESS
    assert (
        combine([ReturnCode.SUCCESS, ReturnCode.SUCCESS_WITH_QUARANTINE])
        == ReturnCode.SUCCESS_WITH_QUARANTINE
    )
    assert (
        combine([ReturnCode.SUCCESS_WITH_QUARANTINE, ReturnCode.QUALITY_THRESHOLD_BREACHED])
        == ReturnCode.QUALITY_THRESHOLD_BREACHED
    )


def test_landing_root_resolution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(dld_landing.ROOT_ENV, raising=False)
    assert dld_landing.landing_root(repo=tmp_path) == tmp_path / "data" / "landing" / "dld"
    monkeypatch.setenv(dld_landing.ROOT_ENV, str(tmp_path / "env"))
    assert dld_landing.landing_root() == tmp_path / "env"
    assert dld_landing.landing_root(tmp_path / "explicit") == tmp_path / "explicit"
