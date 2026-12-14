"""DLD end to end on Postgres: landing files -> bronze -> silver -> gold, offline."""

from __future__ import annotations

import csv
import io
import logging
import shutil
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.state.migrate import upgrade
from e1.p2 import dld
from e1.p2.common import load_pipeline

pytestmark = pytest.mark.db

FIXTURES = Path(__file__).parent / "fixtures" / "dld"


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        yield c


def drop(root: Path, dataset: str, fixture: str, name: str | None = None) -> Path:
    folder = root / dataset
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / (name or fixture)
    shutil.copy(FIXTURES / fixture, target)
    return target


def write_csv(root: Path, dataset: str, name: str, rows: list[dict[str, str]]) -> Path:
    """A landing file shaped like the fixture of ``dataset`` (same header, BOM, UTF-8)."""
    fixture = {"transactions": "transactions_2024_01.csv", "brokers": "brokers.csv"}[dataset]
    with (FIXTURES / fixture).open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        header = list(reader.fieldnames or [])
        base = next(reader)
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=header, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({**base, **row})
    folder = root / dataset
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(buffer.getvalue(), encoding="utf-8-sig")
    return path


def rows(conn: psycopg.Connection, query: str, *params: Any) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(query, params).fetchall()


def load(conn: psycopg.Connection, dataset: str, root: Path) -> list[dld.FileRun]:
    return dld.load_files(conn, load_pipeline("dld"), dataset, root=root)


def test_dropped_file_loads_archives_and_never_reloads(
    conn: psycopg.Connection, tmp_path: Path
) -> None:
    drop(tmp_path, "transactions", "transactions_2024_01.csv")
    runs = load(conn, "transactions", tmp_path)
    assert len(runs) == 1
    run = runs[0]
    assert run.return_code == ReturnCode.SUCCESS
    assert run.landed == 6 and run.silver is not None and run.silver.merged == 6
    assert not (tmp_path / "transactions" / "transactions_2024_01.csv").exists()
    assert run.archived_to is not None and run.archived_to.exists()
    assert run.archived_to.parent == tmp_path / "_archive" / "transactions"

    silver = {
        r["transaction_id"]: r for r in rows(conn, "SELECT * FROM silver.property_transaction")
    }
    assert len(silver) == 6
    t1 = silver["1-11-2024-1001"]
    assert t1["instance_date"].isoformat() == "2024-01-05"  # DD-MM-YYYY parsed
    assert t1["transaction_group"] == "Mortgages" and t1["is_hash_key"] is False
    assert t1["area_name"] == "Business Bay" and t1["area_name_ar"] == "الخليج التجاري"
    assert t1["amount_aed"] == Decimal("1200000.00") and t1["size_sqm"] == Decimal("100.00")
    assert t1["has_parking"] is True and t1["project_number"] == 1001
    assert silver["1-11-2024-1002"]["is_off_plan"] is True
    assert silver["1-11-2024-1004"]["has_parking"] is False

    registry = rows(conn, "SELECT * FROM ctl.landing_file")
    assert len(registry) == 1
    assert registry[0]["status"] == "loaded" and registry[0]["rows_landed"] == 6
    assert registry[0]["run_id"] == run.run_id and registry[0]["return_code"] == 0
    recon = dict(
        conn.execute(
            "SELECT layer, row_count FROM ctl.reconciliation WHERE run_id = %s", (run.run_id,)
        ).fetchall()
    )
    assert recon == {"file": 6, "bronze": 6, "silver": 6, "quarantine": 0}

    # Nothing new: no run at all.
    assert load(conn, "transactions", tmp_path) == []
    # The same file dropped again under another name is archived as a duplicate, not loaded.
    drop(tmp_path, "transactions", "transactions_2024_01.csv", "copy_of_january.csv")
    assert load(conn, "transactions", tmp_path) == []
    assert not (tmp_path / "transactions" / "copy_of_january.csv").exists()
    duplicates = list((tmp_path / "_archive" / "transactions" / "duplicates").iterdir())
    assert len(duplicates) == 1 and duplicates[0].name.endswith("copy_of_january.csv")
    bronze = conn.execute("SELECT count(*) FROM bronze.dld__transaction").fetchone()
    assert bronze == (6,)
    runs_logged = conn.execute(
        "SELECT count(*) FROM ctl.run WHERE pipeline_id = 'e1_p2_dld'"
    ).fetchone()
    assert runs_logged == (1,)


def test_failed_file_stays_for_retry(
    conn: psycopg.Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = drop(tmp_path, "brokers", "brokers.csv")

    def boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("database went away")

    monkeypatch.setattr(dld, "load_silver", boom)
    with pytest.raises(RuntimeError, match="went away"):
        load(conn, "brokers", tmp_path)
    assert path.exists()  # not archived
    status = conn.execute("SELECT status, error FROM ctl.landing_file").fetchone()
    assert status is not None and status[0] == "failed" and "went away" in status[1]
    failed_run = conn.execute(
        "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
    ).fetchone()
    assert failed_run == ("failed", 4)

    monkeypatch.undo()
    runs = load(conn, "brokers", tmp_path)  # retried, now loads
    assert len(runs) == 1 and runs[0].return_code == ReturnCode.SUCCESS
    assert conn.execute("SELECT status FROM ctl.landing_file").fetchone() == ("loaded",)


def test_quarantine_l01_and_dedup_l02(conn: psycopg.Connection, tmp_path: Path) -> None:
    write_csv(
        tmp_path,
        "transactions",
        "bad.csv",
        [
            {"transaction_id": "Q-1", "actual_worth": "0"},  # L01: amount not above zero
            {"transaction_id": "Q-2", "procedure_area": "0"},  # L01: size not above zero
            {"transaction_id": "Q-3", "instance_date": "31-02-2024"},  # not a date
            {"transaction_id": "OK-1", "actual_worth": "1000000"},
            {"transaction_id": "OK-1", "actual_worth": "1000000"},  # L02: duplicate key
        ],
    )
    runs = load(conn, "transactions", tmp_path)
    run = runs[0]
    assert run.silver is not None
    assert run.silver.quarantined == 3 and run.silver.duplicates == 1 and run.silver.merged == 1
    # 3 of 5 rows quarantined is above the 1% threshold: the gate code
    assert run.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED
    quarantined = {
        r["transaction_id"]: r["rule_id"]
        for r in rows(conn, "SELECT transaction_id, rule_id FROM quarantine.property_transaction")
    }
    assert quarantined["Q-1"] == "L01" and quarantined["Q-2"] == "L01"
    assert quarantined["Q-3"].endswith("instance_date.not_null")
    assert conn.execute("SELECT count(*) FROM silver.property_transaction").fetchone() == (1,)
    # loaded with code 3 is still loaded: archived and remembered
    assert conn.execute("SELECT status, return_code FROM ctl.landing_file").fetchone() == (
        "loaded",
        3,
    )


def test_hash_key_is_stable_across_reruns(conn: psycopg.Connection, tmp_path: Path) -> None:
    drop(tmp_path, "brokers", "brokers.csv")
    load(conn, "brokers", tmp_path)
    first = {
        r["broker_name"]: r
        for r in rows(
            conn,
            "SELECT broker_key, broker_name, broker_name_ar, email, "
            "is_hash_key, licence_start FROM silver.dld_broker",
        )
    }
    assert first["Sara Ahmed"]["broker_key"] == "2001" and not first["Sara Ahmed"]["is_hash_key"]
    omar = first["Omar Khan"]
    assert omar["is_hash_key"] and omar["broker_key"].startswith("h:")
    assert omar["broker_name_ar"] == "عمر خان"
    assert first["Sara Ahmed"]["email"] == "sara@gulfhomes.ae"  # lower-cased
    assert omar["licence_start"].isoformat() == "2024-06-15"

    # A later file repeats Omar (same facts) and adds a new broker: Omar keeps his key.
    write_csv(
        tmp_path,
        "brokers",
        "brokers_feb.csv",
        [
            {
                "broker_number": "",
                "broker_name_en": "Omar Khan",
                "broker_name_ar": "عمر خان",
                "real_estate_office_name_en": "Marina Realty",
                "license_start_date": "15-06-2024",
                "license_end_date": "14-06-2026",
                "phone": "+971559876543",
                "email": "omar@marinarealty.ae",
            },
            {
                "broker_number": "2003",
                "broker_name_en": "Lina Haddad",
                "broker_name_ar": "لينا حداد",
                "real_estate_office_name_en": "Gulf Homes",
            },
        ],
    )
    runs = load(conn, "brokers", tmp_path)
    assert runs[0].silver is not None and runs[0].silver.merged == 1  # Omar unchanged: skipped
    keys = {
        r["broker_name"]: r["broker_key"]
        for r in rows(conn, "SELECT broker_key, broker_name FROM silver.dld_broker")
    }
    assert keys == {"Sara Ahmed": "2001", "Omar Khan": omar["broker_key"], "Lina Haddad": "2003"}


def test_gold_mortgage_aggregate_and_developers(conn: psycopg.Connection, tmp_path: Path) -> None:
    drop(tmp_path, "transactions", "transactions_2024_01.csv")
    drop(tmp_path, "projects", "projects.csv")
    loaded = load_pipeline("dld")
    dld.load_files(conn, loaded, "projects", root=tmp_path)
    dld.load_files(conn, loaded, "transactions", root=tmp_path)
    from de_core.pipeline import build_gold

    _, code = build_gold(conn, loaded)
    assert code == ReturnCode.SUCCESS

    agg = {
        (r["area_name"], r["month_start"].isoformat()): r
        for r in rows(conn, "SELECT * FROM gold.agg_dubai_mortgage_month")
    }
    assert set(agg) == {
        ("Business Bay", "2024-01-01"),
        ("Marsa Dubai", "2024-01-01"),
        ("Marsa Dubai", "2024-02-01"),
    }
    bb = agg[("Business Bay", "2024-01-01")]
    assert bb["mortgage_count"] == 2 and bb["mortgage_value_aed"] == Decimal("2000000.00")
    assert bb["avg_mortgage_value_aed"] == Decimal("1000000.00")
    assert bb["sales_count"] == 1 and bb["mortgage_to_sales_ratio"] == Decimal("2.0000")
    jan = agg[("Marsa Dubai", "2024-01-01")]
    assert jan["mortgage_count"] == 0 and jan["mortgage_value_aed"] == Decimal("0.00")
    assert jan["avg_mortgage_value_aed"] is None and jan["mortgage_to_sales_ratio"] == 0
    feb = agg[("Marsa Dubai", "2024-02-01")]
    assert feb["mortgage_count"] == 1 and feb["sales_count"] == 0
    assert feb["mortgage_to_sales_ratio"] is None  # no sales that month

    fact = {
        r["transaction_id"]: r for r in rows(conn, "SELECT * FROM gold.fact_property_transaction")
    }
    assert len(fact) == 6
    t1 = fact["1-11-2024-1001"]
    assert t1["instance_date_sk"] == 20240105 and t1["developer_number"] == 501
    assert t1["developer_sk"] == -1  # until P5 resolves it
    assert t1["amount_usd"] == Decimal("326752.89")  # 1,200,000 / 3.6725
    assert t1["aed_per_sqm"] == Decimal("12000.00")
    gift = next(r for r in fact.values() if r["transaction_group"] == "Gifts")
    assert gift["is_hash_key"] and gift["transaction_id"].startswith("h:")

    developers = {
        r["developer_number"]: r for r in rows(conn, "SELECT * FROM silver.dld_developer")
    }
    alpha = developers[501]
    assert alpha["developer_name"] == "Alpha Developers LLC"  # latest adopted project's name
    assert alpha["project_count"] == 2 and alpha["first_project_date"].isoformat() == "2020-03-01"
    assert developers[502]["developer_name"] == "شركة بيتا للتطوير العقاري"
    project = rows(conn, "SELECT * FROM silver.dld_project WHERE project_number = 1001")[0]
    assert project["project_value_aed"] == Decimal("450000000.00")
    assert project["completed_pct"] == Decimal("100.00")
    assert project["adoption_date"].isoformat() == "2020-02-15"

    # A correction moves mortgage 1-11-2024-1003 from January to February: both months recompute.
    write_csv(
        tmp_path,
        "transactions",
        "correction.csv",
        [
            {
                "transaction_id": "1-11-2024-1003",
                "trans_group_en": "Mortgages",
                "trans_group_id": "2",
                "instance_date": "02-02-2024",
                "actual_worth": "800000",
                "procedure_area": "50",
                "meter_sale_price": "16000",
            }
        ],
    )
    dld.load_files(conn, loaded, "transactions", root=tmp_path)
    _, code = build_gold(conn, loaded)
    assert code == ReturnCode.SUCCESS
    agg = {
        (r["area_name"], r["month_start"].isoformat()): r
        for r in rows(conn, "SELECT * FROM gold.agg_dubai_mortgage_month")
    }
    assert agg[("Business Bay", "2024-01-01")]["mortgage_count"] == 1
    assert agg[("Business Bay", "2024-01-01")]["mortgage_value_aed"] == Decimal("1200000.00")
    assert agg[("Business Bay", "2024-02-01")]["mortgage_count"] == 1
    assert agg[("Business Bay", "2024-02-01")]["sales_count"] == 0

    # No changes since the last gold run: nothing to do.
    assert build_gold(conn, loaded)[1] == ReturnCode.NO_NEW_DATA


def test_callables_end_to_end(
    conn: psycopg.Connection, pg_dsn: str, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)  # production log level: no reserved-key clashes in extras
    assert dld.sense_landing(root=str(tmp_path), dsn=pg_dsn) == ReturnCode.NO_NEW_DATA
    drop(tmp_path, "projects", "projects.csv")
    assert dld.sense_landing(root=str(tmp_path), dsn=pg_dsn) == ReturnCode.SUCCESS
    assert dld.load_dataset("projects", root=str(tmp_path), dsn=pg_dsn) == ReturnCode.SUCCESS
    assert dld.load_dataset("brokers", root=str(tmp_path), dsn=pg_dsn) == ReturnCode.NO_NEW_DATA
    assert dld.build_gold(dsn=pg_dsn) == ReturnCode.SUCCESS
    assert conn.execute("SELECT count(*) FROM silver.dld_developer").fetchone() == (2,)
    assert dld.sense_landing(root=str(tmp_path), dsn=pg_dsn) == ReturnCode.NO_NEW_DATA
