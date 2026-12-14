"""Inspector units that need no database: counts, masking, settings, freshness, configs."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from de_core.inspect import configs, counts, db, freshness, runs
from de_core.inspect.errors import BadRequest
from de_core.inspect.pii import MASK, mask_rows
from de_core.inspect.settings import Settings, default_repo_root


@pytest.mark.parametrize(
    ("reltuples", "estimated"),
    [(None, False), (-1.0, False), (0.0, False), (100_000.0, False), (100_001.0, True)],
)
def test_estimate_only_above_100k(reltuples: float | None, estimated: bool) -> None:
    assert counts.use_estimate(reltuples) is estimated


def test_mask_rows() -> None:
    rows = [{"id": 1, "account": "123", "note": None, "payload": {"account": "9", "x": [1]}}]
    masked = mask_rows(rows, {"account", "note"}, show_pii=False)
    assert masked == [
        {"id": 1, "account": MASK, "note": None, "payload": {"account": MASK, "x": [1]}}
    ]
    assert mask_rows(rows, {"account"}, show_pii=True) == rows


def test_settings_from_env() -> None:
    s = Settings.from_env({"E1BANK_DSN": "postgresql://e1", "INSPECT_SHOW_PII": "TRUE"})
    assert s.dsn == "postgresql://e1" and s.show_pii is True and s.api_key is None
    s = Settings.from_env(
        {
            "INSPECT_DSN": "postgresql://inspect",
            "E1BANK_DSN": "postgresql://e1",
            "INSPECT_API_KEY": "k",
            "INSPECT_REPO_ROOT": "/tmp",
            "INSPECT_CORS_ORIGINS": "http://localhost:5173, http://x",
        }
    )
    assert s.dsn == "postgresql://inspect" and s.api_key == "k" and s.show_pii is False
    assert s.repo_root == Path("/tmp").resolve()
    assert s.cors_origins == ("http://localhost:5173", "http://x")
    assert Settings.from_env({}).repo_root == default_repo_root()


def test_freshness_rules() -> None:
    now = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    assert freshness.age_minutes(now - timedelta(minutes=30, seconds=59), now) == 30
    assert freshness.age_minutes(None, now) is None
    assert freshness.is_stale(30, 15) is True
    assert freshness.is_stale(10, 15) is False
    assert freshness.is_stale(10, None) is None  # no freshness_max: unknown, not "fresh"


def test_config_files_found_by_pipeline_id() -> None:
    files = configs.pipeline_files(default_repo_root())
    assert {"e1_p1_core_banking", "e1_p2_cfpb", "e1_p2_dld", "e1_p2_fdic"} <= set(files)
    p1 = files["e1_p1_core_banking"]
    assert p1.path.endswith("P1-core-banking-batch/pipeline.yaml")
    assert p1.observability is not None and p1.observability["freshness_max_minutes"] == 15
    assert configs.freshness_minutes(p1, "transaction") == 15
    assert configs.freshness_minutes(None, "transaction") is None
    assert configs.minutes(timedelta(seconds=90)) == 1.5


def test_json_helpers() -> None:
    assert db.jsonable(Decimal("1.50")) == "1.50"
    assert db.jsonable(date(2021, 1, 2)) == "2021-01-02"
    assert db.jsonable({"a": [Decimal(1)]}) == {"a": ["1"]}
    assert db.iso(datetime(2026, 1, 1, tzinfo=UTC)) == "2026-01-01T00:00:00+00:00"
    assert db.duration_ms(None, datetime.now(UTC)) is None
    with pytest.raises(BadRequest):
        db.page_bounds(1, 0)


def test_run_filter_dates() -> None:
    f = runs.RunFilters(date_from=date(2026, 12, 1), date_to=date(2026, 12, 1))
    lo, hi = f.bounds()
    assert lo == datetime(2026, 12, 1, tzinfo=UTC) and hi == datetime(2026, 12, 2, tzinfo=UTC)
    with pytest.raises(BadRequest):
        runs.RunFilters(date_from=date(2026, 12, 2), date_to=date(2026, 11, 1)).validate()
