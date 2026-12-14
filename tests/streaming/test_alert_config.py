"""alerts.yaml validation, window alignment and the alert key (no Spark, no broker)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from streaming.spark.alert_config import (
    AlertConfigError,
    alert_id,
    load_config,
    parse_config,
    window_start,
)


def _raw(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "window_minutes": 60,
        "rules": [
            {
                "id": "LARGE_DEBIT",
                "severity": "high",
                "event": "TransactionPosted",
                "params": {"threshold_aed": 5000},
            }
        ],
    }
    base.update(over)
    return base


def test_shipped_alerts_yaml_is_valid() -> None:
    config = load_config()
    assert {r.id for r in config.rules} == {
        "LARGE_DEBIT",
        "LOW_BALANCE",
        "NEGATIVE_BALANCE",
        "LOAN_IN_DEBT",
        "DEBIT_BURST",
    }
    assert config.window_minutes == 60
    assert config.unresolved_warn_hours == 24
    large = config.enabled("LARGE_DEBIT")
    assert large is not None and large.threshold_aed() == Decimal("5000")


def test_thresholds_come_from_config_not_code() -> None:
    config = parse_config(
        _raw(
            rules=[
                {
                    "id": "LARGE_DEBIT",
                    "severity": "high",
                    "event": "TransactionPosted",
                    "params": {"threshold_aed": "123.45"},
                }
            ]
        )
    )
    rule = config.enabled("LARGE_DEBIT")
    assert rule is not None and rule.threshold_aed() == Decimal("123.45")


def test_disabled_rule_is_not_enabled() -> None:
    raw = _raw()
    raw["rules"][0]["enabled"] = False
    assert parse_config(raw).enabled("LARGE_DEBIT") is None


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (
            {"rules": [{"id": "NOPE", "severity": "high", "event": "TransactionPosted"}]},
            "unknown rule",
        ),
        (
            {
                "rules": [
                    {
                        "id": "LARGE_DEBIT",
                        "severity": "urgent",
                        "event": "TransactionPosted",
                        "params": {"threshold_aed": 1},
                    }
                ]
            },
            "severity",
        ),
        (
            {
                "rules": [
                    {
                        "id": "LARGE_DEBIT",
                        "severity": "high",
                        "event": "Nope",
                        "params": {"threshold_aed": 1},
                    }
                ]
            },
            "unknown event type",
        ),
        (
            {"rules": [{"id": "LARGE_DEBIT", "severity": "high", "event": "TransactionPosted"}]},
            "threshold_aed",
        ),
        (
            {
                "rules": [
                    {
                        "id": "DEBIT_BURST",
                        "severity": "high",
                        "event": "TransactionPosted",
                        "params": {"min_debits": 1},
                    }
                ]
            },
            "min_debits",
        ),
        ({"window_minutes": 7}, "window_minutes"),
    ],
)
def test_bad_config_is_rejected_with_the_field_named(change: dict[str, Any], message: str) -> None:
    with pytest.raises(AlertConfigError, match=message):
        parse_config(_raw(**change))


def test_duplicate_rule_rejected() -> None:
    rule = {"id": "LOAN_IN_DEBT", "severity": "high", "event": "LoanStatusChanged"}
    with pytest.raises(AlertConfigError, match="duplicate"):
        parse_config(_raw(rules=[rule, rule]))


def test_window_start_aligns_to_the_hour_in_utc() -> None:
    ts = datetime(2026, 12, 12, 10, 59, 59, tzinfo=UTC)
    assert window_start(ts, 60) == datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
    dubai = timezone(timedelta(hours=4))
    assert window_start(datetime(2026, 12, 12, 14, 5, tzinfo=dubai), 60) == datetime(
        2026, 12, 12, 10, 0, tzinfo=UTC
    )
    assert window_start(datetime(2026, 12, 12, 10, 44, tzinfo=UTC), 15) == datetime(
        2026, 12, 12, 10, 30, tzinfo=UTC
    )


def test_alert_id_is_stable_and_one_per_rule_account_window() -> None:
    start = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
    first = alert_id("LARGE_DEBIT", 42, start)
    assert first == alert_id("LARGE_DEBIT", 42, start)  # stable across calls and runs
    assert len(first) == 64 and int(first, 16) >= 0
    # Same window expressed in another zone gives the same key.
    assert first == alert_id("LARGE_DEBIT", 42, start.astimezone(timezone(timedelta(hours=4))))
    assert first != alert_id("LOW_BALANCE", 42, start)
    assert first != alert_id("LARGE_DEBIT", 43, start)
    assert first != alert_id("LARGE_DEBIT", 42, start + timedelta(hours=1))
