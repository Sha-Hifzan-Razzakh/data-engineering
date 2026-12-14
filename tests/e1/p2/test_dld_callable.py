"""DLD pipeline config, DAG wiring and the optional Dubai Pulse API path."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from de_core.errors import ConfigError
from e1.orchestration.dag_spec import load_dag_spec
from e1.p2 import dld
from e1.p2.common import load_pipeline, pipeline_path
from e1.p2.dld_landing import DATASETS, dataset_spec

REPO = Path(__file__).resolve().parents[3]


def test_pipeline_has_an_entity_per_dataset() -> None:
    assert pipeline_path("dld").exists()
    cfg = load_pipeline("dld").config
    assert {e.name for e in cfg.entities} == {spec.entity for spec in DATASETS.values()}
    assert [g.table for g in cfg.gold] == [
        "gold.fact_property_transaction",
        "gold.agg_dubai_mortgage_month",
        "silver.dld_developer",
    ]
    for gold in cfg.gold:
        assert gold.ddl and (REPO / gold.ddl).exists()
        assert gold.build and (REPO / gold.build).exists()
    tx = cfg.entity("transaction")
    assert tx.bulk is not None and tx.bulk.encoding == "utf-8-sig"
    assert {c.id for c in tx.entity.checks} >= {"L01", "L03", "L04"}


def test_hash_keyed_entities_read_the_derived_key() -> None:
    cfg = load_pipeline("dld").config
    assert dld._uses_derived_key(cfg.entity("transaction"), "transaction_id")
    assert dld._uses_derived_key(cfg.entity("broker"), "broker_key")
    assert not dld._uses_derived_key(cfg.entity("project"), "project_number")


def test_dag_uses_the_real_callables() -> None:
    spec = load_dag_spec(REPO / "airflow" / "config" / "dags" / "e1_dld_daily.yaml")
    callables = {t.task_id: t.callable for t in spec.tasks}
    assert callables == {"load": "e1.p2.dld.load_dataset", "build_gold": "e1.p2.dld.build_gold"}
    load = next(t for t in spec.tasks if t.task_id == "load")
    assert load.expand is not None and set(load.expand.values) == set(DATASETS)
    assert load.short_circuit_on_return_code == [3]
    assert spec.max_active_runs == 1


def test_api_mode_needs_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DUBAI_PULSE_CLIENT_ID", raising=False)
    monkeypatch.delenv("DUBAI_PULSE_CLIENT_SECRET", raising=False)
    entity = load_pipeline("dld").config.entity("transaction")
    with pytest.raises(ConfigError, match="DUBAI_PULSE_CLIENT_ID"):
        dld.api_source(entity, dataset_spec("transactions"), window=None)


def test_api_source_adds_the_record_step(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DUBAI_PULSE_CLIENT_ID", "id")
    monkeypatch.setenv("DUBAI_PULSE_CLIENT_SECRET", "secret")

    def handler(request: httpx.Request) -> httpx.Response:
        if "accesstoken" in str(request.url):
            return httpx.Response(200, json={"access_token": "t", "expires_in": 3600})
        if request.url.params.get("offset", "0") != "0":
            return httpx.Response(200, json={"results": []})
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "transaction_id": "API-1",
                        "instance_date": "01-03-2024",
                        "reg_type_en": "Off-Plan Properties",
                    }
                ]
            },
        )

    entity = load_pipeline("dld").config.entity("transaction")
    window = (datetime(2024, 3, 1, tzinfo=UTC), datetime(2024, 3, 2, tzinfo=UTC))
    source = dld.api_source(
        entity,
        dataset_spec("transactions"),
        window=window,
        transport=httpx.MockTransport(handler),
        sleep=lambda _: None,
    )
    records = list(source.read())
    assert records[0]["dld_key"] == "API-1"
    assert records[0]["instance_date_iso"] == "2024-03-01"
    assert records[0]["is_off_plan"] == "true"
