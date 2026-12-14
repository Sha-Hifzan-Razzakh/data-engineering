"""The v2 config accepts HTTP and bulk-file sources and still accepts P1's Postgres source."""

from __future__ import annotations

from datetime import timedelta

import pytest

from de_core.config import parse_config
from de_core.errors import ConfigError
from tests.de_core.p1 import P1_ENTITIES, load_p1
from tests.de_core.pipeline.helpers import CFPB_PIPELINE, load_cfpb


def test_config_model_accepts_the_cfpb_yaml() -> None:
    cfg = load_cfpb().config
    assert cfg.source.type == "http_json"
    assert cfg.source.schema_name is None
    entity = cfg.entity("complaint")
    assert entity.http is not None and entity.bulk is not None
    # source.http defaults merged with the entity's endpoint settings
    assert entity.http.base_url == "https://www.consumerfinance.gov"
    assert entity.http.endpoint == "/data-research/consumer-complaints/search/api/v1/"
    assert entity.http.rate_limit is not None and entity.http.rate_limit.per_second == 2
    assert entity.http.headers["User-Agent"].startswith("e1-bank")
    assert entity.http.date_slicing is not None
    assert entity.http.date_slicing.rolling_days == 30
    assert entity.http.date_slicing.overlap == timedelta(days=1)
    assert entity.http.field_map["timely_response"] == "timely"
    assert entity.bulk.url is not None and entity.bulk.url.endswith("complaints.csv.zip")
    assert entity.bulk.member == "complaints.csv"
    assert [c.id for c in entity.entity.checks] == ["C02"]
    assert [g.table for g in cfg.gold] == ["gold.fact_complaint", "gold.agg_complaint_month"]


def test_config_model_still_accepts_p1() -> None:
    cfg = load_p1().config
    assert cfg.source.type == "postgres"
    assert cfg.source.schema_name == "src"
    assert [e.name for e in cfg.entities] == P1_ENTITIES
    assert all(cfg.resolve(e).http is None for e in cfg.entities)


def _yaml(source: str) -> str:
    return (
        "version: 2\n"
        "pipeline: {id: t, owner: me}\n"
        f"source: {source}\n"
        "defaults: {load_type: full}\n"
        "entities:\n"
        "  - name: e\n    source_table: e\n    bronze: bronze.e\n    primary_key: [id]\n"
        "    columns: [{source: id, target: id, type: bigint}]\n"
    )


def test_postgres_source_needs_connection_and_schema() -> None:
    with pytest.raises(ConfigError, match=r"source: .*postgres source needs connection, schema"):
        parse_config(_yaml("{type: postgres}"))


def test_http_source_needs_base_url() -> None:
    with pytest.raises(ConfigError, match=r"http_json source needs http\.base_url"):
        parse_config(_yaml("{type: http_json}"))


def test_auth_kind_names_missing_secret() -> None:
    text = _yaml("{type: http_json, http: {base_url: 'https://x', auth: {kind: api_key}}}")
    with pytest.raises(ConfigError, match=r"source\.http\.auth: .*needs value"):
        parse_config(text)


def test_cursor_pagination_needs_next_path() -> None:
    text = _yaml("{type: http_json, http: {base_url: 'https://x', pagination: {strategy: cursor}}}")
    with pytest.raises(ConfigError, match="cursor pagination needs next_path"):
        parse_config(text)


def test_entity_overrides_merge_params() -> None:
    text = _yaml(
        "{type: http_json, http: {base_url: 'https://x', params: {a: 1, b: 2}, timeout: 5}}"
    ).replace(
        "    columns:",
        "    http: {endpoint: /e, params: {b: 3, c: x}}\n    columns:",
    )
    entity = parse_config(text).config.entity("e")
    assert entity.http is not None
    assert entity.http.params == {"a": 1, "b": 3, "c": "x"}
    assert entity.http.timeout == 5
    assert entity.http.endpoint == "/e"


def test_cfpb_yaml_file_exists() -> None:
    assert CFPB_PIPELINE.exists()
