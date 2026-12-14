from __future__ import annotations

from datetime import timedelta

import pytest
import yaml

from de_core.config import config_hash, parse_config
from de_core.errors import ConfigError
from tests.de_core.p1 import P1_ENTITIES, P1_PIPELINE, load_p1


def _p1_raw() -> dict:
    return yaml.safe_load(P1_PIPELINE.read_text())


def _parse(raw: dict) -> object:
    return parse_config(yaml.safe_dump(raw), env={"E1BANK_DSN": "postgresql://u@h/db"})


def test_p1_pipeline_loads_with_all_entities() -> None:
    loaded = load_p1()
    cfg = loaded.config
    assert [e.name for e in cfg.entities] == P1_ENTITIES
    assert cfg.source.connection == "postgresql://user@localhost/e1bank"
    assert cfg.source.schema_name == "src"
    assert len(loaded.config_hash) == 64


def test_defaults_merge_into_entities() -> None:
    cfg = load_p1().config
    trans = cfg.entity("transaction")
    assert trans.load_type == "watermark"
    assert trans.watermark is not None and trans.watermark.column == "updated_at"
    assert trans.watermark.overlap == timedelta(minutes=5)
    assert trans.quarantine.threshold == 0.01
    assert "trans_id" not in trans.hash_columns and "amount_czk" in trans.hash_columns
    district = cfg.entity("district")
    assert district.load_type == "full" and district.watermark is None
    assert district.quarantine_table == "quarantine.district"


def test_invalid_yaml_rejected_with_field_named() -> None:
    raw = _p1_raw()
    del raw["entities"][0]["columns"][2]["target"]
    with pytest.raises(ConfigError, match=r"entities\.0\.columns\.2\.target: Field required"):
        _parse(raw)


def test_unknown_key_rejected_with_field_named() -> None:
    raw = _p1_raw()
    raw["entities"][1]["primary_keys"] = ["account_id"]
    with pytest.raises(ConfigError, match=r"entities\.1\.primary_keys"):
        _parse(raw)


def test_unsafe_type_rejected() -> None:
    raw = _p1_raw()
    raw["entities"][0]["columns"][0]["type"] = "bigint; DROP TABLE x"
    with pytest.raises(ConfigError, match=r"entities\.0\.columns\.0\.type"):
        _parse(raw)


def test_unmapped_primary_key_rejected() -> None:
    raw = _p1_raw()
    raw["entities"][2]["primary_key"] = ["client_no"]
    with pytest.raises(ConfigError, match="primary key columns not mapped: client_no"):
        _parse(raw)


def test_watermark_load_without_watermark_rejected() -> None:
    raw = _p1_raw()
    del raw["defaults"]["watermark"]
    with pytest.raises(ConfigError, match="loads by watermark but has none"):
        _parse(raw)


def test_on_missing_requires_references() -> None:
    raw = _p1_raw()
    del raw["entities"][0]["columns"][1]["references"]
    with pytest.raises(ConfigError, match="on_missing needs references"):
        _parse(raw)


def test_missing_env_var_raises_unless_allowed() -> None:
    text = P1_PIPELINE.read_text()
    with pytest.raises(ConfigError, match="E1BANK_DSN is not set"):
        parse_config(text, env={})
    loaded = parse_config(text, env={}, require_env=False)
    assert loaded.config.source.connection == "${E1BANK_DSN}"


def test_env_default_syntax() -> None:
    raw = _p1_raw()
    raw["source"]["connection"] = "${MISSING_DSN:-postgresql://fallback/db}"
    loaded = parse_config(yaml.safe_dump(raw), env={})
    assert loaded.config.source.connection == "postgresql://fallback/db"


def test_config_hash_ignores_secrets_and_key_order() -> None:
    a = parse_config(P1_PIPELINE.read_text(), env={"E1BANK_DSN": "postgresql://a@h/db"})
    b = parse_config(P1_PIPELINE.read_text(), env={"E1BANK_DSN": "postgresql://b@h/db"})
    assert a.config_hash == b.config_hash
    assert config_hash({"x": 1, "y": [1, 2]}) == config_hash({"y": [1, 2], "x": 1})
    assert config_hash({"x": 1}) != config_hash({"x": 2})


def test_not_a_mapping_rejected() -> None:
    with pytest.raises(ConfigError, match="must be a YAML mapping"):
        parse_config("- just\n- a list\n", env={})
