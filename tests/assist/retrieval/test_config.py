"""ASSIST-02: configs/assist.yaml -> AssistConfig, profiles, hashes."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from de_assist.config import (
    AssistConfig,
    ConfigError,
    config_from_mapping,
    load_config,
)
from de_assist.settings import AssistSettings

REPO = Path(__file__).resolve().parents[3]
YAML = REPO / "configs" / "assist.yaml"


def _settings(profile: str) -> AssistSettings:
    return AssistSettings.from_env({"ASSIST_PROFILE": profile, "ASSIST_CONFIG": str(YAML)})


def test_default_profile_uses_openrouter_openai_and_a_qdrant_server() -> None:
    c = load_config(settings=_settings("default"))
    assert c.profile == "default"
    assert (c.llm.provider, c.llm.model) == ("openrouter", "z-ai/glm-5.3")
    assert c.llm.resolved_base_url == "https://openrouter.ai/api/v1"
    assert c.llm.resolved_key_env == "OPENROUTER_API_KEY"
    assert c.planner_model is c.llm
    e = c.embedding
    assert (e.provider, e.model, e.dimensions) == ("openai", "text-embedding-3-small", 1536)
    assert e.resolved_key_env == "OPENAI_API_KEY"
    assert c.qdrant.location == "server"
    assert c.chunking.tokenizer == "tiktoken"


def test_offline_profile_uses_fakes_and_local_qdrant() -> None:
    c = load_config(settings=_settings("offline"))
    assert (c.llm.provider, c.embedding.provider, c.qdrant.location) == ("fake", "fake", "memory")
    assert c.chunking.tokenizer == "words"


def test_shared_sections_have_their_defaults() -> None:
    c = load_config(settings=_settings("offline"))
    r = c.retrieval
    assert (r.strategy, r.route_identifiers, r.fusion, r.top_k) == ("hybrid", True, "rrf", 8)
    assert r.candidate_k >= r.top_k
    assert c.reranker.enabled is False
    assert (c.answer.prompt_rows, c.answer.store_rows, c.answer.strict_citations) == (50, 500, True)
    assert c.planner.max_steps == 6
    assert c.analytics.allow_recipe_runs is True
    kinds = {g.source_kind for g in c.corpus.include}
    assert kinds == {"guide", "runbook", "spec", "contract", "dag"}


def test_yaml_matches_the_built_in_profiles(tmp_path: Path) -> None:
    """The file documents the defaults: without it the same config comes out."""
    for profile in ("default", "offline"):
        from_file = load_config(settings=_settings(profile))
        built_in = load_config(tmp_path / "missing.yaml", settings=_settings(profile))
        assert from_file.config_hash() == built_in.config_hash(), profile


def test_profile_from_settings_and_unknown_profile() -> None:
    assert load_config(YAML, settings=_settings("offline")).profile == "offline"
    assert load_config(YAML, profile="default", settings=_settings("offline")).profile == "default"
    with pytest.raises(ConfigError, match="profile"):
        load_config(YAML, profile="cloud", settings=_settings("offline"))
    with pytest.raises(ConfigError, match="no profile"):
        config_from_mapping({"base": {}, "profiles": {}}, "offline")


def test_invalid_values_are_refused() -> None:
    data = yaml.safe_load(YAML.read_text())
    data["base"]["retrieval"]["strategy"] = "magic"
    with pytest.raises(ConfigError, match="strategy"):
        config_from_mapping(data, "offline")
    data = yaml.safe_load(YAML.read_text())
    data["base"]["chunking"]["overlap"] = 900
    with pytest.raises(ConfigError, match="overlap"):
        config_from_mapping(data, "offline")


def test_config_hash_is_stable_and_tracks_changes() -> None:
    a = load_config(settings=_settings("offline"))
    b = load_config(settings=_settings("offline"))
    assert a.config_hash() == b.config_hash()
    assert len(a.config_hash()) == 64
    assert load_config(settings=_settings("default")).config_hash() != a.config_hash()
    changed = a.model_copy(update={"retrieval": a.retrieval.model_copy(update={"top_k": 5})})
    assert changed.config_hash() != a.config_hash()


def test_config_hash_holds_no_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    c = load_config(settings=_settings("default"))
    before = c.config_hash()
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-secret-value")
    after = load_config(settings=_settings("default"))
    assert after.config_hash() == before
    assert "sk-secret-value" not in after.model_dump_json()


def test_query_time_settings_keep_the_collection() -> None:
    """Only what changes stored vectors names the collection."""
    a = AssistConfig()
    b = a.model_copy(update={"retrieval": a.retrieval.model_copy(update={"top_k": 3})})
    assert a.collection_name == b.collection_name
    c = a.model_copy(update={"chunking": a.chunking.model_copy(update={"chunk_size": 300})})
    assert c.collection_name != a.collection_name
    assert a.collection_name.startswith("assist__hash_bow_256__256__")
    assert len(a.collection_name) <= 64
