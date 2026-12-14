"""Salt generation, providers and rotation plans."""

from __future__ import annotations

import pytest

from e1.governance.salt import (
    ENV_SALT,
    EnvSaltProvider,
    Salt,
    choose_provider,
    new_salt,
    rotation_plan,
)


def test_new_salt_is_64_hex_and_redacted() -> None:
    s = new_salt()
    assert len(s.value) == 64
    assert s.value not in repr(s) and s.value not in str(s)


def test_salt_rejects_non_hex() -> None:
    with pytest.raises(ValueError):
        Salt("not a salt")


def test_env_provider_round_trip() -> None:
    env: dict[str, str] = {}
    p = EnvSaltProvider(env)
    with pytest.raises(LookupError):
        p.current()
    s = new_salt()
    p.store(s)
    assert env[ENV_SALT] == s.value
    assert p.current() == s


def test_choose_provider_falls_back_to_env_without_vault_or_sdk() -> None:
    assert isinstance(choose_provider({}), EnvSaltProvider)


def test_rotation_plan_first_use_and_next() -> None:
    s = new_salt()
    first = rotation_plan("e1_bank_dev", None, s)
    assert first.new_version == 1
    assert first.params == {"new_version": 1, "salt": s.value}
    assert s.value not in repr(first)
    assert all(s.value not in stmt for stmt in first.statements), "salt is a parameter"
    nxt = rotation_plan("e1_bank_dev", 3, new_salt())
    assert nxt.new_version == 4
    insert, switch, retire = nxt.statements
    assert insert.startswith("INSERT INTO e1_bank_dev.gov.hash_salt")
    assert "is_current = (salt_version = :new_version)" in switch
    assert "retired_at IS NULL" in retire
    assert nxt.refresh_downstream


def test_rotation_plan_rejects_bad_catalog() -> None:
    with pytest.raises(ValueError):
        rotation_plan("e1-bank; drop", 1, new_salt())
