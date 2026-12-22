"""Where the Inspector finds its database: INSPECT_DSN, then E1BANK_DSN, then E1_DSN (V4)."""

from __future__ import annotations

import pytest

from de_core.inspect.settings import Settings, dsn_from_env


def test_inspect_dsn_wins() -> None:
    env = {"INSPECT_DSN": "postgresql://inspect", "E1BANK_DSN": "postgresql://bank"}
    assert Settings.from_env(env).dsn == "postgresql://inspect"


def test_falls_back_to_e1bank_dsn() -> None:
    # The DSN every other tool reads, so one exported variable is enough.
    assert Settings.from_env({"E1BANK_DSN": "postgresql://bank"}).dsn == "postgresql://bank"
    both = {"E1BANK_DSN": "postgresql://bank", "E1_DSN": "postgresql://old"}
    assert Settings.from_env(both).dsn == "postgresql://bank"


def test_empty_values_are_skipped() -> None:
    assert Settings.from_env({"INSPECT_DSN": "", "E1BANK_DSN": "postgresql://bank"}).dsn == (
        "postgresql://bank"
    )
    assert Settings.from_env({}).dsn is None
    assert dsn_from_env({"INSPECT_DSN": "", "E1BANK_DSN": ""}) is None


def test_e1_dsn_is_a_deprecated_alias() -> None:
    with pytest.warns(DeprecationWarning, match="E1_DSN is deprecated"):
        assert Settings.from_env({"E1_DSN": "postgresql://old"}).dsn == "postgresql://old"
