"""Databricks bundle variables resolve for every target, or say how to pass them (V7)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
BUNDLES = ["spark/e1_p3/databricks.yml", "spark/e1_p6/databricks.yml"]
#: Catalogs infra/terraform creates: databricks_catalog "e1_bank_${var.env}" for dev and prod.
TERRAFORM_CATALOGS = {f"e1_bank_{p.stem}" for p in (ROOT / "infra/terraform/envs").glob("*.tfvars")}
#: Values only known after `terraform apply`; the bundle must document them as required.
REQUIRED_AT_DEPLOY = {"source_root"}


def _bundle(path: str) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / path).read_text())
    return data


@pytest.mark.parametrize("path", BUNDLES)
def test_every_used_variable_resolves_per_target(path: str) -> None:
    bundle = _bundle(path)
    declared: dict[str, Any] = bundle["variables"]
    used = set(re.findall(r"\$\{var\.([a-z_]+)\}", (ROOT / path).read_text()))
    assert used <= set(declared), used - set(declared)
    for target, spec in bundle["targets"].items():
        values = (spec or {}).get("variables") or {}
        for name in sorted(used):
            if name in REQUIRED_AT_DEPLOY:
                assert "default" not in declared[name]
                assert declared[name]["description"].startswith("Required."), name
                assert f"--var {name}=" in (ROOT / path).read_text(), name
                continue
            assert name in values or "default" in declared[name], f"{target}: {name}"


@pytest.mark.parametrize("path", BUNDLES)
def test_catalogs_are_terraform_catalogs(path: str) -> None:
    assert {"e1_bank_dev", "e1_bank_prod"} == TERRAFORM_CATALOGS
    bundle = _bundle(path)
    catalog = bundle["variables"]["catalog"]
    # A base default would be used by any target that forgets the catalog.
    assert "default" not in catalog or catalog["default"] in TERRAFORM_CATALOGS
    for target, spec in bundle["targets"].items():
        assert spec["variables"]["catalog"] == f"e1_bank_{target}", target
