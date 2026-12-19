"""The silver_trades task's concurrency guard, without a Spark session."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

pytest.importorskip("pyspark")

TASK = Path(__file__).resolve().parents[3] / "spark/e1_p3/src/03_silver_trades.py"


def _load_task_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("silver_trades_task", TASK)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def collect(self) -> list[dict[str, Any]]:
        return self._rows


class _FakeSpark:
    """Answers the guard's count query; records every statement."""

    def __init__(self, running: int) -> None:
        self.running = running
        self.statements: list[str] = []

    def sql(self, statement: str) -> _Result:
        self.statements.append(statement)
        return _Result([{"n": self.running}])


class _Builder:
    def __init__(self, spark: _FakeSpark) -> None:
        self._spark = spark

    def getOrCreate(self) -> _FakeSpark:
        return self._spark


def test_guard_exits_2_so_the_later_tasks_do_not_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from pyspark.sql import SparkSession

    task = _load_task_module()
    spark = _FakeSpark(running=1)
    monkeypatch.setattr(SparkSession, "builder", _Builder(spark))
    code = task.main(["--catalog", "c", "--run-id", "7"])
    assert code == 2  # non-zero: Databricks fails the task, gold_market and optimize don't run
    assert "another P3 run is active; exiting with code 2" in capsys.readouterr().out
    assert not any("ctl.p3_run AS t" in s for s in spark.statements)  # no run row opened
