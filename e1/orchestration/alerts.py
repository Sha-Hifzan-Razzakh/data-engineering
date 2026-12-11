"""Failure, skip and deadline alert hooks used by the DAG factory.

Alerts always go to the log at ERROR level. If ``E1_ALERT_WEBHOOK`` is set they are also posted
there as JSON (a Slack or Teams incoming webhook). Writing ``ctl.run`` status 4 belongs to the
engine (PR-11); the ``ctl_run_failed`` hook only logs until then.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from typing import Any

import httpx

log = logging.getLogger(__name__)


def _ids(context: Mapping[str, Any]) -> dict[str, str]:
    ti = context.get("ti") or context.get("task_instance")
    return {
        "dag_id": str(getattr(ti, "dag_id", context.get("dag_id", ""))),
        "task_id": str(getattr(ti, "task_id", "")),
        "run_id": str(getattr(ti, "run_id", context.get("run_id", ""))),
        "try_number": str(getattr(ti, "try_number", "")),
    }


def send_alert(kind: str, payload: Mapping[str, Any]) -> None:
    """Log an alert and post it to ``E1_ALERT_WEBHOOK`` when that is set; never raise."""
    message = {"kind": kind, **payload}
    log.error("ALERT %s", json.dumps(message, default=str))
    url = os.environ.get("E1_ALERT_WEBHOOK")
    if not url:
        return
    try:
        httpx.post(url, json={"text": json.dumps(message, default=str)}, timeout=10)
    except httpx.HTTPError as exc:  # an alert failure must not fail the task
        log.warning("alert webhook failed: %s", exc)


def log_failure(context: Mapping[str, Any]) -> None:
    """``on_failure`` hook ``log``."""
    log.error("task failed %s exception=%s", _ids(context), context.get("exception"))


def alert_failure(context: Mapping[str, Any]) -> None:
    """``on_failure`` hook ``alert``."""
    send_alert("task_failed", {**_ids(context), "exception": str(context.get("exception"))})


def ctl_run_failed(context: Mapping[str, Any]) -> None:
    """``on_failure`` hook ``ctl_run_failed``: placeholder until the engine owns ctl.run (PR-11)."""
    log.error("ctl.run status 4 pending engine support %s", _ids(context))


ON_FAILURE_HOOKS = {"log": log_failure, "alert": alert_failure, "ctl_run_failed": ctl_run_failed}


def quality_gate_closed(dag_id: str, task_id: str, codes: list[int]) -> None:
    """Called when a load returns a short-circuit code: downstream steps are skipped."""
    send_alert("quality_threshold", {"dag_id": dag_id, "task_id": task_id, "codes": codes})


def deadline_missed(**kwargs: Any) -> None:
    """Deadline alert callback (Airflow 3.1+ ``SyncCallback``)."""
    context = kwargs.get("context") or {}
    payload = {k: v for k, v in kwargs.items() if k != "context"}
    send_alert("deadline_missed", {**_ids(context), **payload})
