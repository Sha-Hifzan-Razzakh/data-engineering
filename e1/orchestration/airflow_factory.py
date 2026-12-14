"""Build Airflow 3 DAGs from ``DagSpec`` files (ADR-008).

Needs Airflow (and its standard provider) installed; import it only from DAG files and the
Airflow test suite. Each task runs ``e1.orchestration.registry.invoke`` with the dotted path and
parameters from the YAML, so adding a source means adding a YAML file and a callable, not code
here.
"""

from __future__ import annotations

import logging
from datetime import datetime, time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG, Asset, CronDataIntervalTimetable, TaskGroup

from e1.orchestration import alerts
from e1.orchestration.dag_spec import DagSpec, DeadlineSpec, TaskSpec, load_dag_specs
from e1.orchestration.registry import invoke

log = logging.getLogger(__name__)

PUBLISH_TASK_ID = "publish_assets"


def _gate_task_id(task_id: str) -> str:
    return f"{task_id}_quality_gate"


def quality_gate(upstream_task_id: str, skip_codes: list[int], ti: Any) -> bool:
    """Short-circuit callable: False (skip downstream) if any upstream result is a skip code."""
    pulled = ti.xcom_pull(task_ids=upstream_task_id)
    if pulled is None:
        results: list[Any] = []
    elif isinstance(pulled, int | str):
        results = [pulled]
    else:  # mapped upstream: one result per map index
        results = list(pulled)
    hits = sorted({int(r) for r in results if r is not None and int(r) in skip_codes})
    if hits:
        alerts.quality_gate_closed(str(ti.dag_id), upstream_task_id, hits)
        return False
    return True


def _failure_callbacks(spec: DagSpec) -> list[Any]:
    return [alerts.ON_FAILURE_HOOKS[name] for name in spec.on_failure]


def _schedule(spec: DagSpec) -> Any:
    if spec.schedule_assets:
        return [Asset(uri) for uri in spec.schedule_assets]
    if spec.schedule:
        # Data-interval timetable so backfills bind each run to its interval (ADR-011).
        return CronDataIntervalTimetable(spec.schedule, timezone=spec.timezone)
    return None


def _deadline(spec: DeadlineSpec) -> Any:
    """DeadlineAlert where this Airflow supports it (3.1+); otherwise None with a log line."""
    try:
        from airflow.sdk import DeadlineAlert, DeadlineReference, SyncCallback
    except ImportError:
        log.warning("Airflow has no DeadlineAlert; deadline ignored")
        return None
    reference = {
        "dagrun_queued_at": DeadlineReference.DAGRUN_QUEUED_AT,
        "dagrun_logical_date": DeadlineReference.DAGRUN_LOGICAL_DATE,
    }[spec.reference]
    return DeadlineAlert(
        reference=reference, interval=spec.interval, callback=SyncCallback(spec.callback)
    )


def _task_kwargs(spec: DagSpec, task: TaskSpec, group: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "task_id": task.task_id,
        "pool": task.pool or spec.pool,
        "priority_weight": task.priority_weight or spec.priority_weight,
        "task_group": group,
    }
    if kwargs["pool"] is None:
        del kwargs["pool"]
    if task.execution_timeout is not None:
        kwargs["execution_timeout"] = task.execution_timeout
    if task.inlets:
        kwargs["inlets"] = [Asset(uri) for uri in task.inlets]
    if task.outlets:
        kwargs["outlets"] = [Asset(uri) for uri in task.outlets]
    return kwargs


def _operator(spec: DagSpec, task: TaskSpec, group: Any) -> Any:
    kwargs = _task_kwargs(spec, task, group)
    if task.expand is None:
        return PythonOperator(
            python_callable=invoke,
            op_kwargs={"dotted": task.callable, "params": dict(task.params)},
            **kwargs,
        )
    # Dynamic task mapping: one instance per value, the value passed as the named parameter.
    mapped = [
        {"dotted": task.callable, "params": {**task.params, task.expand.param: value}}
        for value in task.expand.values
    ]
    return PythonOperator.partial(python_callable=invoke, **kwargs).expand(op_kwargs=mapped)


def build_dag(spec: DagSpec) -> DAG:
    """Turn one validated spec into an Airflow DAG."""
    tz = ZoneInfo(spec.timezone)
    defaults = spec.default_args
    default_args: dict[str, Any] = {
        "owner": defaults.owner,
        "retries": defaults.retries,
        "retry_delay": defaults.retry_delay,
        "retry_exponential_backoff": defaults.retry_exponential_backoff,
        "max_retry_delay": defaults.max_retry_delay,
        "execution_timeout": defaults.execution_timeout,
        "on_failure_callback": _failure_callbacks(spec),
    }
    dag_kwargs: dict[str, Any] = {}
    if spec.deadline is not None:
        deadline = _deadline(spec.deadline)
        if deadline is not None:
            dag_kwargs["deadline"] = deadline

    with DAG(
        dag_id=spec.dag_id,
        description=spec.description or None,
        schedule=_schedule(spec),
        start_date=datetime.combine(spec.start_date, time.min, tzinfo=tz),
        catchup=spec.catchup,
        max_active_runs=spec.max_active_runs,
        default_args=default_args,
        tags=list(spec.tags),
        doc_md=f"Built from `airflow/config/dags/{spec.dag_id}.yaml` by the DAG factory.",
        **dag_kwargs,
    ) as dag:
        groups: dict[str, Any] = {}
        for name in dict.fromkeys(t.group for t in spec.tasks if t.group):
            groups[name] = TaskGroup(group_id=name)

        ops: dict[str, Any] = {}  # spec task_id -> the task's own operator
        heads: dict[str, Any] = {}  # spec task_id -> what downstream tasks attach to (gate or op)
        for task in spec.tasks:
            group = groups.get(task.group) if task.group else None
            op = _operator(spec, task, group)
            ops[task.task_id] = heads[task.task_id] = op
            if task.short_circuit_on_return_code:
                gate = ShortCircuitOperator(
                    task_id=_gate_task_id(task.task_id),
                    python_callable=quality_gate,
                    op_kwargs={
                        "upstream_task_id": op.task_id,
                        "skip_codes": list(task.short_circuit_on_return_code),
                    },
                    task_group=group,
                    retries=0,
                )
                op >> gate
                heads[task.task_id] = gate

        for task in spec.tasks:
            for dep in task.depends_on:
                heads[dep] >> ops[task.task_id]

        if spec.publishes:
            publish = EmptyOperator(
                task_id=PUBLISH_TASK_ID, outlets=[Asset(uri) for uri in spec.publishes]
            )
            for leaf in spec.leaves():
                heads[leaf] >> publish
    return dag


def build_dags(config_dir: Path) -> dict[str, DAG]:
    """Build every DAG in ``config_dir``; keys are DAG ids."""
    return {spec.dag_id: build_dag(spec) for spec in load_dag_specs(config_dir)}
