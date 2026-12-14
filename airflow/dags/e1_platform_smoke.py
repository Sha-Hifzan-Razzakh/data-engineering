"""Platform smoke DAG: proves the scheduler runs tasks and OpenLineage reaches Marquez.

One task reads an inlet Asset and writes an outlet Asset, so Marquez shows a two-node
lineage graph under the e1_bank namespace. It touches no data.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import Asset, dag, task

REPLAY_CLOCK = Asset("postgres://postgres:5432/e1bank/src/replay_clock")
RUN_LOG = Asset("postgres://postgres:5432/e1bank/ctl/run")


@dag(
    dag_id="e1_platform_smoke",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Dubai"),
    catchup=False,
    tags=["e1", "platform"],
    default_args={"owner": "hifzan", "retries": 0},
    doc_md=__doc__,
)
def e1_platform_smoke() -> None:
    @task(inlets=[REPLAY_CLOCK], outlets=[RUN_LOG])
    def touch() -> str:
        return "platform ok"

    touch()


e1_platform_smoke()
