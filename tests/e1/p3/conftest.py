"""Spark set-up for the P3 tests.

Silver needs Delta Lake (MERGE). The Delta jars must be on the JVM classpath when the
first Spark session starts, so the submit arguments are set here, at collection time,
before any test module builds a session. Sessions built later (the bronze tests' own
fixture included) inherit them.

Delta is enabled when the ``delta-spark`` package is installed and ``E1_SPARK_DELTA`` isn't
``0``. Spark downloads the jars from Maven Central; where that host is blocked, run with
``E1_SPARK_DELTA=0`` and the Delta tests skip while the plain-Spark tests still run.
"""

from __future__ import annotations

import os
from importlib import metadata


def _delta_submit_args() -> str | None:
    if os.environ.get("E1_SPARK_DELTA", "1") == "0":
        return None
    try:
        version = metadata.version("delta-spark")
    except metadata.PackageNotFoundError:
        return None
    return (
        f"--packages io.delta:delta-spark_2.12:{version} "
        "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
        "--conf spark.sql.catalog.spark_catalog="
        "org.apache.spark.sql.delta.catalog.DeltaCatalog "
        "pyspark-shell"
    )


_ARGS = _delta_submit_args()
if _ARGS and "PYSPARK_SUBMIT_ARGS" not in os.environ:
    os.environ["PYSPARK_SUBMIT_ARGS"] = _ARGS
