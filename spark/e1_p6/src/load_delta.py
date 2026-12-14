# Databricks job task: load exported Parquet into Delta tables in e1_bank_<env>,
# then apply the generated comments and tags (spark/e1_p6/sql/catalog_comments.sql).
#
# Parameters (job parameters, passed as CLI args by the bundle):
#   --catalog      e1_bank_dev | e1_bank_prod
#   --source-root  where e1.catalog.export wrote <schema>/<table>/ (ADLS landing or a volume)
#   --comments     path to catalog_comments.sql inside the deployed bundle
from __future__ import annotations

import argparse
from pathlib import Path

from e1.catalog.columns import TABLES


def _statements(sql_text: str) -> list[str]:
    body = "\n".join(line for line in sql_text.splitlines() if not line.startswith("--"))
    return [s.strip() for s in body.split(";\n") if s.strip()]


def main() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--comments", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {args.catalog}")
    for t in TABLES:
        src = f"{args.source_root.rstrip('/')}/{t.schema}/{t.name}"
        df = spark.read.parquet(src)
        df = df.select([F.col(c.name).cast(c.uc_type()).alias(c.name) for c in t.columns])
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{args.catalog}.{t.fqn}")
        )
        print(f"loaded {t.fqn}: {df.count()} rows")

    for stmt in _statements(Path(args.comments).read_text()):
        spark.sql(stmt.rstrip(";"))
    print("applied catalog comments and tags")


if __name__ == "__main__":
    main()
