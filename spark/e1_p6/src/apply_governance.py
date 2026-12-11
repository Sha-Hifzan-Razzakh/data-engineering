# Databricks job task: apply P6 governance after the Delta load.
#
#   1. Render spark/e1_p6/sql/governance.sql for the target catalog (and salt mode) and run it:
#      gov schema and tables, region-to-group map, mask and row-filter functions, then
#      SET MASK / SET ROW FILTER on every table and column the catalog marks.
#   2. Scan a sample of every string column for PII and write gov.pii_scan_result.
#   3. Compare live columns and classification tags with the catalog; fail on drift.
#
# Parameters:
#   --catalog         e1_bank_dev | e1_bank_prod
#   --governance-sql  path to governance.sql inside the deployed bundle
#   --salt-mode       table (default; masks read gov.hash_salt) | constant (salt from Key Vault)
#   --sample-rows     rows sampled per column for the PII scan (default 1000)
from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path

from e1.catalog.columns import TABLES
from e1.governance.pii_scan import drift_blocks, scan_column, tag_drift
from e1.governance.policy import render, statements
from e1.governance.salt import choose_provider

# Free-text columns that must hold no PII at all (residual_pii on any match).
SCRUBBED_COLUMNS: frozenset[tuple[str, str]] = frozenset()


def main() -> int:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--governance-sql", required=True)
    parser.add_argument("--salt-mode", choices=["table", "constant"], default="table")
    parser.add_argument("--sample-rows", type=int, default=1000)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    salt = choose_provider().current().value if args.salt_mode == "constant" else None
    sql = render(Path(args.governance_sql).read_text(), args.catalog, args.salt_mode, salt)
    for stmt in statements(sql):
        spark.sql(stmt.rstrip(";"))
    print("applied governance functions, masks and row filters")

    # PII scan over string columns (runs as a data engineer, so values are unmasked).
    scanned_at = datetime.now(UTC)
    scan_id = int(scanned_at.timestamp() * 1000)
    rows = []
    for t in TABLES:
        for c in t.columns:
            if c.uc_type() != "STRING":
                continue
            sample = (
                spark.table(f"{args.catalog}.{t.fqn}")
                .select(c.name)
                .limit(args.sample_rows)
                .collect()
            )
            result = scan_column(
                t.fqn,
                c.name,
                (r[0] for r in sample),
                c.classification,
                scrubbed=(t.fqn, c.name) in SCRUBBED_COLUMNS,
            )
            for r in result.results:
                scan_id += 1
                flagged = r.detector in result.flagged_detectors
                rows.append(
                    (
                        scan_id,
                        scanned_at,
                        f"{args.catalog}.{t.fqn}",
                        c.name,
                        r.detector,
                        r.sample_rows,
                        r.match_rows,
                        round(r.match_rate, 4),
                        c.classification,
                        result.finding if flagged else "ok",
                        "open" if flagged else "accepted",
                        None,
                    )
                )
    if rows:
        schema = spark.table(f"{args.catalog}.gov.pii_scan_result").schema
        spark.createDataFrame(rows, schema).write.mode("append").saveAsTable(
            f"{args.catalog}.gov.pii_scan_result"
        )
    findings = [r for r in rows if r[9] != "ok"]
    print(f"pii scan: {len(rows)} detector results, {len(findings)} findings")

    # Tag drift: live columns and classification tags against the catalog.
    cat = args.catalog
    live_columns = [
        (f"{r.table_schema}.{r.table_name}", r.column_name)
        for r in spark.sql(
            f"SELECT table_schema, table_name, column_name FROM {cat}.information_schema.columns "
            "WHERE table_schema IN ('silver', 'gold')"
        ).collect()
    ]
    live_tags = {
        (f"{r.schema_name}.{r.table_name}", r.column_name): r.tag_value
        for r in spark.sql(
            f"SELECT schema_name, table_name, column_name, tag_value "
            f"FROM {cat}.information_schema.column_tags "
            "WHERE tag_name = 'classification' AND schema_name IN ('silver', 'gold')"
        ).collect()
    }
    drift = tag_drift(live_columns, live_tags)
    for item in drift:
        print(f"drift {item.kind}: {item.table}.{item.column or '*'}: {item.detail}")
    if drift_blocks(drift) or findings:
        print("governance check failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
