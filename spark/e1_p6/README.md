# P6 catalog load (E1-PR-36)

1. Export local silver and gold to Parquet: `python -m e1.catalog.export --dsn "$E1BANK_DSN" --out data/export` (needs `pyarrow`).
2. Upload `data/export/` to the ADLS `landing` container under `export/` (`az storage fs directory upload`).
3. Deploy and run: `databricks bundle deploy -t dev --var source_root=abfss://landing@<account>.dfs.core.windows.net/export` then `databricks bundle run e1_p6_load_delta -t dev`.

The job overwrites each Delta table with the catalog's Spark types, then applies
`sql/catalog_comments.sql` (table and column comments, owner, retention, classification,
PII kind and mask tags). Masks and row filters themselves are applied by PR-37.

Everything under `sql/` and `docs/e1/data_dictionary.md` is generated from
`e1/catalog/columns.py`: edit that file, run `python -m e1.catalog.generate`, commit both.

## Recovery jobs (PR-39)

| Job | Schedule (Asia/Dubai) | What it does |
| --- | --- | --- |
| `e1_p6_backup_nightly` | 02:00 daily | `DEEP CLONE` every gold table into `<catalog>.backup.gold__<table>__<yyyymmdd>`, log `gov.backup_log`, drop clones older than 7 days |
| `e1_p6_retention_weekly` | 03:00 Sunday | Purge by retention class (R1 30 days, R2 3 years, R3 never), then `VACUUM ... RETAIN 168 HOURS`; dry run unless `retention_mode=--execute` |
| `e1_p6_restore_drill_monthly` | 04:00 on the 1st | Restore `gold.fact_transaction` and `gold.dim_account` from the newest clone into `<catalog>.drill`, check rows and checksum, measure RPO (24 h) and RTO (4 h), log `gov.restore_drill`, fail if any check fails |

The log tables are generated from `e1/recovery/gov_tables.py` into `sql/recovery.sql`
(`python -m e1.recovery.gov_tables --check` runs in the tests). Each job creates them if missing.
Run a job by hand: `databricks bundle run e1_p6_restore_drill_monthly -t dev`.
Retention for production: `databricks bundle deploy -t prod --var retention_mode=--execute`.
