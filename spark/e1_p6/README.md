# P6 catalog load (E1-PR-36)

1. Export local silver and gold to Parquet: `python -m e1.catalog.export --dsn "$E1BANK_DSN" --out data/export` (needs `pyarrow`).
2. Upload `data/export/` to the ADLS `landing` container under `export/` (`az storage fs directory upload`).
3. Deploy and run: `databricks bundle deploy -t dev --var source_root=abfss://landing@<account>.dfs.core.windows.net/export` then `databricks bundle run e1_p6_load_delta -t dev`.

The job overwrites each Delta table with the catalog's Spark types, then applies
`sql/catalog_comments.sql` (table and column comments, owner, retention, classification,
PII kind and mask tags). Masks and row filters themselves are applied by PR-37.

Everything under `sql/` and `docs/e1/data_dictionary.md` is generated from
`e1/catalog/columns.py`: edit that file, run `python -m e1.catalog.generate`, commit both.
