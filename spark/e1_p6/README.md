# P6 catalog load (E1-PR-36)

1. Export local silver and gold to Parquet: `python -m e1.catalog.export --dsn "$E1BANK_DSN" --out data/export` (needs `pyarrow`).
2. Upload `data/export/` to the ADLS `landing` container under `export/` (`az storage fs directory upload`).
3. Deploy and run: `databricks bundle deploy -t dev --var source_root=abfss://landing@<account>.dfs.core.windows.net/export` then `databricks bundle run e1_p6_load_delta -t dev`.

The job overwrites each Delta table with the catalog's Spark types, then applies
`sql/catalog_comments.sql` (table and column comments, owner, retention, classification,
PII kind and mask tags). Masks and row filters themselves are applied by PR-37.

Everything under `sql/` and `docs/e1/data_dictionary.md` is generated from
`e1/catalog/columns.py`: edit that file, run `python -m e1.catalog.generate`, commit both.

## Governance (E1-PR-37)

The `apply_governance` task runs after the load and applies `sql/governance.sql`, generated from
`e1/catalog/columns.py` by `python -m e1.governance.policy` (`--check` fails when stale):

- `gov` schema tables: `hash_salt`, `region_group_map` (seeded with the 8 Berka regions →
  `analysts_<region>` groups from Terraform), `access_review`, `pii_scan_result`,
  `contract_test_result`, `backup_log`, `restore_drill`, `retention_run`, `drift_check`, `cost_daily`.
- Mask functions (`mask_birth_date`, `mask_string_null`, `mask_id_bigint`, `mask_id_string`,
  `mask_name_initials`, `mask_contact`) and row filters (`region_filter`, `district_filter`,
  `account_filter`); every function lets `data_engineers` see stored values.
- `SET MASK` on every column the catalog marks and `SET ROW FILTER` on every gold table keyed by
  `district_sk` or `account_sk`, so facts are filtered, not only the dimension.
- A PII scan of every string column into `gov.pii_scan_result`, and a tag-drift check that fails
  on columns or tables missing from the catalog or classification tags that disagree with it.

Salt modes (`var.salt_mode`): `table` reads `gov.hash_salt` inside the mask (confirm Unity Catalog
lets a mask read a table its caller can't); `constant` injects the Key Vault salt at apply time
(`E1_KEY_VAULT_URL`, secret `e1-hash-salt`; `E1_HASH_SALT` locally). Rotate with
`e1.governance.salt.rotation_plan`. Quarterly access reviews use `e1.governance.access_review`.
