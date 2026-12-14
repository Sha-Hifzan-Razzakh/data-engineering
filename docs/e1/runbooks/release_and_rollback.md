# Release and rollback runbook (Epic 1)

Targets from the P6 spec: **RPO 24 hours** (nightly gold clones) and **RTO 4 hours**
(restore drill must finish inside 240 minutes).

## Release

1. Merge the epic branch's PRs; CI (ci, terraform, airflow, spark) is green on `epic/e1`.
2. Tag the release from the merged commit: `git tag -a e1-vX.Y.Z -m "E1 vX.Y.Z" && git push origin e1-vX.Y.Z`.
   Version rules: X for a breaking data contract change, Y for new tables or columns, Z for fixes.
3. Apply database migrations: `engine db upgrade` (records the revision in `alembic_version`).
4. Deploy infrastructure if `infra/` changed: `terraform plan` then `terraform apply` for `dev`, then `prod`.
5. Deploy bundles: `databricks bundle deploy -t dev` in `spark/e1_p3` and `spark/e1_p6`; run the jobs once;
   then `-t prod`.
6. Write the tag, migration revision and bundle deployment time in the release notes.

## Rollback

Pick the smallest rollback that undoes the fault.

| Fault | Rollback |
| --- | --- |
| Bad pipeline code | Check out the previous tag and redeploy the bundle: `git checkout e1-vX.Y.(Z-1)`, `databricks bundle deploy -t prod` |
| Bad migration | `engine db downgrade <previous revision>`; every migration has a tested downgrade |
| Bad infrastructure change | Revert the commit under `infra/`, then `terraform apply` |
| Bad data written to a gold table | Restore the table (below), then rerun the pipeline for the affected dates |

## Restore a gold table

1. Find the newest good clone:
   `SELECT clone_table, rows, ended_at FROM <catalog>.gov.backup_log WHERE table_full_name = 'gold.<table>' AND status = 'ok' ORDER BY ended_at DESC;`
2. Rehearse in the drill schema first:
   `python -m e1.recovery.cli drill --catalog <catalog> --table gold.<table>` (checks rows, checksum, RPO and RTO).
3. Replace the live table from the clone:
   `CREATE OR REPLACE TABLE <catalog>.gold.<table> DEEP CLONE <catalog>.backup.<clone>;`
4. Re-apply governance (masks, row filters, tags): run the `apply_governance` task of the P6 bundle.
5. Rerun the pipeline from the clone's business day forward to replay changes since the backup.
6. Record the restore in `gov.restore_drill` notes with the incident reference.

Delta time travel (7 days, kept by the retention job's `VACUUM ... RETAIN 168 HOURS`) is the faster
option for a recent fault: `RESTORE TABLE <catalog>.gold.<table> TO TIMESTAMP AS OF '<time>';`.

## Schedules

| Job | When (Asia/Dubai) | Bundle |
| --- | --- | --- |
| Nightly gold deep clones, keep 7 | 02:00 daily | `spark/e1_p6` `e1_p6_backup_nightly` |
| Retention purge (dry run unless `retention_mode=--execute`) | 03:00 Sunday | `e1_p6_retention_weekly` |
| Restore drill | 04:00 on the 1st | `e1_p6_restore_drill_monthly` |
| Terraform drift check | Monday 09:00 | `.github/workflows/terraform-drift.yml` |
