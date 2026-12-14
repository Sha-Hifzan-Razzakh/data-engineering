# DLD landing folder

Drop Dubai Land Department CSV exports here, one folder per dataset:

| Folder | Dataset | Key |
| --- | --- | --- |
| `transactions/` | Dubai Pulse `dld_transactions-open` (or the DLD open-data portal transactions export) | `transaction_id`; a SHA-256 key when blank |
| `projects/` | DLD open-data portal projects export (Dubai Pulse `dld_projects-open` dates are mapped) | `Project Number` |
| `brokers/` | Brokers export (field names to confirm on first pull) | `broker_number`; a SHA-256 key when blank |

`e1.p2.dld.load_dataset` (DAG `e1_dld_daily`) loads each new `*.csv` as its own run, records
it by SHA-256 in `ctl.landing_file` and moves it to `_archive/<dataset>/` with an atomic rename.
A file whose checksum was loaded before goes to `_archive/<dataset>/duplicates/` unloaded.
A file that fails to load stays here and is retried on the next run.

Write large files as `name.csv.part` and rename to `name.csv` when complete: `.part`, `.tmp`
and hidden files are ignored. Everything in this folder except this README is git-ignored.
Set `E1_DLD_LANDING` to use another folder.
