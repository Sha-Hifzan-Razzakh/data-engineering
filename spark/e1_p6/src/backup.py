# Databricks job task: nightly deep clone of every gold table into <catalog>.backup,
# logged in <catalog>.gov.backup_log, then drop clones older than --keep-days.
# Parameters: --catalog e1_bank_dev|e1_bank_prod [--keep-days 7]
from e1.recovery.cli import app

if __name__ == "__main__":
    app(["backup", *__import__("sys").argv[1:]])
