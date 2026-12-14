# Databricks job task: weekly retention purge by class (R1-R3), logged in gov.retention_run.
# Parameters: --catalog e1_bank_dev|e1_bank_prod [--dry-run | --execute] (dry run by default)
from e1.recovery.cli import app

if __name__ == "__main__":
    app(["retention", *__import__("sys").argv[1:]])
