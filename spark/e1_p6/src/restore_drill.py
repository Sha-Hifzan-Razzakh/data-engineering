# Databricks job task: monthly restore drill. Restores each --table from its newest clone
# into <catalog>.drill, checks rows and checksum, times it against RTO 4 h / RPO 24 h,
# logs gov.restore_drill and fails the task if any check fails.
# Parameters: --catalog e1_bank_dev|e1_bank_prod [--table gold.fact_transaction ...]
from e1.recovery.cli import app

if __name__ == "__main__":
    app(["drill", *__import__("sys").argv[1:]])
