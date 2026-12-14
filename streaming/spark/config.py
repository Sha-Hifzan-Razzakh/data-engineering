"""Table specs and job settings for ``cdc_to_silver`` (P4 tab, P4 columns tab).

Each :class:`TableSpec` says which Debezium topic feeds which ``silver_stream`` table, the
key column, the fields an event must carry (rule K02) and how every row field maps to a
typed silver column. The silver column list follows the P4 columns tab for
``silver_stream.transaction``; account and loan follow the same pattern with their ``src``
columns.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

JOB_NAME = "cdc_to_silver"
CHECKPOINT_VERSION = "v1"  # bump (or set E1_CHECKPOINT_VERSION) to replay from startingOffsets
DLQ_TOPIC = "e1bank.dlq"
TOPIC_PREFIX = "e1bank.src."


@dataclass(frozen=True)
class Column:
    """One silver column built from one field of the Debezium row record."""

    name: str
    spark_type: str  # Spark SQL type used for the cast and the table DDL
    source: str  # field name in the ``after``/``before`` row record
    nullable: bool = True
    blank_to_null: bool = False


@dataclass(frozen=True)
class TableSpec:
    """How one Debezium topic lands in one ``silver_stream`` table."""

    topic: str
    table: str
    key: str  # silver key column (also the Debezium key field)
    columns: tuple[Column, ...]
    required: tuple[str, ...]  # row-record fields an event must carry (rule K02)

    @property
    def key_column(self) -> Column:
        return next(c for c in self.columns if c.name == self.key)


# Metadata columns added to every silver_stream table (P4 columns tab).
METADATA_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("_op", "string", False),
    ("_lsn", "bigint", False),
    ("_commit_ts", "timestamp", True),
    ("_kafka_topic", "string", False),
    ("_kafka_partition", "int", False),
    ("_kafka_offset", "bigint", False),
    ("_is_deleted", "boolean", False),
    ("_ingested_at", "timestamp", False),
)

TRANSACTION = TableSpec(
    topic=f"{TOPIC_PREFIX}transaction",
    table="transaction",
    key="trans_id",
    columns=(
        Column("trans_id", "bigint", "trans_id", nullable=False),
        Column("account_id", "bigint", "account_id", nullable=False),
        Column("trans_date", "date", "trans_date", nullable=False),
        Column("type_code", "string", "type", nullable=False),
        Column("operation_code", "string", "operation"),
        Column("k_symbol_code", "string", "k_symbol"),
        Column("amount_czk", "decimal(12,2)", "amount", nullable=False),
        Column("balance_czk", "decimal(12,2)", "balance", nullable=False),
        Column("counterparty_bank", "string", "bank", blank_to_null=True),
        Column("counterparty_account", "string", "account", blank_to_null=True),
    ),
    required=("trans_id", "account_id", "amount"),
)

ACCOUNT = TableSpec(
    topic=f"{TOPIC_PREFIX}account",
    table="account",
    key="account_id",
    columns=(
        Column("account_id", "bigint", "account_id", nullable=False),
        Column("district_id", "int", "district_id", nullable=False),
        Column("frequency_code", "string", "frequency", nullable=False),
        Column("opened_date", "date", "opened_date", nullable=False),
        Column("current_balance_czk", "decimal(12,2)", "current_balance", nullable=False),
    ),
    required=("account_id", "current_balance"),
)

LOAN = TableSpec(
    topic=f"{TOPIC_PREFIX}loan",
    table="loan",
    key="loan_id",
    columns=(
        Column("loan_id", "bigint", "loan_id", nullable=False),
        Column("account_id", "bigint", "account_id", nullable=False),
        Column("granted_date", "date", "granted_date", nullable=False),
        Column("amount_czk", "decimal(12,2)", "amount", nullable=False),
        Column("duration_months", "smallint", "duration", nullable=False),
        Column("payment_czk", "decimal(12,2)", "payments", nullable=False),
        Column("status_code", "string", "status", nullable=False),
    ),
    required=("loan_id", "account_id", "status"),
)

TABLES: tuple[TableSpec, ...] = (TRANSACTION, ACCOUNT, LOAN)
TABLES_BY_TOPIC: dict[str, TableSpec] = {t.topic: t for t in TABLES}


@dataclass(frozen=True)
class JobSettings:
    """Runtime settings, read from the environment by :meth:`from_env`."""

    bootstrap: str = "localhost:9092"
    registry_url: str = "http://localhost:8081"
    checkpoint_root: str = "checkpoints"
    checkpoint_version: str = CHECKPOINT_VERSION
    schema: str = "silver_stream"
    table_root: str | None = None  # set to keep Delta files at <root>/<table> (local runs, CI)
    max_offsets_per_trigger: int = 20_000  # back-pressure: rows read per micro-batch at most
    starting_offsets: str = "earliest"
    fail_on_data_loss: bool = True  # a gap after retention expiry must stop the job, not hide
    dlq_topic: str = DLQ_TOPIC
    tables: tuple[TableSpec, ...] = field(default=TABLES)

    @property
    def checkpoint_dir(self) -> str:
        return f"{self.checkpoint_root.rstrip('/')}/{JOB_NAME}/{self.checkpoint_version}"

    def table_ident(self, spec: TableSpec) -> str:
        return f"{self.schema}.{spec.table}"

    def table_location(self, spec: TableSpec) -> str | None:
        if not self.table_root:
            return None
        return f"{self.table_root.rstrip('/')}/{self.schema}/{spec.table}"

    @classmethod
    def from_env(cls) -> JobSettings:
        return cls(
            bootstrap=os.environ.get("KAFKA_BOOTSTRAP", cls.bootstrap),
            registry_url=os.environ.get("SCHEMA_REGISTRY_URL", cls.registry_url),
            checkpoint_root=os.environ.get("E1_CHECKPOINT_ROOT", cls.checkpoint_root),
            checkpoint_version=os.environ.get("E1_CHECKPOINT_VERSION", cls.checkpoint_version),
            schema=os.environ.get("E1_SILVER_STREAM_SCHEMA", cls.schema),
            table_root=os.environ.get("E1_SILVER_STREAM_ROOT") or None,
            max_offsets_per_trigger=int(
                os.environ.get("E1_MAX_OFFSETS_PER_TRIGGER", cls.max_offsets_per_trigger)
            ),
        )
