"""Rule evaluation and balance projection for ``balance_and_alerts`` (Spark, per batch).

Input is the valid event DataFrame from :func:`streaming.spark.events.parse`. Everything
here is a pure DataFrame transform, so it is tested on static batches with local Spark.
Amounts are converted from CZK to AED with one rate per batch (``aed_per_czk``).

Stateless rules (LARGE_DEBIT, LOW_BALANCE, NEGATIVE_BALANCE, LOAN_IN_DEBT) are decided
here. DEBIT_BURST needs debit counts across batches, so this module only projects the
debits; :mod:`streaming.spark.pg_sink` counts them in Postgres.
"""

from __future__ import annotations

from decimal import Decimal

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from streaming.spark.alert_config import DEBIT_TYPES, AlertConfig

HIT_COLUMNS = (
    "rule",
    "account_id",
    "event_id",
    "event_ts",
    "trans_id",
    "amount_aed",
    "balance_aed",
    "threshold_aed",
)


def _aed(col: str, rate: Decimal) -> F.Column:
    return F.round(F.col(col) * F.lit(rate).cast("decimal(18,8)"), 2).cast("decimal(12,2)")


def transactions(events: DataFrame, rate: Decimal) -> DataFrame:
    """TransactionPosted events with AED amounts and a debit flag."""
    return (
        events.where(F.col("event_type") == "TransactionPosted")
        .withColumn("amount_aed", _aed("amount_czk", rate))
        .withColumn("balance_aed", _aed("balance_czk", rate))
        .withColumn("is_debit", F.col("type_code").isin(*DEBIT_TYPES))
    )


def latest_balances(events: DataFrame, rate: Decimal) -> DataFrame:
    """Newest TransactionPosted per account in this batch: by event time, then trans id.

    Within one replay day all events share a commit time, and the day's last transaction
    (highest ``trans_id``) carries the closing balance, so the tie-break matches ``src``.
    """
    w = Window.partitionBy("account_id").orderBy(F.col("kafka_ts").desc(), F.col("trans_id").desc())
    return (
        transactions(events, rate)
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select(
            "account_id",
            "balance_czk",
            "balance_aed",
            F.col("trans_id").alias("last_trans_id"),
            F.col("trans_date").alias("last_trans_date"),
            F.col("event_id").alias("last_event_id"),
            F.col("kafka_ts").alias("last_event_ts"),
        )
    )


def _hit(df: DataFrame, rule: str, threshold: Decimal | None) -> DataFrame:
    return df.select(
        F.lit(rule).alias("rule"),
        "account_id",
        "event_id",
        F.col("kafka_ts").alias("event_ts"),
        F.col("trans_id")
        if "trans_id" in df.columns
        else F.lit(None).cast("bigint").alias("trans_id"),
        F.col("amount_aed")
        if "amount_aed" in df.columns
        else F.lit(None).cast("decimal(12,2)").alias("amount_aed"),
        F.col("balance_aed")
        if "balance_aed" in df.columns
        else F.lit(None).cast("decimal(12,2)").alias("balance_aed"),
        F.lit(threshold).cast("decimal(12,2)").alias("threshold_aed"),
    )


def stateless_hits(events: DataFrame, config: AlertConfig, rate: Decimal) -> DataFrame | None:
    """Every (rule, event) pair that fires a stateless rule; ``None`` when no rule is on."""
    tx = transactions(events, rate)
    parts: list[DataFrame] = []

    if rule := config.enabled("LARGE_DEBIT"):
        t = rule.threshold_aed()
        parts.append(
            _hit(tx.where(F.col("is_debit") & (F.col("amount_aed") >= F.lit(t))), rule.id, t)
        )
    if rule := config.enabled("LOW_BALANCE"):
        t = rule.threshold_aed()
        low = (F.col("balance_aed") >= F.lit(0)) & (F.col("balance_aed") < F.lit(t))
        parts.append(_hit(tx.where(low), rule.id, t))
    if rule := config.enabled("NEGATIVE_BALANCE"):
        t = rule.threshold_aed()
        parts.append(_hit(tx.where(F.col("balance_aed") < F.lit(t)), rule.id, t))
    if rule := config.enabled("LOAN_IN_DEBT"):
        status = str(rule.params.get("status", "D"))
        loans = events.where(
            (F.col("event_type") == "LoanStatusChanged") & (F.col("new_status") == status)
        )
        parts.append(_hit(loans, rule.id, None))

    if not parts:
        return None
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out.select(*HIT_COLUMNS)


def debits(events: DataFrame, rate: Decimal) -> DataFrame:
    """Debit transactions for the DEBIT_BURST counts kept in Postgres."""
    return (
        transactions(events, rate)
        .where("is_debit")
        .select(
            "trans_id",
            "account_id",
            "trans_date",
            "event_id",
            F.col("kafka_ts").alias("event_ts"),
            "amount_aed",
        )
    )


def accounts_opened(events: DataFrame) -> DataFrame:
    """AccountOpened payloads, newest per account (an account is opened once)."""
    w = Window.partitionBy("account_id").orderBy(F.col("kafka_ts").desc())
    return (
        events.where(F.col("event_type") == "AccountOpened")
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select("account_id", "district_id", "owner_client_id", "opened_date")
    )


def accounts_seen(events: DataFrame) -> DataFrame:
    """Every account id referenced by any event in the batch."""
    return events.select("account_id").where(F.col("account_id").isNotNull()).distinct()


def latency(events: DataFrame) -> DataFrame:
    """One latency row per event: commit time is the outbox commit carried by Kafka."""
    return events.select(
        F.col("event_id").alias("event_ref"),
        F.col("kafka_ts").alias("commit_ts"),
        F.col("kafka_ts").alias("kafka_ts"),
    )


__all__ = [
    "HIT_COLUMNS",
    "accounts_opened",
    "accounts_seen",
    "debits",
    "latency",
    "latest_balances",
    "stateless_hits",
    "transactions",
]
