"""Silver layer for Binance spot trades (E1-PR-22).

Flow on Databricks (task ``silver_trades``), for the bronze rows of one run:

1. :func:`classify` casts every bronze row to the silver types and tags the first rule it
   fails: B02 (malformed line or field), S01 (price or quantity not above zero), S03 (trade
   time outside the file's day or month). Files that drifted (an extra column, or a
   non-numeric ``time``) are kept out of silver entirely and fail the run with code 4.
2. Failing rows go to ``quarantine.binance__trade`` (:func:`to_quarantine`) with status
   ``open``; :func:`reprocess` re-validates them after a fix.
3. :func:`dedup` keeps the first row per ``symbol`` + ``trade_id`` (S02), and
   :func:`merge_into_silver` inserts rows silver doesn't hold yet. The existing row always
   wins, so loading the same file twice changes nothing.
4. :func:`reconcile_files` ties each file's ``line_count`` from the ingest log to bronze,
   then bronze to silver plus quarantine plus duplicates; any gap returns code 3 before gold.
5. :func:`gap_counts` and :func:`build_observations` record ``trade_id`` gaps (S04, warn),
   freshness and volume against the 7-day median in ``ctl.p3_observation``.

Rules and arithmetic that don't need Spark are plain functions, tested in the main CI.
"""

from __future__ import annotations

import hashlib
import json
import re
import statistics
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import IntEnum, StrEnum
from typing import TYPE_CHECKING, Any

from e1.p3.bronze import RESCUED_COLUMN, SOURCE_COLUMNS

if TYPE_CHECKING:  # pyspark is an optional extra; import it only where it is used
    from pyspark.sql import Column, DataFrame, SparkSession

# 10^15 microseconds is 2001-09-09; 10^15 milliseconds is far in the future. Any real trade
# time at or above the threshold is microseconds (P3 columns tab, silver.trade).
MICROS_THRESHOLD = 10**15
PRICE_TYPE = "decimal(20,8)"
QTY_TYPE = "decimal(28,8)"
QUOTE_TOLERANCE = 0.0001  # quote_qty within 0.01% of price x qty, else warn
FRESHNESS_MAX_HOURS = 48.0
VOLUME_BAND = 0.5  # 7-day median +-50%
VOLUME_HISTORY_DAYS = 7


class ReturnCode(IntEnum):
    """Step return codes from the Overview tab.

    Same values as ``de_core.errors.ReturnCode``; kept here because the Spark tasks use the
    shorter name ``QUALITY_THRESHOLD`` for code 3.
    """

    SUCCESS = 0
    SUCCESS_WITH_QUARANTINE = 1
    NO_NEW_DATA = 2
    QUALITY_THRESHOLD = 3
    FAILURE = 4


class Rule(StrEnum):
    B02 = "B02"  # every line has 7 well-formed fields
    S01 = "S01"  # price and qty above zero
    S02 = "S02"  # symbol + trade_id unique (keep the first; not quarantined)
    S03 = "S03"  # trade_ts inside the file's day or month
    S04 = "S04"  # trade_id gaps per symbol and day (warn)
    DRIFT = "DRIFT"  # extra column or non-numeric time: the whole file fails


class QuarantineStatus(StrEnum):
    OPEN = "open"
    RESOLVED = "resolved"
    DISCARDED = "discarded"


SILVER_COLUMNS: tuple[str, ...] = (
    "symbol",
    "trade_id",
    "price",
    "qty",
    "quote_qty",
    "trade_time_us",
    "trade_ts",
    "trade_date",
    "is_buyer_maker",
    "is_best_match",
    "side",
    "_source_ref",
    "_run_id",
    "_ingested_at",
)
QUARANTINE_COLUMNS: tuple[str, ...] = (
    "quarantine_id",
    "raw_line",
    "symbol",
    "period",
    "_source_ref",
    "rule_id",
    "reason",
    "status",
    "run_id",
    "resolved_run_id",
    "quarantined_at",
)
MERGE_KEYS: tuple[str, ...] = ("symbol", "trade_id")
SILVER_PARTITION = "trade_date"
SILVER_TABLE_PROPERTIES: Mapping[str, str] = {
    "delta.deletedFileRetentionDuration": "interval 7 days",
    "delta.logRetentionDuration": "interval 30 days",
}

_DRIFT_KEY = re.compile(r"^_c\d+$")


# ---------------------------------------------------------------------------------------
# Pure rules (no Spark)
# ---------------------------------------------------------------------------------------


def normalize_time_us(value: int) -> int:
    """Binance ``time`` to epoch microseconds: microseconds kept, milliseconds x 1,000."""
    if value < 0:
        raise ValueError(f"negative trade time: {value}")
    return value if value >= MICROS_THRESHOLD else value * 1000


def parse_bool(text: str | None) -> bool | None:
    """``True``/``False`` text to a boolean; anything else is ``None`` (quarantined)."""
    if text is None:
        return None
    return {"true": True, "false": False}.get(text.strip().lower())


def side_of(is_buyer_maker: bool) -> str:
    """Buyer is maker means the taker sold."""
    return "sell" if is_buyer_maker else "buy"


def period_bounds(period: str) -> tuple[datetime, datetime]:
    """UTC ``[start, end)`` of a file period: ``YYYY-MM`` (a month) or ``YYYY-MM-DD``."""
    if re.fullmatch(r"\d{4}-\d{2}", period):
        start = datetime.strptime(period, "%Y-%m").replace(tzinfo=UTC)
        nxt = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        return start, nxt
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", period):
        start = datetime.strptime(period, "%Y-%m-%d").replace(tzinfo=UTC)
        return start, start + timedelta(days=1)
    raise ValueError(f"invalid period: {period!r}")


def is_drift(rescued: str | None) -> bool:
    """True when ``_rescued_data`` holds an extra column (``_c7``...) or a ``time`` value.

    Both fail the whole file (code 4). Other rescued content, such as a local-Spark
    ``_corrupt_record``, is a malformed line: B02, quarantined on its own.
    """
    if not rescued:
        return False
    try:
        payload = json.loads(rescued)
    except json.JSONDecodeError:
        return False
    if not isinstance(payload, dict):
        return False
    return any(_DRIFT_KEY.match(str(k)) or k == "time" for k in payload)


def quarantine_id(source_ref: str, raw_line: str) -> str:
    """Stable id for a quarantined line, so reruns and reprocessing update the same row."""
    return hashlib.sha256(f"{source_ref}\n{raw_line}".encode()).hexdigest()


def count_gaps(trade_ids: Iterable[int]) -> int:
    """Missing ids between the lowest and highest ``trade_id`` (S04)."""
    ids = set(trade_ids)
    if not ids:
        return 0
    return max(ids) - min(ids) + 1 - len(ids)


def volume_band(history: Sequence[float], band: float = VOLUME_BAND) -> tuple[float, float] | None:
    """``(low, high)`` around the median of up to the last 7 values, or None without history."""
    recent = list(history)[-VOLUME_HISTORY_DAYS:]
    if not recent:
        return None
    median = statistics.median(recent)
    return median * (1 - band), median * (1 + band)


def freshness_hours(newest: datetime | None, now: datetime) -> float | None:
    """Hours since the newest trade, or None when the symbol has no trades."""
    if newest is None:
        return None
    if newest.tzinfo is None:
        newest = newest.replace(tzinfo=UTC)
    return max((now - newest).total_seconds() / 3600, 0.0)


@dataclass(frozen=True)
class FileReconciliation:
    """One file's counts across the layers (P3 tab, per-run reconciliation)."""

    file_name: str
    line_count: int | None
    bronze_rows: int
    silver_rows: int  # rows that passed, after duplicates were removed
    quarantined_rows: int
    duplicate_rows: int
    missing_in_silver: int = 0

    @property
    def matches(self) -> bool:
        lines_ok = self.line_count is None or self.line_count == self.bronze_rows
        split_ok = self.bronze_rows == (
            self.silver_rows + self.quarantined_rows + self.duplicate_rows
        )
        return lines_ok and split_ok and self.missing_in_silver == 0


@dataclass(frozen=True)
class Observation:
    run_id: int
    symbol: str
    metric: str
    value: float
    expected_low: float | None
    expected_high: float | None
    breached: bool


@dataclass(frozen=True)
class SymbolStats:
    """Per-symbol aggregates of one run, collected to the driver (a handful of rows)."""

    symbol: str
    rows: int
    newest_trade: datetime | None
    gaps: int


def build_observations(
    run_id: int,
    stats: Iterable[SymbolStats],
    volume_history: Mapping[str, Sequence[float]],
    now: datetime,
) -> list[Observation]:
    """Freshness, volume and gap observations per symbol for ``ctl.p3_observation``."""
    out: list[Observation] = []
    for s in stats:
        fresh = freshness_hours(s.newest_trade, now)
        out.append(
            Observation(
                run_id,
                s.symbol,
                "freshness_hours",
                fresh if fresh is not None else float("inf"),
                None,
                FRESHNESS_MAX_HOURS,
                fresh is None or fresh > FRESHNESS_MAX_HOURS,
            )
        )
        band = volume_band(volume_history.get(s.symbol, ()))
        low, high = band if band else (None, None)
        breached = band is not None and not (band[0] <= s.rows <= band[1])
        out.append(Observation(run_id, s.symbol, "volume", float(s.rows), low, high, breached))
        out.append(
            Observation(run_id, s.symbol, "trade_id_gaps", float(s.gaps), None, 0.0, s.gaps > 0)
        )
    return out


def run_return_code(
    *,
    drift_files: int,
    reconciliation: Iterable[FileReconciliation],
    quarantined: int,
    bronze_rows: int,
) -> ReturnCode:
    """Highest code wins: drift 4, reconciliation gap 3, quarantine 1, nothing to do 2."""
    if drift_files:
        return ReturnCode.FAILURE
    if any(not r.matches for r in reconciliation):
        return ReturnCode.QUALITY_THRESHOLD
    if bronze_rows == 0:
        return ReturnCode.NO_NEW_DATA
    if quarantined:
        return ReturnCode.SUCCESS_WITH_QUARANTINE
    return ReturnCode.SUCCESS


# ---------------------------------------------------------------------------------------
# Spark transforms
# ---------------------------------------------------------------------------------------


def _file_name(col: Column) -> Column:
    from pyspark.sql import functions as F

    return F.regexp_extract(col, r"([^/]+)$", 1)


def _period_bounds_cols(period: Column) -> tuple[Column, Column]:
    from pyspark.sql import functions as F

    is_month = F.length(period) == 7
    start_date = F.when(is_month, F.to_date(F.concat(period, F.lit("-01")))).otherwise(
        F.to_date(period)
    )
    end_date = F.when(is_month, F.add_months(start_date, 1)).otherwise(F.date_add(start_date, 1))
    return start_date.cast("timestamp"), end_date.cast("timestamp")


def _bool_col(col: Column) -> Column:
    from pyspark.sql import functions as F

    lowered = F.lower(F.trim(col))
    return F.when(lowered == "true", F.lit(True)).when(lowered == "false", F.lit(False))


def raw_line_col() -> Column:
    """The bronze line as text again.

    A malformed line read by local Spark keeps its original text in the rescued JSON
    (``_corrupt_record``); otherwise the seven fields are comma-joined, empty for nulls.
    """
    from pyspark.sql import functions as F

    fields = F.concat_ws(
        ",", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in SOURCE_COLUMNS]
    )
    corrupt = F.get_json_object(F.col(RESCUED_COLUMN), "$._corrupt_record")
    return F.coalesce(corrupt, fields)


def classify(bronze: DataFrame) -> DataFrame:
    """Cast bronze rows to silver types and tag the first failed rule.

    Adds every silver column plus ``rule_id`` and ``reason`` (both null when the row
    passes) and ``drift`` (true when the row's file drifted). Requires the bronze columns,
    including ``symbol``, ``period`` and ``_rescued_data``.
    """
    from pyspark.sql import functions as F

    price = F.col("price").cast(PRICE_TYPE)
    qty = F.col("qty").cast(QTY_TYPE)
    quote = F.col("quote_qty").cast(QTY_TYPE)
    time_us = F.when(F.col("time") >= F.lit(MICROS_THRESHOLD), F.col("time")).otherwise(
        F.col("time") * F.lit(1000)
    )
    buyer_maker = _bool_col(F.col("is_buyer_maker"))
    best_match = _bool_col(F.col("is_best_match"))
    start, end = _period_bounds_cols(F.col("period"))

    rescued = F.col(RESCUED_COLUMN)
    drift_row = rescued.isNotNull() & (rescued.rlike(r'"_c\d+"\s*:') | rescued.rlike(r'"time"\s*:'))
    typed = (
        bronze.withColumn("_drift_row", drift_row)
        .withColumn("price", price)
        .withColumn("qty", qty)
        .withColumn("quote_qty", quote)
        .withColumn("trade_time_us", time_us)
        .withColumn("trade_ts", F.timestamp_micros(F.col("trade_time_us")))
        .withColumn("trade_date", F.to_date(F.col("trade_ts")))
        .withColumn("_bool_raw", F.col("is_buyer_maker"))
        .withColumn("is_buyer_maker", buyer_maker)
        .withColumn("is_best_match", best_match)
        .withColumn("side", F.when(F.col("is_buyer_maker"), F.lit("sell")).otherwise(F.lit("buy")))
        .withColumn("_period_start", start)
        .withColumn("_period_end", end)
    )
    malformed = (
        rescued.isNotNull()
        | F.col("trade_id").isNull()
        | F.col("trade_time_us").isNull()
        | F.col("price").isNull()
        | F.col("qty").isNull()
        | F.col("quote_qty").isNull()
        | F.col("is_buyer_maker").isNull()
    )
    rule = (
        F.when(F.col("_drift_row"), F.lit(Rule.DRIFT.value))
        .when(malformed, F.lit(Rule.B02.value))
        .when((F.col("price") <= 0) | (F.col("qty") <= 0), F.lit(Rule.S01.value))
        .when(
            (F.col("trade_ts") < F.col("_period_start"))
            | (F.col("trade_ts") >= F.col("_period_end")),
            F.lit(Rule.S03.value),
        )
    )
    reason = (
        F.when(
            F.col("rule_id") == Rule.DRIFT.value,
            F.concat(F.lit("file schema drift: "), F.coalesce(rescued, F.lit(""))),
        )
        .when(
            F.col("rule_id") == Rule.B02.value,
            F.concat(
                F.lit("malformed line"), F.coalesce(F.concat(F.lit(": "), rescued), F.lit(""))
            ),
        )
        .when(F.col("rule_id") == Rule.S01.value, F.lit("price or qty not above zero"))
        .when(
            F.col("rule_id") == Rule.S03.value,
            F.concat(F.lit("trade time outside period "), F.col("period")),
        )
    )
    # Drift fails the whole file: every row of a drifted file is kept out of silver.
    with_rule = typed.withColumn("rule_id", rule).withColumn("reason", reason)
    drift_files = (
        with_rule.where(F.col("rule_id") == Rule.DRIFT.value)
        .select("_source_ref")
        .distinct()
        .withColumn("drift", F.lit(True))
    )
    out = with_rule.join(drift_files, "_source_ref", "left").withColumn(
        "drift", F.coalesce(F.col("drift"), F.lit(False))
    )
    out = out.withColumn(
        "rule_id",
        F.when(F.col("drift") & F.col("rule_id").isNull(), F.lit(Rule.DRIFT.value)).otherwise(
            F.col("rule_id")
        ),
    ).withColumn(
        "reason",
        F.when(
            F.col("drift") & F.col("reason").isNull(), F.lit("file failed: schema drift")
        ).otherwise(F.col("reason")),
    )
    return out.drop("_drift_row", "_bool_raw", "_period_start", "_period_end")


def passed(classified: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return classified.where(F.col("rule_id").isNull())


def failed(classified: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return classified.where(F.col("rule_id").isNotNull())


def to_quarantine(failures: DataFrame, run_id: int) -> DataFrame:
    """Quarantine rows (status ``open``) for failed rows of :func:`classify`.

    Needs ``raw_line``, so classify the output of :func:`with_raw_line`, which keeps the
    bronze text before the casts.
    """
    from pyspark.sql import functions as F

    sha = F.sha2(F.concat_ws("\n", F.col("_source_ref"), F.col("raw_line")), 256)
    return failures.select(
        sha.alias("quarantine_id"),
        F.col("raw_line"),
        F.col("symbol"),
        F.col("period"),
        F.col("_source_ref"),
        F.col("rule_id"),
        F.col("reason"),
        F.lit(QuarantineStatus.OPEN.value).alias("status"),
        F.lit(run_id).cast("bigint").alias("run_id"),
        F.lit(None).cast("bigint").alias("resolved_run_id"),
        F.current_timestamp().alias("quarantined_at"),
    )


def with_raw_line(bronze: DataFrame) -> DataFrame:
    """Add ``raw_line`` from the bronze text columns (before :func:`classify` casts them)."""
    return bronze.withColumn("raw_line", raw_line_col())


def dedup(rows: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Keep the first row per ``symbol`` + ``trade_id`` (S02); return ``(kept, dropped)``.

    "First" is the earliest ingested, then the lowest ``_source_ref``, so the choice is the
    same on every rerun.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    order = Window.partitionBy(*MERGE_KEYS).orderBy(
        F.col("_ingested_at").asc(), F.col("_source_ref").asc()
    )
    ranked = rows.withColumn("_rank", F.row_number().over(order))
    kept = ranked.where(F.col("_rank") == 1).drop("_rank")
    dropped = ranked.where(F.col("_rank") > 1).drop("_rank")
    return kept, dropped


def to_silver(rows: DataFrame, run_id: int) -> DataFrame:
    from pyspark.sql import functions as F

    return rows.withColumn("_run_id", F.lit(run_id).cast("bigint")).select(*SILVER_COLUMNS)


@dataclass(frozen=True)
class Target:
    """A Delta table addressed by name (Databricks) or by path (local tests)."""

    name: str | None = None
    path: str | None = None

    def __post_init__(self) -> None:
        if (self.name is None) == (self.path is None):
            raise ValueError("give exactly one of name or path")

    def read(self, spark: SparkSession) -> DataFrame:
        if self.name:
            return spark.read.table(self.name)
        return spark.read.format("delta").load(str(self.path))

    def exists(self, spark: SparkSession) -> bool:
        from delta.tables import DeltaTable

        if self.name:
            return bool(spark.catalog.tableExists(self.name))
        return bool(DeltaTable.isDeltaTable(spark, str(self.path)))

    def delta(self, spark: SparkSession) -> Any:
        from delta.tables import DeltaTable

        if self.name:
            return DeltaTable.forName(spark, self.name)
        return DeltaTable.forPath(spark, str(self.path))

    def create(self, df: DataFrame, partition_by: Sequence[str] = ()) -> None:
        writer = df.limit(0).write.format("delta").mode("ignore")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        if self.name:
            writer.saveAsTable(self.name)
        else:
            writer.save(str(self.path))


def merge_into_silver(spark: SparkSession, rows: DataFrame, target: Target) -> int:
    """Insert rows silver doesn't hold yet; existing rows win. Returns rows inserted.

    The MERGE condition includes ``trade_date`` (derived from the trade time, so stable per
    trade) and limits the target to the touched dates, so Delta prunes partitions.
    """

    rows = rows.select(*SILVER_COLUMNS)
    if not target.exists(spark):
        target.create(rows, partition_by=[SILVER_PARTITION])
        if target.path:
            set_table_properties(spark, f"delta.`{target.path}`")
        elif target.name:
            set_table_properties(spark, target.name)
    dates = [r[0] for r in rows.select(SILVER_PARTITION).distinct().collect()]
    if not dates:
        return 0
    date_list = ", ".join(f"DATE'{d.isoformat()}'" for d in sorted(dates))
    cond = (
        "t.symbol = s.symbol AND t.trade_id = s.trade_id AND t.trade_date = s.trade_date "
        f"AND t.trade_date IN ({date_list})"
    )
    table = target.delta(spark)
    before = table_version(table)
    table.alias("t").merge(rows.alias("s"), cond).whenNotMatchedInsertAll().execute()
    return inserted_since(table, before)


def table_version(table: Any) -> int:
    return int(table.history(1).select("version").collect()[0][0])


def inserted_since(table: Any, version_before: int) -> int:
    """Rows inserted by the MERGE that followed ``version_before``.

    A MERGE with nothing to insert writes no new version, so an unchanged version means 0.
    """
    row = table.history(1).select("version", "operationMetrics").collect()[0]
    if int(row["version"]) == version_before:
        return 0
    return int((row["operationMetrics"] or {}).get("numTargetRowsInserted", 0))


def set_table_properties(spark: SparkSession, table_ref: str) -> None:
    props = ", ".join(f"'{k}' = '{v}'" for k, v in SILVER_TABLE_PROPERTIES.items())
    spark.sql(f"ALTER TABLE {table_ref} SET TBLPROPERTIES ({props})")


def append_quarantine(spark: SparkSession, rows: DataFrame, target: Target) -> int:
    """Add quarantine rows not already present (by ``quarantine_id``); returns rows added."""
    rows = rows.select(*QUARANTINE_COLUMNS)
    if not target.exists(spark):
        target.create(rows)
    table = target.delta(spark)
    before = table_version(table)
    (
        table.alias("t")
        .merge(rows.alias("s"), "t.quarantine_id = s.quarantine_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return inserted_since(table, before)


def bronze_from_quarantine(open_rows: DataFrame) -> DataFrame:
    """Rebuild bronze-shaped rows from quarantined ``raw_line`` values for re-validation."""
    from pyspark.sql import functions as F

    parts = F.split(F.col("raw_line"), ",", -1)
    cols = []
    for i, name in enumerate(SOURCE_COLUMNS):
        value = F.when(F.size(parts) > i, F.nullif(parts.getItem(i), F.lit("")))
        cols.append(value.cast("bigint" if name in ("trade_id", "time") else "string").alias(name))
    rescued = F.when(
        (F.size(parts) != len(SOURCE_COLUMNS))
        | (F.nullif(parts.getItem(0), F.lit("")).cast("bigint").isNull())
        | (F.nullif(parts.getItem(4), F.lit("")).cast("bigint").isNull()),
        F.to_json(F.create_map(F.lit("_corrupt_record"), F.col("raw_line"))),
    )
    return open_rows.select(
        *cols,
        F.col("symbol"),
        F.col("period"),
        F.col("_source_ref"),
        rescued.alias(RESCUED_COLUMN),
        F.current_timestamp().alias("_ingested_at"),
        F.col("quarantine_id"),
        F.col("raw_line"),
    )


@dataclass(frozen=True)
class ReprocessResult:
    examined: int
    resolved: int
    still_open: int


def reprocess(
    spark: SparkSession,
    quarantine: Target,
    silver: Target,
    run_id: int,
    rule_ids: Sequence[str] | None = None,
    parser: Any = None,
) -> ReprocessResult:
    """Re-validate open quarantine rows; rows that now pass go to silver and are resolved.

    ``parser`` optionally replaces :func:`bronze_from_quarantine` (a fixed parser after a
    format change). Rows that still fail stay ``open`` with their reason refreshed.
    """
    from pyspark.sql import functions as F

    q = quarantine.read(spark).where(F.col("status") == QuarantineStatus.OPEN.value)
    if rule_ids:
        q = q.where(F.col("rule_id").isin(list(rule_ids)))
    q = q.cache()
    examined = int(q.count())
    if not examined:
        q.unpersist()
        return ReprocessResult(0, 0, 0)
    rebuilt = (parser or bronze_from_quarantine)(q)
    classified = classify(rebuilt).cache()
    ok = passed(classified)
    kept, _ = dedup(ok)
    merge_into_silver(spark, to_silver(kept, run_id), silver)
    resolved_ids = ok.select("quarantine_id").distinct()
    resolved = int(resolved_ids.count())
    if resolved:
        (
            quarantine.delta(spark)
            .alias("t")
            .merge(resolved_ids.alias("s"), "t.quarantine_id = s.quarantine_id")
            .whenMatchedUpdate(
                set={
                    "status": F.lit(QuarantineStatus.RESOLVED.value),
                    "resolved_run_id": F.lit(run_id).cast("bigint"),
                }
            )
            .execute()
        )
    still = failed(classified).select("quarantine_id", "rule_id", "reason")
    if still.limit(1).count():
        (
            quarantine.delta(spark)
            .alias("t")
            .merge(still.alias("s"), "t.quarantine_id = s.quarantine_id")
            .whenMatchedUpdate(set={"rule_id": F.col("s.rule_id"), "reason": F.col("s.reason")})
            .execute()
        )
    classified.unpersist()
    q.unpersist()
    return ReprocessResult(examined, resolved, examined - resolved)


def discard(spark: SparkSession, quarantine: Target, ids: Sequence[str], run_id: int) -> None:
    """Mark open quarantine rows ``discarded`` (a decision that the line is not a trade)."""
    if not ids:
        return
    from pyspark.sql import functions as F

    src = spark.createDataFrame([(i,) for i in ids], "quarantine_id STRING")
    (
        quarantine.delta(spark)
        .alias("t")
        .merge(src.alias("s"), "t.quarantine_id = s.quarantine_id AND t.status = 'open'")
        .whenMatchedUpdate(
            set={
                "status": F.lit(QuarantineStatus.DISCARDED.value),
                "resolved_run_id": F.lit(run_id).cast("bigint"),
            }
        )
        .execute()
    )


def gap_counts(silver_rows: DataFrame) -> DataFrame:
    """``symbol, trade_date, trade_id_gaps`` for the given silver rows (S04)."""
    from pyspark.sql import functions as F

    return silver_rows.groupBy("symbol", "trade_date").agg(
        (F.max("trade_id") - F.min("trade_id") + 1 - F.countDistinct("trade_id")).alias(
            "trade_id_gaps"
        )
    )


def reconcile_files(
    *,
    line_counts: Mapping[str, int | None],
    bronze_rows: DataFrame,
    classified: DataFrame,
    kept: DataFrame,
    duplicates: DataFrame,
    silver: DataFrame,
) -> list[FileReconciliation]:
    """Per-file counts: ingest log lines, bronze rows, passed, quarantined, duplicates.

    ``missing_in_silver`` counts passed keys silver doesn't hold after the MERGE: a row that
    passed but never landed is silent loss.
    """
    from pyspark.sql import functions as F

    def per_file(df: DataFrame, name: str) -> dict[str, int]:
        rows = (
            df.withColumn("_file", _file_name(F.col("_source_ref")))
            .groupBy("_file")
            .agg(F.count(F.lit(1)).alias(name))
            .collect()
        )
        return {str(r["_file"]): int(r[name]) for r in rows}

    missing = kept.join(
        silver.select(*MERGE_KEYS, "trade_date"), [*MERGE_KEYS, "trade_date"], "left_anti"
    )
    b = per_file(bronze_rows, "n")
    k = per_file(kept, "n")
    q = per_file(failed(classified), "n")
    d = per_file(duplicates, "n")
    m = per_file(missing, "n")
    names = sorted(set(b) | set(k) | set(q) | set(d) | {zip_to_csv(n) for n in line_counts})
    out: list[FileReconciliation] = []
    for name in names:
        lines = line_counts.get(csv_to_zip(name))
        out.append(
            FileReconciliation(
                file_name=name,
                line_count=lines,
                bronze_rows=b.get(name, 0),
                silver_rows=k.get(name, 0),
                quarantined_rows=q.get(name, 0),
                duplicate_rows=d.get(name, 0),
                missing_in_silver=m.get(name, 0),
            )
        )
    return out


def csv_to_zip(name: str) -> str:
    return name[:-4] + ".zip" if name.endswith(".csv") else name


def zip_to_csv(name: str) -> str:
    return name[:-4] + ".csv" if name.endswith(".zip") else name


def symbol_stats(silver_rows: DataFrame, gaps: DataFrame) -> list[SymbolStats]:
    """Collect per-symbol rows, newest trade and total gaps for the run (a handful of rows)."""
    from pyspark.sql import functions as F

    agg = silver_rows.groupBy("symbol").agg(
        F.count(F.lit(1)).alias("rows"), F.max("trade_ts").alias("newest")
    )
    g = gaps.groupBy("symbol").agg(F.sum("trade_id_gaps").alias("gaps"))
    rows = agg.join(g, "symbol", "left").collect()
    return [
        SymbolStats(
            symbol=str(r["symbol"]),
            rows=int(r["rows"]),
            newest_trade=r["newest"],
            gaps=int(r["gaps"] or 0),
        )
        for r in rows
    ]


def observations_frame(spark: SparkSession, observations: Iterable[Observation]) -> DataFrame:
    return spark.createDataFrame(
        [
            (o.run_id, o.symbol, o.metric, o.value, o.expected_low, o.expected_high, o.breached)
            for o in observations
        ],
        "run_id BIGINT, symbol STRING, metric STRING, value DOUBLE, expected_low DOUBLE, "
        "expected_high DOUBLE, breached BOOLEAN",
    )


def reconciliation_frame(
    spark: SparkSession, run_id: int, results: Iterable[FileReconciliation]
) -> DataFrame:
    return spark.createDataFrame(
        [
            (
                run_id,
                r.file_name,
                r.line_count,
                r.bronze_rows,
                r.silver_rows,
                r.quarantined_rows,
                r.duplicate_rows,
                r.missing_in_silver,
                r.matches,
            )
            for r in results
        ],
        "run_id BIGINT, file_name STRING, line_count BIGINT, bronze_rows BIGINT, "
        "silver_rows BIGINT, quarantined_rows BIGINT, duplicate_rows BIGINT, "
        "missing_in_silver BIGINT, matches BOOLEAN",
    )


def today_utc() -> date:
    return datetime.now(UTC).date()
