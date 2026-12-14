"""Bronze layer for Binance spot trades (E1-PR-21).

Flow on Databricks (task ``bronze_autoloader``):

1. Verified ZIPs in the landing volume are unzipped to a CSV staging folder
   (:func:`extract_csvs`), written under a temporary name and renamed.
2. Auto Loader reads new CSVs with an explicit schema (:func:`read_stream`), and
   :func:`add_bronze_columns` adds symbol, period, ``_source_ref``, ``_run_id`` and the
   ingest time. Header lines are dropped; any column beyond the seven lands in
   ``_rescued_data``.
3. :func:`write_stream` appends to ``<catalog>.bronze.binance__trades`` with an
   ``availableNow`` trigger. The Auto Loader checkpoint records every processed file, so
   rerunning the task never loads a file twice.
4. After the stream commits, processed CSVs and their ZIPs move to the archive folder
   (:func:`archive_files`).

Auto Loader (``cloudFiles``) exists only on Databricks. Everything that decides what a row
looks like (schema, header handling, path parsing, rescued data) is a plain function over a
DataFrame, so local Spark tests exercise it through :func:`read_batch` and
:func:`load_batch`, a batch fallback that skips files already present by ``_source_ref``.
"""

from __future__ import annotations

import os
import re
import shutil
import zipfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pyspark is an optional extra; import it only where it is used
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

SOURCE_COLUMNS: tuple[str, ...] = (
    "trade_id",
    "price",
    "qty",
    "quote_qty",
    "time",
    "is_buyer_maker",
    "is_best_match",
)
# Prices and quantities stay text so nothing is rounded before silver; only ids and time are
# read as numbers (P3 columns tab, Bronze).
SOURCE_SCHEMA_DDL = (
    "trade_id BIGINT, price STRING, qty STRING, quote_qty STRING, time BIGINT, "
    "is_buyer_maker STRING, is_best_match STRING"
)
RESCUED_COLUMN = "_rescued_data"
CORRUPT_COLUMN = "_corrupt_record"  # local Spark only; Databricks fills _rescued_data itself
PARTITION_COLUMNS: tuple[str, ...] = ("symbol", "_ingest_date")
BRONZE_COLUMNS: tuple[str, ...] = (
    *SOURCE_COLUMNS,
    "symbol",
    "period",
    "_source_ref",
    "_source_line",
    RESCUED_COLUMN,
    "_run_id",
    "_ingested_at",
    "_ingest_date",
)

_FILE_RE = re.compile(
    r"(?P<symbol>[A-Z0-9]{5,20})-trades-(?P<period>\d{4}-\d{2}(?:-\d{2})?)\.(?:csv|zip)$"
)
_FILE_RE_SQL = r"([A-Z0-9]{5,20})-trades-(\d{4}-\d{2}(?:-\d{2})?)\.csv$"
_NUMERIC_SQL = r"^\s*-?[0-9]+(\.[0-9]+)?\s*$"


@dataclass(frozen=True)
class BronzePaths:
    """Every location the bronze task reads or writes, derived from the catalog."""

    catalog: str
    volume: str | None = None  # override for tests; default /Volumes/<catalog>/bronze/landing

    def __post_init__(self) -> None:
        if not re.match(r"^[a-z][a-z0-9_]*$", self.catalog):
            raise ValueError(f"invalid catalog name: {self.catalog!r}")

    @property
    def root(self) -> str:
        return (self.volume or f"/Volumes/{self.catalog}/bronze/landing").rstrip("/")

    @property
    def zip_root(self) -> str:
        """Verified ZIPs from the landing task: ``<root>/binance/<symbol>/<period>/``."""
        return f"{self.root}/binance"

    @property
    def csv_root(self) -> str:
        """Unzipped CSVs Auto Loader reads: ``<root>/binance_csv/<symbol>/<period>/``."""
        return f"{self.root}/binance_csv"

    @property
    def archive_root(self) -> str:
        return f"{self.root}/binance_archive"

    @property
    def checkpoint(self) -> str:
        return f"{self.root}/_checkpoints/binance__trades"

    @property
    def schema_location(self) -> str:
        return f"{self.root}/_schemas/binance__trades"

    @property
    def table(self) -> str:
        return f"{self.catalog}.bronze.binance__trades"


def parse_file_name(path: str) -> tuple[str, str]:
    """Return ``(symbol, period)`` from a trades CSV or ZIP path."""
    match = _FILE_RE.search(path)
    if match is None:
        raise ValueError(f"not a Binance trades file name: {path!r}")
    return match["symbol"], match["period"]


def strip_uri(path: str) -> str:
    """``file:/x``, ``dbfs:/x`` and ``file:///x`` become ``/x`` so Python can open them."""
    for prefix in ("file://", "file:", "dbfs:"):
        if path.startswith(prefix):
            path = path[len(prefix) :]
            break
    return "/" + path.lstrip("/")


def autoloader_options(paths: BronzePaths) -> dict[str, str]:
    """Auto Loader options for trade CSVs.

    The schema is passed explicitly (``SOURCE_SCHEMA_DDL``), so no inference or schema hints
    are needed. ``schemaEvolutionMode=rescue`` never changes the table schema: a column
    beyond the seven goes to ``_rescued_data``, which the drift rule reads (P3 tab).
    """
    return {
        "cloudFiles.format": "csv",
        "cloudFiles.schemaLocation": paths.schema_location,
        "cloudFiles.schemaEvolutionMode": "rescue",
        "cloudFiles.inferColumnTypes": "false",
        "cloudFiles.includeExistingFiles": "true",
        "rescuedDataColumn": RESCUED_COLUMN,
        "header": "false",  # files may or may not carry one; header lines are filtered out
        "mode": "PERMISSIVE",
        "pathGlobFilter": "*.csv",
        "recursiveFileLookup": "true",
    }


def csv_target(zip_path: Path, csv_root: Path) -> Path:
    symbol, period = parse_file_name(zip_path.name)
    return csv_root / symbol / period / zip_path.name.replace(".zip", ".csv")


def zip_for_csv(csv_path: str, zip_root: str) -> str:
    """Landing path of the ZIP a staged CSV came from (same ``<symbol>/<period>/`` layout)."""
    symbol, period = parse_file_name(csv_path)
    name = Path(strip_uri(csv_path)).name.replace(".csv", ".zip")
    return f"{zip_root.rstrip('/')}/{symbol}/{period}/{name}"


def extract_csvs(zip_paths: Iterable[Path], csv_root: Path) -> list[Path]:
    """Unzip each trades ZIP to ``<csv_root>/<symbol>/<period>/<name>.csv``.

    Writes to a hidden temporary name, then renames, so Auto Loader (which ignores names
    starting with a dot) never sees a half-written file. A CSV that already exists is left
    alone, which makes reruns safe. Returns the CSV paths, new or existing.
    """
    written: list[Path] = []
    for zip_path in zip_paths:
        target = csv_target(zip_path, csv_root)
        if target.exists():
            written.append(target)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zip_path) as archive:
            members = [n for n in archive.namelist() if n.endswith(".csv")]
            if len(members) != 1:
                raise ValueError(f"{zip_path.name}: expected one CSV, found {len(members)}")
            staging = target.parent / f".{target.name}.tmp"
            with archive.open(members[0]) as src, staging.open("wb") as dst:
                shutil.copyfileobj(src, dst, length=1 << 20)
        os.replace(staging, target)
        written.append(target)
    return written


def archive_files(paths: Iterable[str], from_root: str, to_root: str) -> list[Path]:
    """Move processed files under ``from_root`` to the same relative place under ``to_root``.

    Missing files are skipped (a rerun after a partial archive). Returns the new paths.
    """
    src_root, dst_root = Path(strip_uri(from_root)), Path(strip_uri(to_root))
    moved: list[Path] = []
    for raw in paths:
        source = Path(strip_uri(raw))
        if not source.exists():
            continue
        target = dst_root / source.relative_to(src_root)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(source), str(target))
        moved.append(target)
    return moved


def rescue_from_corrupt(df: DataFrame) -> DataFrame:
    """Local-Spark stand-in for Auto Loader's rescued data column.

    Plain Spark puts malformed lines in ``_corrupt_record``. Extra fields become JSON
    ``{"_c7": ..., "_c8": ...}`` (Auto Loader's naming for unnamed columns); any other
    malformed line becomes ``{"_corrupt_record": "<line>"}``.
    """
    from pyspark.sql import functions as F

    if CORRUPT_COLUMN not in df.columns:
        return df if RESCUED_COLUMN in df.columns else df.withColumn(RESCUED_COLUMN, F.lit(None))
    tokens = F.split(F.col(CORRUPT_COLUMN), ",")
    width = len(SOURCE_COLUMNS)
    extra = F.map_from_arrays(
        F.transform(
            F.sequence(F.lit(width), F.size(tokens) - 1), lambda i: F.concat(F.lit("_c"), i)
        ),
        F.slice(tokens, width + 1, F.size(tokens) - width),
    )
    rescued = (
        F.when(F.col(CORRUPT_COLUMN).isNull(), F.lit(None))
        .when(F.size(tokens) > width, F.to_json(extra))
        .otherwise(F.to_json(F.create_map(F.lit(CORRUPT_COLUMN), F.col(CORRUPT_COLUMN))))
    )
    return df.withColumn(RESCUED_COLUMN, rescued).drop(CORRUPT_COLUMN)


def add_bronze_columns(df: DataFrame, run_id: int) -> DataFrame:
    """Add path-derived and audit columns, drop header lines, and order the columns.

    Expects the source columns plus ``_rescued_data``; reads the file path from the hidden
    ``_metadata`` column, which both Auto Loader and local file sources provide.
    """
    from pyspark.sql import functions as F

    with_ref = df.withColumn("_source_ref", F.col("_metadata.file_path"))
    file_name = F.regexp_extract(F.col("_source_ref"), _FILE_RE_SQL, 0)
    is_header = (
        F.col("trade_id").isNull()
        & F.col("time").isNull()
        & ~F.coalesce(F.col("price"), F.lit("")).rlike(_NUMERIC_SQL)
    )
    out = (
        with_ref.where(~is_header)
        .withColumn("symbol", F.regexp_extract(file_name, _FILE_RE_SQL, 1))
        .withColumn("period", F.regexp_extract(file_name, _FILE_RE_SQL, 2))
        .withColumn("_source_line", F.lit(None).cast("bigint"))  # not exposed by Auto Loader
        .withColumn("_run_id", F.lit(run_id).cast("bigint"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingest_date", F.to_date(F.col("_ingested_at")))
    )
    return out.select(*BRONZE_COLUMNS)


def read_stream(spark: SparkSession, paths: BronzePaths) -> DataFrame:
    """Auto Loader stream over the CSV staging folder (Databricks only)."""
    return (
        spark.readStream.format("cloudFiles")
        .options(**autoloader_options(paths))
        .schema(SOURCE_SCHEMA_DDL)
        .load(paths.csv_root)
        .select("*", "_metadata")
    )


def write_stream(df: DataFrame, paths: BronzePaths) -> StreamingQuery:
    """Append to the bronze table once over everything new, then stop (``availableNow``)."""
    return (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", paths.checkpoint)
        .partitionBy(*PARTITION_COLUMNS)
        .trigger(availableNow=True)
        .toTable(paths.table)
    )


def read_batch(spark: SparkSession, source: str) -> DataFrame:
    """Batch read of trade CSVs with the bronze schema (local tests and reprocessing)."""
    return rescue_from_corrupt(
        spark.read.schema(f"{SOURCE_SCHEMA_DDL}, {CORRUPT_COLUMN} STRING")
        .options(
            header="false",
            mode="PERMISSIVE",
            columnNameOfCorruptRecord=CORRUPT_COLUMN,
            pathGlobFilter="*.csv",
            recursiveFileLookup="true",
        )
        .csv(source)
        .select("*", "_metadata")
    )


def load_batch(
    spark: SparkSession, source: str, target: str, run_id: int, fmt: str = "delta"
) -> int:
    """Append files under ``source`` that ``target`` doesn't hold yet; return rows appended.

    The batch fallback for Auto Loader's checkpoint: files already loaded are recognised by
    ``_source_ref`` and skipped, so loading the same files twice adds no rows.
    """
    from pyspark.errors import AnalysisException

    incoming = add_bronze_columns(read_batch(spark, source), run_id)
    try:
        loaded = spark.read.format(fmt).load(target).select("_source_ref").distinct()
        incoming = incoming.join(loaded, "_source_ref", "left_anti")
    except AnalysisException:  # target doesn't exist yet
        pass
    incoming = incoming.select(*BRONZE_COLUMNS).cache()
    count = int(incoming.count())
    if count:
        incoming.write.format(fmt).mode("append").partitionBy(*PARTITION_COLUMNS).save(target)
    incoming.unpersist()
    return count


def loaded_files(rows: Iterable[Any]) -> list[str]:
    """CSV paths from ``_source_ref`` rows (``Row`` objects or plain strings)."""
    refs = {r if isinstance(r, str) else r["_source_ref"] for r in rows}
    return sorted(strip_uri(ref) for ref in refs)
