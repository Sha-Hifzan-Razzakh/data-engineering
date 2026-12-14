"""Pydantic response models for the inspector API: the shapes of docs/inspector/SPEC.md §2.

Models forbid extra fields, so a read-model change that adds or renames a key fails the API
tests instead of silently disappearing from responses. Times are ISO 8601 strings with an
offset, durations ``*_ms`` integers; ``null`` means the engine did not record the value.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field

Number = int | float


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class ErrorBody(_Model):
    code: str
    message: str


class Error(_Model):
    error: ErrorBody


class Health(_Model):
    status: str
    db: str
    version: str


# --- overview ---------------------------------------------------------------------------------


class Tiles(_Model):
    pipelines: int
    enabled_pipelines: int
    runs: int
    succeeded: int
    failed: int
    skipped: int
    running: int
    rows_read: int
    rows_written: int
    rows_quarantined: int
    breaches: int
    stale_entities: int
    open_quarantine: int


class SeriesDay(_Model):
    day: str
    succeeded: int
    failed: int
    skipped: int
    rows_written: int
    rows_quarantined: int


class FailingRun(_Model):
    pipeline_id: str
    run_id: int
    started_at: str
    return_code: int | None
    failed_step: str | None
    entity: str | None
    message: str | None


class Freshness(_Model):
    pipeline_id: str
    entity: str
    last_value: str | None
    updated_at: str | None
    age_minutes: int | None
    freshness_max_minutes: Number | None
    stale: bool | None


class Breach(_Model):
    run_id: int
    pipeline_id: str
    entity: str
    metric: str
    value: float | None
    expected_low: float | None
    expected_high: float | None
    observed_at: str


class Overview(_Model):
    days: int
    generated_at: str
    tiles: Tiles
    series: list[SeriesDay]
    failing: list[FailingRun]
    freshness: list[Freshness]
    breaches: list[Breach]


# --- pipelines --------------------------------------------------------------------------------


class LastRun(_Model):
    run_id: int
    status: str
    return_code: int | None
    started_at: str
    ended_at: str | None
    duration_ms: int | None


class RunCounts(_Model):
    succeeded: int
    failed: int
    skipped: int
    running: int


class Schedule(_Model):
    dag_id: str
    schedule: str | None
    timezone: str | None


class PipelineRow(_Model):
    pipeline_id: str
    version: int
    owner: str
    description: str | None
    enabled: bool
    config_hash: str
    applied_at: str
    entities: int
    tags: list[str] | None
    last_run: LastRun | None
    runs_7d: RunCounts
    rows_written_7d: int
    rows_quarantined_7d: int
    open_quarantine: int | None
    stale_entities: int
    schedule: Schedule | None


class PipelineList(_Model):
    items: list[PipelineRow]


class ConfigVersion(_Model):
    config_hash: str
    first_run_id: int | None
    first_seen: str | None
    last_seen: str | None
    runs: int
    current: bool


class ConfigInfo(_Model):
    hash: str
    path: str | None
    yaml: str | None
    file_hash: str | None
    versions: list[ConfigVersion]


class EntityWatermark(_Model):
    last_value: str | None
    last_run_id: int | None
    updated_at: str
    age_minutes: int | None


class EntityRowCounts(_Model):
    bronze: int | None
    silver: int | None
    estimated: bool


class EntityRow(_Model):
    entity: str
    source_table: str
    bronze: str
    silver: str | None
    load_type: str
    primary_key: list[str]
    watermark_column: str | None
    overlap: str
    source_filter: str | None
    quarantine_table: str | None
    enabled: bool
    columns: int
    pii_columns: int
    rules: int
    watermark: EntityWatermark | None
    rows: EntityRowCounts
    open_quarantine: int | None


class Rule(_Model):
    rule_id: str
    entity: str
    kind: str
    expression: str
    severity: str
    action: str
    enabled: bool
    quarantined_7d: int | None


class GoldTable(_Model):
    table: str
    rows: int | None
    estimated: bool


class Observability(_Model):
    freshness_max_minutes: Number | None
    volume_band: Number | None
    null_rate: str | list[str] | None
    distribution: list[str] | None


class PipelineDetail(_Model):
    pipeline: PipelineRow
    config: ConfigInfo
    entities: list[EntityRow]
    rules: list[Rule]
    gold: list[GoldTable]
    observability: Observability


# --- runs -------------------------------------------------------------------------------------


class RunRow(_Model):
    run_id: int
    pipeline_id: str
    status: str
    return_code: int | None
    mode: str | None
    started_at: str
    ended_at: str | None
    duration_ms: int | None
    attempts: int | None
    retries: int | None
    rows_read: int
    rows_written: int
    rows_quarantined: int
    breaches: int
    config_hash: str | None
    config_changed: bool
    failed_step: str | None


class RunPage(_Model):
    items: list[RunRow]
    total: int
    page: int
    page_size: int


class RunDetail(RunRow):
    params: dict[str, Any]
    previous_run_id: int | None
    next_run_id: int | None
    previous_config_hash: str | None


class Step(_Model):
    step_no: int
    step: str
    entity: str | None
    status: str
    return_code: int | None
    rows: int | None
    message: str | None
    started_at: str
    ended_at: str | None
    duration_ms: int | None
    attempt: int


class Reconciliation(_Model):
    layer: str
    row_count: int
    amount_total: str | None
    matches_source: bool | None
    check: str = Field(description="the ctl.reconciliation entity, e.g. transaction:gold")


class Window(_Model):
    from_: str | None = Field(alias="from")
    to: str | None


class RunEntity(_Model):
    entity: str
    bronze_rows: int | None
    quarantined: int | None
    reconciliation: list[Reconciliation]
    window: Window | None
    window_note: str | None
    watermark_after: str | None


class Quality(_Model):
    entity: str
    rule_id: str
    kind: str | None
    severity: str | None
    action: str | None
    rows: int


class HistoryPoint(_Model):
    run_id: int
    value: float | None


class RunObservation(_Model):
    entity: str
    metric: str
    value: float | None
    expected_low: float | None
    expected_high: float | None
    breached: bool
    observed_at: str
    history: list[HistoryPoint]


class RunReport(_Model):
    run: RunDetail
    steps: list[Step]
    entities: list[RunEntity]
    quality: list[Quality]
    observations: list[RunObservation]


class Column(_Model):
    name: str
    type: str
    pii: bool


class RowsPage(_Model):
    items: list[dict[str, Any]]
    total: int
    page: int
    page_size: int
    columns: list[Column]
    pii_masked: bool
    table: str | None
    estimated: bool


# --- entity -----------------------------------------------------------------------------------


class ColumnMap(_Model):
    ordinal: int
    source_columns: list[str]
    target_column: str
    target_type: str | None
    transform: str | None
    default_value: str | None
    is_pii: bool
    references: str | None
    on_missing: str | None
    rule_ids: list[str]


class LayerInfo(_Model):
    layer: str
    table: str
    rows: int | None
    estimated: bool
    last_ingested_at: str | None


class WatermarkStep(_Model):
    run_id: int
    from_: str | None = Field(alias="from")
    to: str | None
    ended_at: str | None


class ObservationPoint(_Model):
    run_id: int
    observed_at: str
    value: float | None
    low: float | None
    high: float | None
    breached: bool


class ObservationSeries(_Model):
    metric: str
    points: list[ObservationPoint]


class RuleCounts(_Model):
    rule_id: str
    open: int
    resolved: int
    discarded: int
    oldest_open_at: str | None


class EntityQuarantine(_Model):
    open: int | None
    resolved: int | None
    discarded: int | None
    by_rule: list[RuleCounts]


class EntityDetail(_Model):
    entity: EntityRow
    columns: list[ColumnMap]
    rules: list[Rule]
    layers: list[LayerInfo]
    watermark_history: list[WatermarkStep]
    observations: list[ObservationSeries]
    quarantine: EntityQuarantine


# --- quarantine -------------------------------------------------------------------------------


class QuarantineItem(_Model):
    pipeline_id: str
    entity: str
    table: str
    quarantine_id: int | None
    rule_id: str
    failed_rules: list[str]
    status: str
    run_id: int
    quarantined_at: str
    resolved_run_id: int | None
    key: dict[str, Any]
    reason: str


class QuarantinePage(_Model):
    items: list[QuarantineItem]
    total: int
    page: int
    page_size: int
    pii_masked: bool


class SummaryRow(RuleCounts):
    pipeline_id: str
    entity: str


class QuarantineSummary(_Model):
    by_rule: list[SummaryRow]


# --- backfills and schedules ------------------------------------------------------------------


class IntervalCounts(_Model):
    pending: int
    running: int
    succeeded: int
    no_new_data: int
    failed: int


class Backfill(_Model):
    backfill_id: int
    dag_id: str
    from_date: str
    to_date: str
    status: str
    requested_by: str
    requested_at: str
    started_at: str | None
    finished_at: str | None
    intervals_total: int
    intervals_succeeded: int
    intervals_failed: int
    duplicate_keys: int | None
    timezone: str
    max_parallel: int
    notes: str | None
    counts: IntervalCounts


class BackfillList(_Model):
    items: list[Backfill]


class Interval(_Model):
    interval_start: str
    interval_end: str
    status: str
    return_code: int | None
    attempts: int
    started_at: str | None
    finished_at: str | None
    duration_ms: int | None
    error: str | None


class BackfillDetail(Backfill):
    intervals: list[Interval]


class Task(_Model):
    task_id: str
    callable: str | None
    depends_on: list[str]


class Dag(_Model):
    dag_id: str
    description: str | None
    schedule: str | None
    schedule_assets: list[str] | None
    timezone: str | None
    tags: list[str]
    tasks: list[Task]
    pipelines: list[str]


class ScheduleList(_Model):
    items: list[Dag]
