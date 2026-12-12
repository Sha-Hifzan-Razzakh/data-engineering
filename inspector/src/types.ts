// Every response of /api/v1/inspect, named and shaped as in docs/inspector/SPEC.md section 2.
// Missing data is null (never 0). A field the engine did not record can carry a sibling "<field>_note" with
// "not_recorded" where the screen has to explain it. Times are ISO 8601 with offset; durations are *_ms.

export type RunStatus = "running" | "succeeded" | "failed" | "skipped";
/** Free text as the run's params record it: incremental, backfill, rebuild, skipped, reprocess, api, files, or null. */
export type RunMode = string;
export const KNOWN_MODES = ["incremental", "backfill", "rebuild", "skipped", "reprocess", "api", "files"];
export type QuarantineStatus = "open" | "resolved" | "discarded";
export type IntervalStatus = "pending" | "running" | "succeeded" | "no_new_data" | "failed";
export type BackfillStatus = "planned" | "running" | "succeeded" | "partial" | "failed";
export type RowsLayer = "bronze" | "silver" | "quarantine";

/** Paged lists: `page` is 1-based, `page_size` defaults to 50 (max 200). */
export interface Paged<T> {
  items: T[];
  total: number;
  page: number;
  page_size: number;
}

export interface ApiErrorBody {
  error: { code: "NOT_FOUND" | "BAD_REQUEST" | "UNAUTHORIZED" | "DB_UNAVAILABLE" | string; message: string };
}

// ------------------------------------------------------------------ GET /health
export interface Health {
  status: "ok";
  db: "ok" | "error";
  version: string;
}

// ------------------------------------------------------------------ GET /overview?days=
export interface OverviewTiles {
  pipelines: number;
  enabled_pipelines: number;
  runs: number;
  succeeded: number;
  failed: number;
  skipped: number;
  running: number;
  rows_read: number;
  rows_written: number;
  rows_quarantined: number;
  breaches: number;
  stale_entities: number;
  open_quarantine: number;
}

export interface OverviewDay {
  day: string;
  succeeded: number;
  failed: number;
  skipped: number;
  rows_written: number;
  rows_quarantined: number;
}

export interface FailingRun {
  pipeline_id: string;
  run_id: number;
  started_at: string;
  return_code: number | null;
  failed_step: string | null;
  entity: string | null;
  message: string | null;
}

export interface Freshness {
  pipeline_id: string;
  entity: string;
  last_value: string | null;
  updated_at: string | null;
  age_minutes: number | null;
  freshness_max_minutes: number | null;
  stale: boolean | null;
}

export interface Breach {
  run_id: number;
  pipeline_id: string;
  entity: string;
  metric: string;
  value: number | null;
  expected_low: number | null;
  expected_high: number | null;
  observed_at: string;
}

export interface Overview {
  days: number;
  generated_at: string;
  tiles: OverviewTiles;
  series: OverviewDay[];
  failing: FailingRun[];
  freshness: Freshness[];
  breaches: Breach[];
}

// ------------------------------------------------------------------ GET /pipelines, /pipelines/{id}
export interface LastRun {
  run_id: number;
  status: RunStatus;
  return_code: number | null;
  started_at: string;
  ended_at: string | null;
  duration_ms: number | null;
}

export interface RunCounts {
  succeeded: number;
  failed: number;
  skipped: number;
  running: number;
}

export interface ScheduleRef {
  dag_id: string;
  schedule: string | null;
  timezone: string | null;
}

export interface PipelineRow {
  pipeline_id: string;
  version: number;
  owner: string;
  description: string | null;
  enabled: boolean;
  config_hash: string;
  applied_at: string;
  entities: number;
  tags: string[] | null;
  last_run: LastRun | null;
  runs_7d: RunCounts;
  rows_written_7d: number;
  rows_quarantined_7d: number;
  open_quarantine: number | null;
  stale_entities: number;
  schedule: ScheduleRef | null;
}

export interface ConfigVersion {
  config_hash: string;
  first_run_id: number | null;
  first_seen: string | null;
  last_seen: string | null;
  runs: number;
  current: boolean;
}

export interface PipelineConfig {
  /** the config hash applied to ctl.pipeline */
  hash: string;
  /** hash of the pipeline.yaml on disk now; differs from `hash` when the file changed since it was applied */
  file_hash?: string | null;
  path: string | null;
  yaml: string | null;
  versions: ConfigVersion[];
}

export interface Watermark {
  last_value: string | null;
  last_run_id: number | null;
  updated_at: string | null;
  age_minutes: number | null;
}

export interface EntityRow {
  entity: string;
  source_table: string;
  bronze: string;
  silver: string | null;
  load_type: "full" | "watermark" | "cdc";
  primary_key: string[];
  watermark_column: string | null;
  overlap: string | null;
  source_filter: string | null;
  quarantine_table: string | null;
  enabled: boolean;
  columns: number;
  pii_columns: number;
  rules: number;
  watermark: Watermark | null;
  rows: { bronze: number | null; silver: number | null; estimated: boolean };
  open_quarantine: number | null;
}

export interface RuleRow {
  rule_id: string;
  entity: string;
  kind: string;
  expression: string;
  severity: "warn" | "error";
  action: "quarantine" | "warn" | "fail" | "fix";
  enabled: boolean;
  quarantined_7d: number | null;
}

export interface GoldTable {
  table: string;
  rows: number | null;
  estimated: boolean;
}

export interface Observability {
  freshness_max_minutes: number | null;
  volume_band: number | null;
  null_rate: string | string[] | null;
  distribution: string[];
}

export interface PipelineDetail {
  pipeline: PipelineRow;
  config: PipelineConfig;
  entities: EntityRow[];
  rules: RuleRow[];
  gold: GoldTable[];
  observability: Observability;
}

// ------------------------------------------------------------------ GET /runs, /pipelines/{id}/runs, /runs/{id}
export interface RunRow {
  run_id: number;
  pipeline_id: string;
  status: RunStatus;
  return_code: number | null;
  mode: RunMode | null;
  started_at: string;
  ended_at: string | null;
  duration_ms: number | null;
  attempts: number | null;
  retries: number | null;
  rows_read: number | null;
  rows_written: number | null;
  rows_quarantined: number | null;
  breaches: number | null;
  config_hash: string;
  config_changed: boolean;
  failed_step: string | null;
}

/** Query filters of GET /runs (a type alias, so it passes as query params). */
export type RunFilters = {
  pipeline_id?: string;
  status?: RunStatus;
  mode?: string;
  date_from?: string;
  date_to?: string;
  has_breach?: boolean;
};

export interface RunDetail extends RunRow {
  params: Record<string, unknown>;
  previous_run_id: number | null;
  next_run_id: number | null;
  previous_config_hash: string | null;
}

export interface StepRow {
  step_no: number;
  step: string;
  entity: string | null;
  status: RunStatus;
  return_code: number | null;
  rows: number | null;
  message: string | null;
  started_at: string | null;
  ended_at: string | null;
  duration_ms: number | null;
  attempt: number;
}

export interface Reconciliation {
  layer: "src" | "api" | "file" | "bronze" | "silver" | "quarantine" | "gold" | "sink" | string;
  row_count: number;
  amount_total: string | null;
  matches_source: boolean | null;
  /** which check wrote the row: the entity, or "<entity>:gold" for the gold reconciliation */
  check?: string | null;
}

export interface Window {
  from: string | null;
  to: string | null;
}

export interface RunEntity {
  entity: string;
  bronze_rows: number | null;
  quarantined: number | null;
  reconciliation: Reconciliation[];
  window: Window | null;
  window_note?: string | null;
  watermark_after: string | null;
}

export interface QualityRow {
  entity: string;
  rule_id: string;
  kind: string;
  severity: string;
  action: string;
  rows: number;
}

export interface HistoryPoint {
  run_id: number;
  value: number | null;
}

export interface RunObservation {
  entity: string;
  metric: string;
  value: number | null;
  expected_low: number | null;
  expected_high: number | null;
  breached: boolean;
  observed_at?: string | null;
  history: HistoryPoint[];
}

export interface RunReport {
  run: RunDetail;
  steps: StepRow[];
  entities: RunEntity[];
  quality: QualityRow[];
  observations: RunObservation[];
}

// ------------------------------------------------------------------ rows (run rows, entity rows)
export interface RowColumn {
  name: string;
  type: string;
  pii: boolean;
}

export interface RowsPage extends Paged<Record<string, unknown>> {
  columns: RowColumn[];
  pii_masked: boolean;
  /** the table the rows come from, and whether `total` is a pg_class estimate */
  table?: string | null;
  estimated?: boolean;
}

// ------------------------------------------------------------------ GET /pipelines/{id}/entities/{entity}
export interface ColumnMap {
  ordinal: number;
  source_columns: string[];
  target_column: string;
  target_type: string | null;
  transform: string | null;
  default_value: string | null;
  is_pii: boolean;
  references: string | null;
  on_missing: string | null;
  rule_ids: string[];
}

export interface EntityLayer {
  layer: string;
  table: string;
  rows: number | null;
  estimated: boolean;
  last_ingested_at: string | null;
}

export interface WatermarkStep {
  run_id: number;
  from: string | null;
  to: string | null;
  ended_at: string | null;
}

export interface ObservationPoint {
  run_id: number;
  observed_at: string;
  value: number | null;
  low: number | null;
  high: number | null;
  breached: boolean;
}

export interface ObservationSeries {
  metric: string;
  points: ObservationPoint[];
}

export interface QuarantineCounts {
  open: number;
  resolved: number;
  discarded: number;
}

export interface EntityDetail {
  entity: EntityRow;
  columns: ColumnMap[];
  rules: RuleRow[];
  layers: EntityLayer[];
  watermark_history: WatermarkStep[];
  observations: ObservationSeries[];
  quarantine: QuarantineCounts & { by_rule: (QuarantineCounts & { rule_id: string; oldest_open_at?: string | null })[] };
}

// ------------------------------------------------------------------ GET /quarantine, /quarantine/summary
export interface QuarantineRow {
  pipeline_id: string;
  entity: string;
  table: string;
  /** null for P2 quarantine tables (they have no id column) */
  quarantine_id: number | null;
  rule_id: string | null;
  failed_rules: string[];
  status: QuarantineStatus;
  run_id: number | null;
  quarantined_at: string | null;
  resolved_run_id: number | null;
  key: Record<string, unknown>;
  reason: string | null;
}

export interface QuarantineSummaryRow extends QuarantineCounts {
  pipeline_id: string;
  entity: string;
  rule_id: string | null;
  oldest_open_at: string | null;
}

export interface QuarantineSummary {
  by_rule: QuarantineSummaryRow[];
}

// ------------------------------------------------------------------ GET /backfills, /backfills/{id}
export interface Backfill {
  backfill_id: number;
  dag_id: string;
  from_date: string;
  to_date: string;
  status: BackfillStatus;
  requested_by: string;
  requested_at: string;
  started_at: string | null;
  finished_at: string | null;
  intervals_total: number;
  intervals_succeeded: number;
  intervals_failed: number;
  duplicate_keys: number | null;
  timezone?: string | null;
  max_parallel?: number | null;
  notes?: string | null;
  counts: Record<IntervalStatus, number>;
}

export interface BackfillInterval {
  interval_start: string;
  interval_end: string;
  status: IntervalStatus;
  return_code: number | null;
  attempts: number;
  started_at: string | null;
  finished_at: string | null;
  duration_ms: number | null;
  error: string | null;
}

export interface BackfillDetail extends Backfill {
  intervals: BackfillInterval[];
}

// ------------------------------------------------------------------ GET /schedules
export interface ScheduleTask {
  task_id: string;
  callable: string;
  depends_on: string[];
}

export interface Schedule {
  dag_id: string;
  description: string | null;
  /** null for asset-triggered DAGs (see schedule_assets) */
  schedule: string | null;
  schedule_assets?: string[] | null;
  timezone: string | null;
  tags: string[] | null;
  tasks: ScheduleTask[];
  pipelines: string[];
}
