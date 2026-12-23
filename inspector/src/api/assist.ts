// The typed client of /api/v1/assist (docs/assist/SPEC.md section 10). Shapes as ASSIST-06 returns them; key order
// inside answer/plan/checks may vary, extra keys are kept. Same error envelope and X-API-Key as /api/v1/inspect.
// POSTs (ask, re-run, run a recipe or a query) go through here too: the Inspector's own client is GET only.
// With VITE_FIXTURES=1 the GETs are answered from src/fixtures/assist/*.json and every POST is refused.
import { ApiError, FIXTURES, getApiKey, query, type Params } from "../api";
import type { Paged } from "../types";

export const ASSIST_API = "/api/v1/assist";
/** Sent with recipe runs from these pages, so the run is recorded as triggered_by "ui". */
export const CALLER_HEADER = "X-Assist-Caller";

// ---------------------------------------------------------------- shared pieces
export type AnalysisStatus = "answered" | "partial" | "no_answer" | "flagged" | "error";
export const ANALYSIS_STATUSES: AnalysisStatus[] = ["answered", "partial", "no_answer", "flagged", "error"];
export type SourceKind = "query" | "mart" | "doc";
/** "sql": model-written, read-only SQL (ASSIST-10), only when no named query or recipe fits. */
export type StepKind = "query" | "recipe" | "docs" | "sql";
export type RecipeRunStatus = "running" | "succeeded" | "failed";
export type TriggeredBy = "ui" | "api" | "cli" | "airflow" | "agent" | string;
export type Cell = string | number | boolean | null;
export type JsonObject = Record<string, unknown>;

/** The time stamps every piece of evidence carries (SPEC section 4): when it was read, how fresh its data was. */
export interface AsOf {
  analysed_at: string | null;
  data_as_of: string | null;
  business_as_of: string | null;
  run_ids: number[];
}

// ---------------------------------------------------------------- analyses
export interface Claim {
  text: string;
  sources: string[];
  /** e.g. "unsupported_figure:12.5" */
  issues: string[];
}

export interface Answer {
  status: AnalysisStatus | string;
  text: string;
  claims: Claim[];
  used_labels: string[];
  model: string | null;
  prompt_version: string | null;
}

export interface PlanStep {
  kind: StepKind | string;
  name: string;
  params: JsonObject;
  reason: string;
}

export interface FigureCheck {
  figure: string;
  norm: string;
  /** index into answer.claims */
  claim: number | null;
  supported: boolean;
  /** `row` is 0-based in the source's stored rows */
  found_in: { label: string; row: number | null; column: string | null } | null;
  found_elsewhere: unknown;
}

export interface Checks {
  citations: JsonObject | null;
  figures: FigureCheck[];
  figures_ok: boolean;
  attempts: number;
  tokens_estimated: boolean;
  status: string;
  planner: "rules" | "llm" | "llm>rules" | "replay" | string;
  plan_problems: string[];
  skipped_steps: { kind: string; name: string; reason: string }[];
  step_errors: { node: string; step: string | null; error: string }[];
  /** `generated`: the rows of model-written SQL (ASSIST-10; absent in older analyses). */
  evidence: { label: string; kind: SourceKind; reused: boolean | null; generated?: boolean }[];
  as_of: { data_as_of_min: string | null; data_as_of_max: string | null; business_as_of_max: string | null; run_ids: number[] };
  reason?: string;
}

export interface Source {
  label: string;
  kind: SourceKind;
  name: string;
  params: JsonObject;
  columns: string[] | null;
  rows: Cell[][] | null;
  row_count: number | null;
  truncated: boolean;
  analysed_at: string | null;
  data_as_of: string | null;
  business_as_of: string | null;
  run_ids: number[];
  recipe_run_id: number | null;
  doc_key: string | null;
  doc_version: string | null;
  section: string | null;
  commit_sha: string | null;
  text: string | null;
}

export interface RetrievalHit {
  rank: number;
  score: number;
  doc_key: string;
  section: string | null;
  chunk_id: string;
}

export interface RetrievalSearch {
  question?: string;
  strategy?: string;
  configured_strategy?: string;
  collection?: string;
  score_kind?: string;
  top_k?: number;
  ms?: number;
  stages?: Record<string, RetrievalHit[]>;
  selected?: string[];
  dropped?: { count: number; reason: string }[];
  rerank?: { applied: boolean; fallback: boolean; error: string | null };
  identifiers?: Record<string, string[]>;
  [k: string]: unknown;
}

export interface Usage {
  tokens_in?: number;
  tokens_out?: number;
  cost_usd?: number;
  estimated?: boolean;
  latency_ms?: number;
  [k: string]: unknown;
}

export interface Trace {
  trace_schema: number;
  kind: string;
  recorded_at: string;
  query: { question: string; standalone_question: string; requested_as_of?: string | null; condense?: JsonObject };
  plan: { steps: PlanStep[]; problems: string[] };
  evidence: JsonObject[];
  as_of: JsonObject;
  retrieval?: { searches: RetrievalSearch[] };
  contract: {
    prompt_version: string | null;
    system: string;
    user: string;
    prompt_sha256: string | null;
    raw_outputs: string[];
    attempts: number;
    [k: string]: unknown;
  };
  verification: { citations: JsonObject | null; figures: FigureCheck[] };
  usage: Usage;
  answer: JsonObject;
  timings_ms: Partial<Record<"condense" | "plan" | "gather" | "analyse" | "answer" | "check", number>> & Record<string, number>;
  planner: {
    planner: string;
    steps: PlanStep[];
    problems: string[];
    prompt_version: string | null;
    prompt_sha256: string | null;
    raw: string | null;
    usage: Usage | null;
    error: string | null;
    ms: number | null;
  };
  steps: { skipped: JsonObject[]; errors: JsonObject[] };
  /** Model-written SQL steps (ASSIST-10): every attempt of each, and whether one ran. */
  sql?: SqlRun[];
  usage_total: Usage;
  config_hash: string;
  [k: string]: unknown;
}

export interface Analysis {
  analysis_id: string;
  conversation_id: string | null;
  question: string;
  standalone_question: string;
  status: AnalysisStatus;
  answer: Answer;
  plan: PlanStep[];
  checks: Checks;
  requested_as_of: string | null;
  analysed_at: string;
  data_as_of_min: string | null;
  data_as_of_max: string | null;
  business_as_of_max: string | null;
  model: string | null;
  prompt_version: string | null;
  config_hash: string | null;
  latency_ms: number | null;
  tokens_in: number | null;
  tokens_out: number | null;
  cost_usd: number | null;
  rerun_of: string | null;
  /** ids, oldest first */
  reruns: string[];
  error: string | null;
  run_ids: number[];
  sources: Source[];
  trace: Trace | null;
}

export interface AnalysisItem {
  analysis_id: string;
  conversation_id: string | null;
  question: string;
  standalone_question: string;
  status: AnalysisStatus;
  answer_text: string | null;
  requested_as_of: string | null;
  analysed_at: string;
  data_as_of_min: string | null;
  data_as_of_max: string | null;
  business_as_of_max: string | null;
  model: string | null;
  latency_ms: number | null;
  cost_usd: number | null;
  rerun_of: string | null;
  source_count: number;
}

export type AnalysisFilters = {
  q?: string;
  status?: string;
  pipeline_id?: string;
  run_id?: number | string;
  /** a date (whole UTC day) or a timestamp, inclusive */
  from?: string;
  to?: string;
};

export interface AskBody {
  question: string;
  conversation_id?: string;
  as_of?: string;
  allow_recipe_runs?: boolean;
  /** May the plan fall back to model-written SQL; refused (400) while health.sql.enabled is false. */
  allow_sql?: boolean;
}

// ---------------------------------------------------------------- compare
export interface CompareSide {
  analysis_id: string;
  question: string;
  status: AnalysisStatus;
  analysed_at: string;
  requested_as_of: string | null;
  data_as_of_min: string | null;
  data_as_of_max: string | null;
  business_as_of_max: string | null;
  answer_text: string | null;
  rerun_of: string | null;
}

export interface Changed<T> {
  a: T;
  b: T;
  changed: boolean;
}

export type RowDict = Record<string, Cell>;

export interface RowDiff {
  key: string[];
  added: RowDict[];
  removed: RowDict[];
  changed: { key: RowDict; cells: Record<string, { old: Cell; new: Cell }> }[];
  counts: { added: number; removed: number; changed: number; unchanged: number };
  /** the lists are capped (200 each) */
  partial: boolean;
}

export interface CompareSource {
  kind: SourceKind;
  name: string;
  params: JsonObject;
  label_a: string | null;
  label_b: string | null;
  match: "both" | "only_a" | "only_b";
  changed: boolean;
  // D and M
  data_as_of?: Changed<string | null>;
  business_as_of?: Changed<string | null>;
  analysed_at?: Changed<string | null>;
  row_count?: { a: number | null; b: number | null };
  recipe_run_id?: { a: number | null; b: number | null };
  diff?: RowDiff | null;
  // S
  doc_version?: Changed<string | null>;
  text_changed?: boolean;
}

export interface Comparison {
  a: CompareSide;
  b: CompareSide;
  answer_changed: boolean;
  status_changed: boolean;
  sources: CompareSource[];
  summary: { sources: number; sources_changed: number; rows_added: number; rows_removed: number; rows_changed: number };
}

export interface Conversation {
  conversation_id: string;
  title: string | null;
  created_at: string;
  updated_at: string;
  messages: { seq: number; role: "user" | "assistant"; text: string; analysis_id: string | null; created_at: string }[];
}

// ---------------------------------------------------------------- queries, recipes, marts
/** A pydantic JSON schema (model_json_schema()): `properties` per param, `anyOf [X, null]` for optional ones. */
export interface JsonSchema {
  type?: string | string[];
  title?: string;
  description?: string;
  properties?: Record<string, JsonSchema>;
  required?: string[];
  additionalProperties?: boolean | JsonSchema;
  anyOf?: JsonSchema[];
  enum?: (string | number)[];
  format?: string;
  pattern?: string;
  default?: unknown;
  minimum?: number;
  maximum?: number;
  exclusiveMinimum?: number;
  exclusiveMaximum?: number;
  items?: JsonSchema;
  [k: string]: unknown;
}

export interface QuerySpec {
  name: string;
  description: string;
  grain: string;
  columns: string[];
  sources: string[];
  params_schema: JsonSchema;
}

export interface QueryResult {
  name: string;
  params: JsonObject;
  columns: string[];
  rows: Cell[][];
  row_count: number;
  truncated: boolean;
  as_of: AsOf;
  sql_sha256: string;
  missing_sources: string[];
  /** Only for model-written SQL (name "free_sql"): the validated statement that ran. */
  generated_sql?: string;
}

// ---------------------------------------------------------------- model-written SQL (ASSIST-10)
/** The name of a D source / QueryResult whose rows come from SQL a model wrote. */
export const FREE_SQL = "free_sql";

export interface SqlColumn {
  name: string;
  type: string;
  description: string | null;
  pii: boolean;
}

export interface SqlTable {
  name: string;
  kind: string;
  description: string | null;
  rows_estimate: number | null;
  primary_key: string[];
  joins: string[];
  columns: SqlColumn[];
}

/** GET /sql/schema: what model-written SQL may read (the context the model sees). */
export interface SqlSchema {
  allow: string[];
  built_at: string;
  sha256: string;
  tables: SqlTable[];
  text: string;
}

export interface SqlAttempt {
  sql: string;
  explanation: string;
  valid: boolean;
  problems: string[];
  error: string | null;
  rows: number | null;
}

/** One model-written SQL step in the trace. */
export interface SqlRun {
  question: string;
  sql: string | null;
  ran: boolean;
  rows: number | null;
  failure: "no_sql" | "rejected" | "database" | "model" | null;
  error: string | null;
  replayed: boolean;
  prompt_version: string | null;
  model: string | null;
  attempts: SqlAttempt[];
  usage: Usage;
}

/** POST /sql/generate: the model's query and the validator's verdict; nothing ran. */
export interface SqlGenerated {
  question: string;
  sql: string;
  explanation: string;
  valid: boolean;
  problems: string[];
  tables: string[];
  attempts: SqlAttempt[];
  model: string | null;
  prompt_version: string | null;
}

export interface RecipeInput {
  name: string;
  params: JsonObject;
  row_count: number | null;
  truncated: boolean;
  analysed_at: string | null;
  data_as_of: string | null;
  business_as_of: string | null;
  sql_sha256: string | null;
  rows_sha256: string | null;
  missing_sources: string[];
}

export interface RecipeRun {
  recipe_run_id: number;
  recipe: string;
  version: string;
  params: JsonObject;
  params_hash: string;
  fingerprint: string;
  status: RecipeRunStatus;
  triggered_by: TriggeredBy;
  analysis_id: string | null;
  started_at: string;
  ended_at: string | null;
  analysed_at: string;
  data_as_of: string | null;
  business_as_of: string | null;
  run_ids: number[];
  inputs: Record<string, RecipeInput>;
  rows_written: number | null;
  error: string | null;
  /** When a later call found the inputs unchanged and reused this run (null: never); the schedule counts from the later of this and started_at. */
  last_checked_at: string | null;
  /** How many calls reused this run instead of computing again. */
  reuse_count: number;
}

export interface Recipe {
  name: string;
  version: string;
  description: string;
  mart: string;
  inputs: string[];
  key: string[];
  columns: string[];
  params_schema: JsonSchema;
  /** "daily", "weekly", or null: on demand only */
  schedule: string | null;
  latest_run: RecipeRun | null;
}

export interface MartResult {
  recipe: string;
  version: string;
  params: JsonObject;
  recipe_run_id: number;
  reused: boolean;
  mart: string;
  columns: string[];
  rows: Cell[][];
  row_count: number;
  truncated: boolean;
  as_of: AsOf;
}

export interface MartPage {
  recipe: string;
  mart: string;
  recipe_run_id: number | null;
  run: RecipeRun | null;
  columns: string[];
  key: string[];
  rows: Cell[][];
  total: number;
  page: number;
  page_size: number;
}

// ---------------------------------------------------------------- health
export interface AssistHealth {
  status: "ok" | "degraded" | "unavailable";
  version: string;
  error: string | null;
  profile?: string;
  llm?: { provider: string; model: string; configured: boolean };
  planner?: string;
  embedding?: { provider: string; model: string };
  config_hash?: string;
  qdrant?: { status: "ok" | "error" | "off"; location: string; error?: string };
  index?: { collection: string; physical: string | null; exists: boolean; chunks: number; documents: number; last_indexed_at: string | null } | null;
  store?: "ok" | "not migrated" | "error";
  /** Model-written SQL (ASSIST_FREE_SQL); absent from an older API. */
  sql?: { enabled: boolean; model?: string; prompt_version?: string; limit?: number; allow?: string[] };
}

// ---------------------------------------------------------------- transport
function headers(extra?: Record<string, string>): Record<string, string> {
  const h: Record<string, string> = { Accept: "application/json", ...extra };
  const key = getApiKey();
  if (key) h["X-API-Key"] = key;
  return h;
}

/** One request; any non-2xx becomes an ApiError with the envelope's code and message. */
export async function request<T>(method: "GET" | "POST", path: string, opts: { params?: Params; body?: unknown; headers?: Record<string, string> } = {}): Promise<T> {
  if (FIXTURES) return fixture<T>(method, path, opts.params ?? {});
  let res: Response;
  try {
    res = await fetch(ASSIST_API + path + query(opts.params), {
      method,
      headers: headers(opts.body === undefined ? opts.headers : { "Content-Type": "application/json", ...opts.headers }),
      body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
    });
  } catch (e) {
    throw new ApiError(0, "NETWORK", `Could not reach the API (${(e as Error).message}).`);
  }
  if (!res.ok) {
    const body = await res.json().catch(() => null);
    const err = body?.error ?? {};
    throw new ApiError(res.status, err.code ?? `HTTP_${res.status}`, err.message ?? res.statusText);
  }
  return res.json() as Promise<T>;
}

/** True when the assist routes are not there at all (ASSIST_ENABLED is off): a plain 404 from the router. */
export function isNotMounted(e: unknown): boolean {
  return e instanceof ApiError && e.status === 404;
}

/** True for a 503: assist is mounted but could not start (UNAVAILABLE), or the database is down. */
export function isUnavailable(e: unknown): boolean {
  return e instanceof ApiError && e.status === 503;
}

const enc = encodeURIComponent;

export const assist = {
  health: () => request<AssistHealth>("GET", "/health"),
  ask: (body: AskBody) => request<Analysis>("POST", "/ask", { body }),
  analyses: (f: AnalysisFilters & { page?: number; page_size?: number }) => request<Paged<AnalysisItem>>("GET", "/analyses", { params: f }),
  analysis: (id: string) => request<Analysis>("GET", `/analyses/${enc(id)}`),
  rerun: (id: string) => request<Analysis>("POST", `/analyses/${enc(id)}/rerun`),
  compare: (a: string, b: string) => request<Comparison>("GET", `/analyses/${enc(a)}/compare/${enc(b)}`),
  conversation: (id: string) => request<Conversation>("GET", `/conversations/${enc(id)}`),
  queries: () => request<{ items: QuerySpec[] }>("GET", "/queries"),
  runQuery: (name: string, params: JsonObject) => request<QueryResult>("POST", `/queries/${enc(name)}/run`, { body: { params } }),
  recipes: () => request<{ items: Recipe[] }>("GET", "/recipes"),
  runRecipe: (name: string, params: JsonObject, reuse = true) =>
    request<MartResult>("POST", `/recipes/${enc(name)}/run`, { body: { params, reuse }, headers: { [CALLER_HEADER]: "ui" } }),
  recipeRuns: (name: string, p: { page?: number; page_size?: number }) => request<Paged<RecipeRun>>("GET", `/recipes/${enc(name)}/runs`, { params: p }),
  mart: (recipe: string, p: { recipe_run_id?: number | string; page?: number; page_size?: number }) =>
    request<MartPage>("GET", `/marts/${enc(recipe)}`, { params: p }),
  // model-written SQL: 404 while it is off (health.sql.enabled false)
  sqlSchema: () => request<SqlSchema>("GET", "/sql/schema"),
  sqlGenerate: (body: { question: string; as_of?: string }) => request<SqlGenerated>("POST", "/sql/generate", { body }),
  sqlRun: (body: { sql: string; question?: string; as_of?: string }) => request<QueryResult>("POST", "/sql/run", { body }),
};

/** A source (or result) whose rows come from model-written SQL, and that SQL. */
export function generatedSql(s: { name: string; params?: JsonObject | null; generated_sql?: string }): string | null {
  if (s.name !== FREE_SQL) return null;
  if (typeof s.generated_sql === "string") return s.generated_sql;
  const sql = s.params?.sql;
  return typeof sql === "string" ? sql : null;
}

// ---------------------------------------------------------------- fixture mode
const files = import.meta.glob<unknown>("../fixtures/assist/*.json", { import: "default" });

async function fixtureFile<T>(name: string): Promise<T> {
  const loader = files[`../fixtures/assist/${name}.json`];
  if (!loader) throw new ApiError(404, "NOT_FOUND", `No fixture file assist/${name}.json`);
  return (await loader()) as T;
}

function keyed<T>(all: Record<string, T>, key: string, what: string): T {
  const hit = all[key];
  if (hit === undefined) throw new ApiError(404, "NOT_FOUND", `${what} is not in the fixtures.`);
  return hit;
}

function paged<T>(items: T[], params: Params, size = 50): Paged<T> {
  const page = Math.max(1, Number(params.page ?? 1));
  const pageSize = Math.min(200, Math.max(1, Number(params.page_size ?? size)));
  return { items: items.slice((page - 1) * pageSize, page * pageSize), total: items.length, page, page_size: pageSize };
}

/** The GETs of the pages from src/fixtures/assist (captured from the offline profile on the demo database). */
async function fixture<T>(method: string, path: string, params: Params): Promise<T> {
  if (method !== "GET") {
    throw new ApiError(405, "FIXTURES", "Fixture mode (VITE_FIXTURES=1) is read only: asking, re-running and running recipes need the API.");
  }
  const [head, a, b, c] = path.split("/").filter(Boolean).map(decodeURIComponent);
  let out: unknown;
  if (head === "health") out = await fixtureFile("health");
  else if (head === "analyses" && !a) {
    const all = await fixtureFile<AnalysisItem[]>("analyses");
    const details = await fixtureFile<Record<string, Analysis>>("analysis");
    const q = String(params.q ?? "").toLowerCase();
    const runId = params.run_id == null || params.run_id === "" ? null : Number(params.run_id);
    const rows = all.filter(
      (x) =>
        (!q || x.question.toLowerCase().includes(q)) &&
        (!params.status || x.status === params.status) &&
        (!params.pipeline_id || (details[x.analysis_id]?.sources ?? []).some((s) => s.params.pipeline_id === params.pipeline_id) || x.question.includes(String(params.pipeline_id))) &&
        (runId == null || (details[x.analysis_id]?.run_ids ?? []).includes(runId)) &&
        (!params.from || x.analysed_at.slice(0, 10) >= String(params.from).slice(0, 10)) &&
        (!params.to || x.analysed_at.slice(0, 10) <= String(params.to).slice(0, 10)),
    );
    out = paged(rows, params);
  } else if (head === "analyses" && b === "compare") out = keyed(await fixtureFile<Record<string, Comparison>>("compare"), `${a}/${c}`, "This comparison");
  else if (head === "analyses") out = keyed(await fixtureFile<Record<string, Analysis>>("analysis"), a, "This analysis");
  else if (head === "conversations") out = keyed(await fixtureFile<Record<string, Conversation>>("conversations"), a, "This conversation");
  else if (head === "queries") out = await fixtureFile("queries");
  else if (head === "sql" && a === "schema") out = await fixtureFile("sql_schema");
  else if (head === "recipes" && !a) out = await fixtureFile("recipes");
  else if (head === "recipes" && b === "runs") out = paged(keyed(await fixtureFile<Record<string, RecipeRun[]>>("recipe_runs"), a, "This recipe"), params);
  else if (head === "marts") {
    const marts = keyed(await fixtureFile<Record<string, Record<string, MartPage>>>("marts"), a, "This mart");
    const id = params.recipe_run_id == null || params.recipe_run_id === "" ? Object.keys(marts).sort((x, y) => Number(y) - Number(x))[0] : String(params.recipe_run_id);
    out = keyed(marts, id, `Recipe run ${id}`);
  } else throw new ApiError(404, "NOT_FOUND", `No fixture for ${path}`);
  return structuredClone(out) as T;
}
