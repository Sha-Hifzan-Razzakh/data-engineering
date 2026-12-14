// Fixture mode (VITE_FIXTURES=1): answers every GET of spec section 2 from the JSON files next to this module,
// written by inspector/scripts/make_fixtures.py. Lists are filtered and paged here the way the API does it; detail
// endpoints are keyed objects ({"<id>": response}). Each file is its own chunk, loaded on first use.
import { ApiError, type Params } from "../api";
import type { Paged, QuarantineRow, RunRow } from "../types";

const files = import.meta.glob<unknown>("./*.json", { import: "default" });
const cache = new Map<string, unknown>();

async function load<T>(name: string): Promise<T> {
  if (!cache.has(name)) {
    const loader = files[`./${name}.json`];
    if (!loader) throw new ApiError(404, "NOT_FOUND", `No fixture file ${name}.json`);
    cache.set(name, await loader());
  }
  return cache.get(name) as T;
}

async function keyed<T>(name: string, key: string, what: string): Promise<T> {
  const all = await load<Record<string, T>>(name);
  const hit = all[key];
  if (hit === undefined) {
    throw new ApiError(404, "NOT_FOUND", `${what} is not in the fixtures (they carry the newest runs and every entity).`);
  }
  return hit;
}

function pageOf<T>(items: T[], params: Params, defaultSize = 50): Paged<T> {
  const page = Math.max(1, Number(params.page ?? 1));
  const size = Math.min(200, Math.max(1, Number(params.page_size ?? defaultSize)));
  return { items: items.slice((page - 1) * size, page * size), total: items.length, page, page_size: size };
}

function str(v: Params[string]): string | undefined {
  return v === undefined || v === null || v === "" ? undefined : String(v);
}

export function filterRuns(rows: RunRow[], params: Params): RunRow[] {
  const pid = str(params.pipeline_id);
  const status = str(params.status);
  const mode = str(params.mode);
  const from = str(params.date_from);
  const to = str(params.date_to);
  const breach = str(params.has_breach);
  return rows.filter(
    (r) =>
      (!pid || r.pipeline_id === pid) &&
      (!status || r.status === status) &&
      (!mode || r.mode === mode) &&
      (!from || r.started_at.slice(0, 10) >= from) &&
      (!to || r.started_at.slice(0, 10) <= to) &&
      (breach === undefined || (breach === "true" ? (r.breaches ?? 0) > 0 : (r.breaches ?? 0) === 0)),
  );
}

function filterQuarantine(rows: QuarantineRow[], params: Params): QuarantineRow[] {
  const pid = str(params.pipeline_id);
  const entity = str(params.entity);
  const rule = str(params.rule_id);
  const status = str(params.status) ?? "open";
  return rows.filter(
    (q) =>
      (!pid || q.pipeline_id === pid) &&
      (!entity || q.entity === entity) &&
      (!rule || q.rule_id === rule) &&
      (status === "all" || q.status === status),
  );
}

function nearestDays(days: number): string {
  const options = [1, 7, 30];
  return String(options.reduce((best, d) => (Math.abs(d - days) < Math.abs(best - days) ? d : best), 7));
}

export async function fixtureGet<T>(path: string, params: Params): Promise<T> {
  const parts = path.split("/").filter(Boolean).map(decodeURIComponent);
  const [head, a, b, c] = parts;
  let out: unknown;
  if (head === "health") out = await load("health");
  else if (head === "overview") out = (await load<Record<string, unknown>>("overview"))[nearestDays(Number(params.days ?? 7))];
  else if (head === "pipelines" && parts.length === 1) out = await load("pipelines");
  else if (head === "pipelines" && parts.length === 2) out = await keyed("pipeline_detail", a, `Pipeline ${a}`);
  else if (head === "pipelines" && b === "runs") {
    const all = (await load<Paged<RunRow>>("runs")).items;
    out = pageOf(filterRuns(all, { ...params, pipeline_id: a }), params);
  } else if (head === "pipelines" && b === "entities") out = await keyed("entity_detail", `${a}|${c}`, `Entity ${a}/${c}`);
  else if (head === "runs" && parts.length === 1) {
    out = pageOf(filterRuns((await load<Paged<RunRow>>("runs")).items, params), params);
  } else if (head === "runs" && parts.length === 2) out = await keyed("run_report", a, `The report of run ${a}`);
  else if (head === "runs" && b === "rows") {
    const rows = await keyed<Paged<unknown>>("run_rows", `${a}|${params.entity}|${params.layer}`, `Rows of run ${a} (${params.entity}, ${params.layer})`);
    out = { ...rows, page: Number(params.page ?? 1) };
  } else if (head === "entities") {
    const rows = await keyed<Paged<unknown>>("entity_rows", `${a}|${b}|${params.layer}`, `${params.layer} rows of ${a}/${b}`);
    out = { ...rows, page: Number(params.page ?? 1) };
  } else if (head === "quarantine" && a === "summary") out = await load("quarantine_summary");
  else if (head === "quarantine") {
    out = pageOf(filterQuarantine((await load<Paged<QuarantineRow>>("quarantine")).items, params), params);
  } else if (head === "backfills" && parts.length === 1) out = await load("backfills");
  else if (head === "backfills") out = await keyed("backfill_detail", a, `Backfill ${a}`);
  else if (head === "schedules") out = await load("schedules");
  else throw new ApiError(404, "NOT_FOUND", `No fixture for ${path}`);
  return out as T;
}

function csvCell(v: unknown): string {
  if (v === null || v === undefined) return "";
  const s = String(v);
  return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
}

/** GET /runs.csv: the same rows and filters as /runs, no paging, at most 10,000. */
export async function fixtureCsv(path: string, params: Params): Promise<string> {
  if (path !== "/runs.csv") throw new ApiError(404, "NOT_FOUND", `No fixture CSV for ${path}`);
  const rows = filterRuns((await load<Paged<RunRow>>("runs")).items, params).slice(0, 10_000);
  const cols = Object.keys(rows[0] ?? { run_id: 0 }) as (keyof RunRow)[];
  return [cols.join(","), ...rows.map((r) => cols.map((k) => csvCell(r[k])).join(","))].join("\n") + "\n";
}
