// Every call to the API goes through here (spec section 3): get<T>(path, params), one error shape, useLoad.
// VITE_FIXTURES=1 swaps the network for src/fixtures/*.json, so the app runs and builds with no API.
import { useEffect, useState, type DependencyList } from "react";

import type {
  Backfill,
  BackfillDetail,
  EntityDetail,
  Health,
  Overview,
  Paged,
  PipelineDetail,
  PipelineRow,
  QuarantineRow,
  QuarantineStatus,
  QuarantineSummary,
  RowsLayer,
  RowsPage,
  RunFilters,
  RunReport,
  RunRow,
  Schedule,
} from "./types";

export const API = "/api/v1/inspect";
export const FIXTURES = import.meta.env.VITE_FIXTURES === "1";

export class ApiError extends Error {
  // Plain fields, not constructor parameter properties: Node's type stripping (the unit tests) cannot run those.
  status: number;
  code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export type Params = Record<string, string | number | boolean | null | undefined>;

export function query(params?: Params): string {
  if (!params) return "";
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === undefined || v === null || v === "") continue;
    q.append(k, String(v));
  }
  const s = q.toString();
  return s ? `?${s}` : "";
}

// ---------------------------------------------------------------- API key (optional, kept in this browser only)
const KEY_STORE = "inspector.apiKey";
export function getApiKey(): string {
  try {
    return localStorage.getItem(KEY_STORE) ?? "";
  } catch {
    return "";
  }
}
export function setApiKey(value: string): void {
  try {
    if (value) localStorage.setItem(KEY_STORE, value);
    else localStorage.removeItem(KEY_STORE);
  } catch {
    /* storage blocked: the key lasts for this page only */
  }
}

function headers(accept: string): Record<string, string> {
  const h: Record<string, string> = { Accept: accept };
  const key = getApiKey();
  if (key) h["X-API-Key"] = key;
  return h;
}

async function fetchOrThrow(path: string, params: Params | undefined, accept: string): Promise<Response> {
  let res: Response;
  try {
    res = await fetch(API + path + query(params), { headers: headers(accept) });
  } catch (e) {
    throw new ApiError(0, "NETWORK", `Could not reach the API (${(e as Error).message}).`);
  }
  if (!res.ok) {
    const body = await res.json().catch(() => null);
    const err = body?.error ?? {};
    throw new ApiError(res.status, err.code ?? `HTTP_${res.status}`, err.message ?? res.statusText);
  }
  return res;
}

export async function get<T>(path: string, params?: Params): Promise<T> {
  if (FIXTURES) {
    const fx = await import("./fixtures");
    return fx.fixtureGet<T>(path, params ?? {});
  }
  return (await fetchOrThrow(path, params, "application/json")).json() as Promise<T>;
}

/** Download a CSV export (a fetch, so the optional X-API-Key header goes with it). */
export async function downloadCsv(path: string, params: Params, filename: string): Promise<void> {
  let text: string;
  if (FIXTURES) {
    const fx = await import("./fixtures");
    text = await fx.fixtureCsv(path, params);
  } else {
    text = await (await fetchOrThrow(path, params, "text/csv")).text();
  }
  const url = URL.createObjectURL(new Blob([text], { type: "text/csv" }));
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ---------------------------------------------------------------- endpoints (spec section 2)
const enc = encodeURIComponent;
export type PageParams = { page?: number; page_size?: number };
export type QuarantineFilters = {
  pipeline_id?: string;
  entity?: string;
  rule_id?: string;
  status?: QuarantineStatus | "all";
};

export const api = {
  /** GET /health at the server root: no API key needed (also answered at /api/v1/inspect/health). */
  health: async (): Promise<Health> => {
    if (FIXTURES) return get<Health>("/health");
    const res = await fetch("/health", { headers: { Accept: "application/json" } }).catch(() => null);
    if (!res) throw new ApiError(0, "NETWORK", "Could not reach the API.");
    const body = await res.json().catch(() => null);
    if (!res.ok || !body) throw new ApiError(res.status, body?.error?.code ?? `HTTP_${res.status}`, body?.error?.message ?? res.statusText);
    return body as Health;
  },
  overview: (days: number) => get<Overview>("/overview", { days }),
  pipelines: () => get<{ items: PipelineRow[] }>("/pipelines"),
  pipeline: (id: string) => get<PipelineDetail>(`/pipelines/${enc(id)}`),
  runs: (f: RunFilters & PageParams) => get<Paged<RunRow>>("/runs", f),
  pipelineRuns: (id: string, f: RunFilters & PageParams) => get<Paged<RunRow>>(`/pipelines/${enc(id)}/runs`, f),
  run: (runId: number | string) => get<RunReport>(`/runs/${enc(String(runId))}`),
  runRows: (runId: number | string, entity: string, layer: "bronze" | "quarantine", p: PageParams) =>
    get<RowsPage>(`/runs/${enc(String(runId))}/rows`, { entity, layer, ...p }),
  entity: (pipelineId: string, entity: string) =>
    get<EntityDetail>(`/pipelines/${enc(pipelineId)}/entities/${enc(entity)}`),
  entityRows: (pipelineId: string, entity: string, layer: RowsLayer, p: PageParams) =>
    get<RowsPage>(`/entities/${enc(pipelineId)}/${enc(entity)}/rows`, { layer, ...p }),
  quarantine: (f: QuarantineFilters & PageParams) => get<Paged<QuarantineRow>>("/quarantine", f),
  quarantineSummary: () => get<QuarantineSummary>("/quarantine/summary"),
  backfills: () => get<{ items: Backfill[] }>("/backfills"),
  backfill: (id: number | string) => get<BackfillDetail>(`/backfills/${enc(String(id))}`),
  schedules: () => get<{ items: Schedule[] }>("/schedules"),
};

// ---------------------------------------------------------------- loading
export interface Loaded<T> {
  data: T | null;
  error: ApiError | Error | null;
  loading: boolean;
  reload: () => void;
}

/** Load `fn()` whenever `deps` change; the latest call wins. */
export function useLoad<T>(fn: () => Promise<T>, deps: DependencyList): Loaded<T> {
  const [state, setState] = useState<{ data: T | null; error: Error | null; loading: boolean }>({
    data: null,
    error: null,
    loading: true,
  });
  const [tick, setTick] = useState(0);
  useEffect(() => {
    let live = true;
    setState((s) => ({ ...s, loading: true, error: null }));
    fn().then(
      (data) => live && setState({ data, error: null, loading: false }),
      (error: Error) => live && setState({ data: null, error, loading: false }),
    );
    return () => {
      live = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, tick]);
  return { ...state, reload: () => setTick((t) => t + 1) };
}
