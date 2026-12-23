// Small pieces every assist page uses: the analysis status chip, the time strip, run links, params in one line,
// the gate that explains a missing or broken assist API, and the Dubai-time <-> ISO helpers of the pickers.
import { useEffect, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import { assist, isNotMounted, isUnavailable, type AnalysisStatus, type AssistHealth, type JsonObject } from "../../api/assist";
import { DASH, fmtTime } from "../format";
import { Badge, ErrorBox, type Tone } from "../ui";
import "./assist.css";

// ---------------------------------------------------------------- status
const ANALYSIS_TONE: Record<string, Tone> = { answered: "ok", partial: "warn", flagged: "warn", no_answer: "none", error: "fail" };
const ANALYSIS_HINT: Record<string, string> = {
  answered: "every claim cites evidence and every figure was found in it",
  partial: "some of the question could not be answered from the evidence",
  flagged: "a check failed: a figure or a citation could not be verified",
  no_answer: "the evidence did not hold an answer",
  error: "the analysis failed; see its error",
};

export function AnalysisStatusChip({ status }: { status: AnalysisStatus | string | null | undefined }) {
  if (!status) return <span className="muted">{DASH}</span>;
  return (
    <span className={`chip s-${ANALYSIS_TONE[status] ?? "none"}`} title={ANALYSIS_HINT[status]}>
      {status.replace(/_/g, " ")}
    </span>
  );
}

// ---------------------------------------------------------------- times
/** "21 Dec 2026 13:53:56" in Dubai time; the raw value in the tooltip. */
export function When({ iso, title }: { iso: string | null | undefined; title?: string }) {
  if (!iso) return <span className="muted">{DASH}</span>;
  return <span className="nowrap" title={`${title ? `${title}: ` : ""}${iso}`}>{fmtTime(iso, { year: true })}</span>;
}

/** min–max of the data the evidence read; one time when both are the same. */
export function Range({ min, max }: { min: string | null | undefined; max: string | null | undefined }) {
  if (!min && !max) return <span className="muted">{DASH}</span>;
  if (!min || !max || min === max) return <When iso={min ?? max} />;
  return (
    <>
      <When iso={min} /> – <When iso={max} />
    </>
  );
}

/** When the analysis ran, how fresh its evidence was, how far business time reached, what as-of was asked. */
export function TimeStrip(props: {
  analysedAt: string | null;
  dataMin: string | null;
  dataMax: string | null;
  business: string | null;
  requested: string | null;
}) {
  return (
    <div className="timestrip" aria-label="Times of this analysis">
      <span title="When the evidence was gathered and the answer written">
        <span className="k">analysed</span> <span className="v"><When iso={props.analysedAt} /></span>
      </span>
      <span title="data_as_of of the evidence: the newest change each source had seen (oldest – newest across sources)">
        <span className="k">data as of</span> <span className="v"><Range min={props.dataMin} max={props.dataMax} /></span>
      </span>
      <span title="The latest business time the evidence covers (e.g. the newest booking date)">
        <span className="k">business time to</span> <span className="v"><When iso={props.business} /></span>
      </span>
      <span title="The as-of time asked for: history later than this was hidden">
        <span className="k">as of asked</span>{" "}
        <span className="v">{props.requested ? <When iso={props.requested} /> : <span className="muted">now</span>}</span>
      </span>
      <span className="muted" style={{ marginLeft: "auto" }}>Dubai time</span>
    </div>
  );
}

// ---------------------------------------------------------------- runs, params, money
export function RunLinks({ ids, max = 8 }: { ids: number[]; max?: number }) {
  const [all, setAll] = useState(false);
  if (!ids.length) return <span className="muted">none</span>;
  const shown = all ? ids : ids.slice(0, max);
  return (
    <span className="row" style={{ gap: 4, display: "inline-flex" }}>
      {shown.map((id) => (
        <Link key={id} to={`/runs/${id}`} onClick={(e) => e.stopPropagation()}>#{id}</Link>
      ))}
      {ids.length > max && (
        <button className="link" onClick={() => setAll((v) => !v)}>{all ? "fewer" : `+${ids.length - max} more`}</button>
      )}
    </span>
  );
}

function paramValue(v: unknown): string {
  if (v === null || v === undefined) return "null";
  if (typeof v === "string") return /^\d{4}-\d{2}-\d{2}T/.test(v) ? fmtTime(v, { year: true }) : v;
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}

/** Params as `k=v` codes; nulls dropped unless `nulls`. */
export function ParamsText({ params, nulls = false, skip = [] }: { params: JsonObject | null | undefined; nulls?: boolean; skip?: string[] }) {
  const entries = Object.entries(params ?? {}).filter(([k, v]) => (nulls || v !== null) && !skip.includes(k));
  if (!entries.length) return <span className="muted">defaults</span>;
  return (
    <span className="row" style={{ gap: 6, display: "inline-flex" }}>
      {entries.map(([k, v]) => (
        <code key={k} title={typeof v === "string" ? v : JSON.stringify(v)}>{k}={paramValue(v)}</code>
      ))}
    </span>
  );
}

export function fmtCost(v: number | null | undefined): string {
  if (v == null) return DASH;
  if (v === 0) return "$0";
  return v < 0.01 ? `$${v.toFixed(4)}` : `$${v.toFixed(2)}`;
}

/** sha256 values shortened, the whole value in the tooltip. */
export function Sha({ value, n = 10 }: { value: string | null | undefined; n?: number }) {
  if (!value) return <span className="muted">{DASH}</span>;
  return <code title={value}>{value.slice(0, n)}</code>;
}

// ---------------------------------------------------------------- the pickers' Dubai time
/** The pages show Dubai time (+04:00, no DST), so a datetime-local value is read as Dubai time. */
export const DUBAI_OFFSET = "+04:00";

export function localToIso(v: string): string {
  if (!v) return "";
  return `${v.length === 16 ? `${v}:00` : v}${DUBAI_OFFSET}`;
}

export function isoToLocal(iso: string | null | undefined): string {
  if (!iso) return "";
  const t = Date.parse(iso);
  if (Number.isNaN(t)) return "";
  return new Date(t + 4 * 3600_000).toISOString().slice(0, 16);
}

// ---------------------------------------------------------------- freshness of a recipe's latest run
/** Mirrors run_scheduled (SPEC 5.2): daily is due after 20 h without a succeeded run, weekly after 6.5 days. The age counts
 *  from the later of the run (analysedAt) and its last check (checkedAt: a call that found the inputs unchanged and reused
 *  it), as the schedule does. */
export function freshness(
  schedule: string | null,
  analysedAt: string | null | undefined,
  status: string | null | undefined,
  now = Date.now(),
  checkedAt?: string | null,
): { tone: Tone; text: string; title: string } {
  if (!analysedAt) return { tone: "none", text: "never run", title: "No recipe run recorded yet." };
  const ran = Date.parse(analysedAt);
  const checked = checkedAt ? Date.parse(checkedAt) : NaN;
  const latest = Number.isFinite(checked) && checked > ran ? checked : ran;
  const fmtAge = (t: number) => {
    const h = (now - t) / 3600_000;
    return h < 1 ? `${Math.max(0, Math.round(h * 60))} min` : h < 48 ? `${h.toFixed(h < 10 ? 1 : 0)} h` : `${(h / 24).toFixed(1)} d`;
  };
  const ageH = (now - latest) / 3600_000;
  const age = fmtAge(latest);
  const wasChecked = latest !== ran;
  const how = wasChecked ? `checked ${age} ago` : `${age} old`;
  const note = wasChecked ? ` Computed ${fmtAge(ran)} ago; the inputs were found unchanged ${age} ago and the result reused.` : "";
  if (status === "failed") return { tone: "fail", text: `failed ${fmtAge(ran)} ago`, title: "The latest run failed." };
  if (status === "running") return { tone: "run", text: "running", title: "A run is in progress." };
  const limit = schedule === "daily" ? 20 : schedule === "weekly" ? 6.5 * 24 : null;
  if (limit == null) return { tone: "none", text: `${how} · on demand`, title: `No schedule: it runs when asked (the agent, the UI, the CLI).${note}` };
  return ageH <= limit
    ? { tone: "ok", text: `fresh · ${how}`, title: `Ran or re-checked within the ${schedule} window (${limit} h).${note}` }
    : { tone: "warn", text: `due · ${how}`, title: `Older than the ${schedule} window (${limit} h): the next scheduled run will refresh it.${note}` };
}

export function FreshChip({
  schedule,
  analysedAt,
  status,
  checkedAt,
}: {
  schedule: string | null;
  analysedAt: string | null | undefined;
  status: string | null | undefined;
  checkedAt?: string | null;
}) {
  const f = freshness(schedule, analysedAt, status, Date.now(), checkedAt);
  return <span className={`chip s-${f.tone}`} title={f.title}>{f.text}</span>;
}

// ---------------------------------------------------------------- the gate: is assist mounted and started?
let healthCache: { at: number; promise: Promise<AssistHealth> } | null = null;

/** GET /health of assist, shared by the pages for 20 s (every page shows the same gate). */
export function assistHealth(force = false): Promise<AssistHealth> {
  if (force || !healthCache || Date.now() - healthCache.at > 20_000) {
    const promise = assist.health();
    promise.catch(() => (healthCache = null));
    healthCache = { at: Date.now(), promise };
  }
  return healthCache.promise;
}

export function NotMounted() {
  return (
    <div className="panel">
      <h3 className="panel-title">Assist is not enabled on this API</h3>
      <p style={{ margin: "0 0 6px" }}>
        <code>/api/v1/assist</code> answered 404: the assist routes are not mounted. They are added to the Inspector only when the
        server starts with <code>ASSIST_ENABLED=true</code> and the <code>assist</code> extra installed
        (<code>pip install -e ".[api,assist]"</code>), with <code>ASSIST_DSN</code> set for the role that writes <code>assist.*</code> and{" "}
        <code>analytics.*</code>.
      </p>
      <p className="note">The rest of the Inspector works without it. See docs/assist/SPEC.md sections 10 and 12.</p>
    </div>
  );
}

export function Unavailable({ message }: { message: string | null | undefined }) {
  return (
    <div className="panel">
      <h3 className="panel-title">Assist is enabled but not available</h3>
      <div className="callout fail" role="alert">{message || "assist could not start"}</div>
      <p className="note" style={{ marginTop: 0 }}>
        The server started the Inspector but could not build the assistant. Common causes: <code>ASSIST_DSN</code> not set, the LLM or
        embedding key (<code>OPENROUTER_API_KEY</code>, <code>OPENAI_API_KEY</code>) missing for the <code>default</code> profile, Qdrant
        not reachable at <code>QDRANT_URL</code>, or the database not migrated. <code>ASSIST_PROFILE=offline</code> needs no keys.
        Fix it and restart <code>de-inspect serve</code>.
      </p>
    </div>
  );
}

/** Any assist error: 404/503 explained as above, others as the usual error box. */
export function AssistError({ error }: { error: Error }) {
  if (isNotMounted(error) && error.message === "Not Found") return <NotMounted />;
  if (isUnavailable(error)) return <Unavailable message={error.message} />;
  return <ErrorBox error={error} />;
}

/**
 * Renders `children` only when assist answers: a clear empty state when the routes are not mounted (404) or assist
 * could not start (health "unavailable", 503). A degraded health (Qdrant or the store down) shows a warning and goes on.
 */
export function AssistGate({ children }: { children: ReactNode }) {
  const [state, setState] = useState<{ health?: AssistHealth; error?: Error }>({});
  useEffect(() => {
    let live = true;
    assistHealth().then(
      (health) => live && setState({ health }),
      (error: Error) => live && setState({ error }),
    );
    return () => {
      live = false;
    };
  }, []);
  if (state.error) {
    if (isNotMounted(state.error)) return <NotMounted />;
    if (isUnavailable(state.error)) return <Unavailable message={state.error.message} />;
    // 401 (X-API-Key) and network errors: the usual box; the key is set in the nav footer
    return <ErrorBox error={state.error} />;
  }
  const h = state.health;
  if (!h) return <p className="muted">Checking assist…</p>;
  if (h.status === "unavailable") return <Unavailable message={h.error} />;
  return (
    <>
      {h.status === "degraded" && (
        <div className="callout" role="status">
          Assist is degraded: {h.qdrant?.status === "error" ? <>Qdrant at <code>{h.qdrant.location}</code> failed ({h.qdrant.error ?? "error"}); document search is off. </> : null}
          {h.store && h.store !== "ok" ? <>The analysis store is <strong>{h.store}</strong> (run <code>engine db upgrade</code>?). </> : null}
          Answers may lack sources.
        </div>
      )}
      {children}
    </>
  );
}

/** One line on what assist runs with (profile, models, planner, index), for the page heads. */
export function HealthLine() {
  const [h, setH] = useState<AssistHealth | null>(null);
  useEffect(() => {
    let live = true;
    assistHealth().then((x) => live && setH(x), () => undefined);
    return () => {
      live = false;
    };
  }, []);
  if (!h || h.status === "unavailable") return null;
  return (
    <span className="row muted" style={{ fontSize: 12.5, gap: 6 }}>
      <Badge title="ASSIST_PROFILE">{h.profile}</Badge>
      <span title="LLM">{h.llm ? `${h.llm.provider} · ${h.llm.model}` : DASH}</span>·
      <span title="planner">planner {h.planner}</span>·
      <span title={h.index ? `collection ${h.index.collection}` : "no document index"}>
        {h.index ? `${h.index.documents} docs, ${h.index.chunks} chunks` : "no doc index"}
      </span>
    </span>
  );
}
