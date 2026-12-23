// Screen 5: the Run report (spec section 3 item 5). One URL per run; numbered sections with a sticky contents list
// whose dots say ok / warning / failed / not recorded. Selections (step, data tab, layer, page, rule rows) live in the URL.
import { useEffect, useMemo, type ReactNode } from "react";
import { Link, useLocation, useNavigate, useParams, useSearchParams } from "react-router-dom";

import { api, useLoad } from "../api";
import CitingAnalyses from "../components/assist/CitingAnalyses";
import { BandBar, HBars, SERIES, Sparkline, Waterfall, type WaterfallBar } from "../components/charts";
import { JsonView } from "../components/CodeView";
import { DataTable } from "../components/DataTable";
import {
  DASH, fmtDuration, fmtInt, fmtMoney, fmtNum, fmtTime, metricText, rcText, shortHash, shortRule, stepMessage, tzOf,
} from "../components/format";
import { RowsTable } from "../components/RowsTable";
import {
  Badge, ChartFrame, Crumbs, Empty, ErrorBox, KV, Load, NotRecorded, RcChip, Section, StatusChip, Tile, Toc,
  TONE_COLOR, type SectionState, type TocItem,
} from "../components/ui";
import type { Reconciliation, RunEntity, RunReport as Report, StepRow } from "../types";

// ---------------------------------------------------------------- section states
function summaryState(r: Report): SectionState {
  const run = r.run;
  if (run.status === "failed") return "failed";
  if (run.status === "running") return "warning";
  if ((run.attempts ?? 1) > 1 || (run.rows_quarantined ?? 0) > 0 || (run.breaches ?? 0) > 0 || run.config_changed) return "warning";
  return "ok";
}
function stepsState(r: Report): SectionState {
  if (!r.steps.length) return "not recorded";
  if (r.steps.some((s) => s.status === "failed")) return r.run.status === "failed" ? "failed" : "warning";
  return r.steps.some((s) => s.status === "skipped") ? "warning" : "ok";
}
function entitiesState(r: Report): SectionState {
  if (!r.entities.length || r.entities.every((e) => !e.reconciliation.length)) return "not recorded";
  const checks = r.entities.flatMap((e) => e.reconciliation.map((c) => c.matches_source));
  if (checks.some((c) => c === false)) return "failed";
  return r.entities.some((e) => (e.quarantined ?? 0) > 0) ? "warning" : "ok";
}
function qualityState(r: Report): SectionState {
  if (!r.quality.length) return r.steps.some((s) => s.step === "validate" || s.step === "silver") ? "ok" : "not recorded";
  return r.quality.some((q) => q.action === "quarantine" && q.rows > 0) ? "warning" : "ok";
}
function obsState(r: Report): SectionState {
  if (!r.observations.length) return "not recorded";
  return r.observations.some((o) => o.breached) ? "warning" : "ok";
}

// ---------------------------------------------------------------- 2 Steps
/** A run's attempts: each `lock` row starts one (a resumed run logs "resumed, attempt N"). */
function attemptGroups(steps: StepRow[]): Map<number, string> {
  const out = new Map<number, string>();
  let attempt = 0;
  for (const s of steps) {
    if (s.step === "lock" || attempt === 0) attempt += 1;
    out.set(s.step_no, attempt === 1 ? "Attempt 1" : `Attempt ${attempt} · resumed`);
  }
  return out;
}

function Steps({ r }: { r: Report }) {
  const [params, setParams] = useSearchParams();
  const showRules = params.get("rules") === "1";
  const picked = params.get("step");
  const groups = useMemo(() => attemptGroups(r.steps), [r.steps]);
  const multi = new Set(groups.values()).size > 1;
  const rules = r.steps.filter((s) => s.step.startsWith("rule:"));
  const shown = r.steps.filter((s) => showRules || !s.step.startsWith("rule:"));
  const timed = shown.filter((s) => s.started_at && s.ended_at);
  const bars: WaterfallBar[] = timed.map((s) => ({
    key: String(s.step_no),
    label: (
      <>
        <span className="muted">{s.step_no}.</span> {s.step.startsWith("rule:") ? `rule ${shortRule(s.step.slice(5))}` : s.step}
        {s.entity && <span className="ent"> · {s.entity}</span>}
        {s.attempt > 1 && <Badge title="the same step and entity ran before in this run">×{s.attempt}</Badge>}
      </>
    ),
    title: `${s.step}${s.entity ? ` · ${s.entity}` : ""}: ${s.status}, code ${s.return_code ?? "–"}, rows ${s.rows ?? "–"}`,
    start: Date.parse(s.started_at as string),
    end: s.duration_ms != null ? Date.parse(s.started_at as string) + s.duration_ms : Math.max(Date.parse(s.ended_at as string), Date.parse(s.started_at as string)),
    status: s.status,
    group: multi ? groups.get(s.step_no) : undefined,
  }));
  const sel = r.steps.find((s) => String(s.step_no) === picked) ?? null;
  const set = (k: string, v: string | null) => {
    const next = new URLSearchParams(params);
    if (v) next.set(k, v);
    else next.delete(k);
    setParams(next, { replace: true });
  };
  return (
    <>
      <div className="row" style={{ justifyContent: "space-between", marginBottom: 4 }}>
        <span className="muted" style={{ fontSize: 13 }}>
          {r.steps.length} row{r.steps.length === 1 ? "" : "s"} in <code>ctl.step_log</code>
          {multi && <> across {new Set(groups.values()).size} attempts (a <code>lock</code> row starts each)</>}. Times are {tzOf(r.run.started_at)}.
        </span>
        {rules.length > 0 && (
          <label className="row" style={{ gap: 6, fontSize: 13 }}>
            <input type="checkbox" checked={showRules} onChange={(e) => set("rules", e.target.checked ? "1" : null)} />
            show the {rules.length} rule:… rows
          </label>
        )}
      </div>
      <ChartFrame
        title="Steps by time"
        encodes="One bar per step attempt from its start to its end, coloured by status; ✕ marks a failed step. Click a bar for its row."
        legend={[
          { label: "succeeded", color: TONE_COLOR.ok },
          { label: "failed", color: TONE_COLOR.fail },
          { label: "skipped", color: TONE_COLOR.none },
          { label: "running", color: TONE_COLOR.run },
        ]}
        table={{
          columns: ["#", "step", "entity", "status", "code", "rows", "started", "took", "attempt", "message"],
          rows: shown.map((s) => [s.step_no, s.step, s.entity, s.status, s.return_code, s.rows, fmtTime(s.started_at), fmtDuration(s.duration_ms), s.attempt, stepMessage(s.message)]),
        }}
      >
        {bars.length ? <Waterfall bars={bars} picked={picked} onPick={(k) => set("step", picked === k ? null : k)} /> : <Empty>No step has a start and end time.</Empty>}
      </ChartFrame>
      {sel && (
        <div className="panel" style={{ borderLeft: `3px solid ${TONE_COLOR[sel.status === "failed" ? "fail" : sel.status === "skipped" ? "none" : "ok"]}` }}>
          <div className="row" style={{ justifyContent: "space-between" }}>
            <strong>Step {sel.step_no}: {sel.step}{sel.entity ? ` · ${sel.entity}` : ""}</strong>
            <button onClick={() => set("step", null)}>Close</button>
          </div>
          <KV items={[
            ["Status", <><StatusChip status={sel.status} /> <span className="muted">{rcText(sel.return_code)}</span></>],
            ["Rows", fmtInt(sel.rows)],
            ["Started · ended", `${fmtTime(sel.started_at)} → ${fmtTime(sel.ended_at)} (${fmtDuration(sel.duration_ms)})`],
            ["Attempt", `${sel.attempt}${sel.attempt > 1 ? " (this step and entity ran before in this run)" : ""}`],
            ["Message", <span style={{ whiteSpace: "pre-wrap" }}>{stepMessage(sel.message)}</span>],
          ]} />
          {sel.message?.startsWith("{") && <details style={{ marginTop: 6 }}><summary className="muted">raw message</summary><pre>{sel.message}</pre></details>}
        </div>
      )}
    </>
  );
}

// ---------------------------------------------------------------- 3 Entities: rows per layer, src -> bronze -> silver -> gold
const SOURCE_LAYERS = ["src", "api", "file"];

function MatchChip({ c }: { c: Reconciliation | undefined }) {
  if (!c || c.matches_source == null) return null;
  return c.matches_source ? (
    <span className="chip s-ok" style={{ fontSize: 11, lineHeight: "16px" }} title="this layer's row count reconciles with the source">✓ matches</span>
  ) : (
    <span className="chip s-fail" style={{ fontSize: 11, lineHeight: "16px" }} title="this layer's row count does not reconcile with the source">✕ differs</span>
  );
}

function LayerCell({ c, warn }: { c: Reconciliation | undefined; warn?: boolean }) {
  if (!c) return <span className="muted">–</span>;
  return (
    <>
      <span style={{ fontWeight: 600, color: warn && c.row_count ? "var(--status-warn)" : undefined }}>{fmtInt(c.row_count)}</span>
      {c.amount_total != null && <span className="cell-sub" title="amount_total">Σ {fmtMoney(c.amount_total)}</span>}
      <span style={{ display: "block", marginTop: 2 }}><MatchChip c={c} /></span>
    </>
  );
}

function Entities({ r }: { r: Report }) {
  const p = r.run.params as Record<string, unknown>;
  const backfill = Array.isArray(p.backfill) ? (p.backfill as (string | null)[]) : null;
  // a layer can have two rows: the entity's own check and the gold check ("<entity>:gold"); prefer the entity's
  const layer = (e: RunEntity, l: string) =>
    e.reconciliation.find((c) => c.layer === l && (c.check == null || c.check === e.entity)) ?? e.reconciliation.find((c) => c.layer === l);
  const source = (e: RunEntity) => e.reconciliation.find((c) => SOURCE_LAYERS.includes(c.layer));
  const srcName = Array.from(new Set(r.entities.map((e) => source(e)?.layer).filter(Boolean))).join(" / ") || "src";
  const hasGold = r.entities.some((e) => layer(e, "gold"));
  return (
    <>
      {backfill && (
        <p className="callout info">
          Backfill window from params: {fmtTime(backfill[0])} → {fmtTime(backfill[1])}. A backfill reads <code>(from, to]</code> on the
          watermark column and never moves the watermark, so no per-entity window is recorded.
        </p>
      )}
      <DataTable<RunEntity>
        rows={r.entities}
        rowKey={(e) => e.entity}
        empty={r.steps.some((s) => s.step === "gold") ? "A gold build: it reads silver and writes the gold tables listed under Steps; no entity is extracted." : "No entity rows recorded for this run."}
        columns={[
          { key: "entity", label: "Entity", render: (e) => <Link to={`/pipelines/${r.run.pipeline_id}/entities/${e.entity}`}>{e.entity}</Link> },
          { key: "src", label: `${srcName === "src" ? "source" : srcName} →`, align: "right", render: (e) => <LayerCell c={source(e)} /> },
          { key: "bronze", label: "bronze →", align: "right", render: (e) => <LayerCell c={layer(e, "bronze")} /> },
          { key: "quarantine", label: "− quarantine", align: "right", render: (e) => <LayerCell c={layer(e, "quarantine") ?? (e.quarantined != null ? { layer: "quarantine", row_count: e.quarantined, amount_total: null, matches_source: null } : undefined)} warn /> },
          { key: "silver", label: hasGold ? "= silver →" : "= silver", align: "right", render: (e) => <LayerCell c={layer(e, "silver")} /> },
          ...(hasGold ? [{ key: "gold", label: "gold", align: "right" as const, render: (e: RunEntity) => <LayerCell c={layer(e, "gold")} /> }] : []),
          { key: "window", label: "Window · watermark after", render: (e) => (
            <span style={{ fontSize: 12.5 }} className="nowrap">
              {e.window ? (
                <>{e.window.from ? fmtTime(e.window.from) : <span className="muted">start</span>}<br />→ {e.window.to ? fmtTime(e.window.to) : <span className="muted">open end</span>}</>
              ) : <NotRecorded what={e.window_note === "not_recorded" ? "window not recorded" : "no window"} />}
              <span className="cell-sub">after: {e.watermark_after ? fmtTime(e.watermark_after) : "not moved"}</span>
            </span>
          ) },
        ]}
      />
      <p className="note">
        Counts are from <code>ctl.reconciliation</code>. Silver is what bronze keeps after quarantine and de-duplication; a missing cell means
        the layer was not reconciled for that entity (for example gold is reconciled for the fact table's entity only). Entities with no
        window are full loads or runs that do not record one.
      </p>
    </>
  );
}

// ---------------------------------------------------------------- 4 Quality
const ACTION_COLOR: Record<string, string> = { quarantine: SERIES[1], warn: SERIES[3], fix: SERIES[2], fail: SERIES[4] };

function Quality({ r }: { r: Report }) {
  const q = r.quality;
  if (!q.length) return <Empty>No rule matched a row in this run.</Empty>;
  const actions = Array.from(new Set(q.map((x) => x.action)));
  return (
    <>
      <ChartFrame title="Rows matched, by rule" encodes="One bar per rule that matched rows in this run; the colour is what the rule does with them (quarantine, warn, fix)."
        legend={actions.map((a) => ({ label: a, color: ACTION_COLOR[a] ?? SERIES[0] }))}
        table={{ columns: ["entity", "rule", "kind", "severity", "action", "rows"], rows: q.map((x) => [x.entity, x.rule_id, x.kind, x.severity, x.action, x.rows]) }}>
        <div style={{ marginTop: 10 }}>
          <HBars fmt={(v) => fmtInt(v)} items={q.map((x) => ({
            key: `${x.entity}-${x.rule_id}`,
            label: <><code>{shortRule(x.rule_id)}</code> <span className="muted">· {x.entity}</span></>,
            sub: `${x.kind} · ${x.severity} · ${x.action}`,
            value: x.rows,
            color: ACTION_COLOR[x.action] ?? SERIES[0],
          }))} />
        </div>
      </ChartFrame>
      <p className="note">Quarantined rows of this run are in section 6 (Data), tab "quarantine". Rows quarantined in total: {fmtInt(r.run.rows_quarantined)}.</p>
    </>
  );
}

// ---------------------------------------------------------------- 5 Observations
function Observations({ r }: { r: Report }) {
  const obs = [...r.observations].sort((a, b) => Number(b.breached) - Number(a.breached));
  if (!obs.length) {
    return <Empty>No observations: {r.run.pipeline_id.startsWith("e1_p1") ? "this run wrote none." : "the P2 API pipelines do not write ctl.observation (only the engine's observe step does)."}</Empty>;
  }
  return (
    <DataTable
      rows={obs}
      rowKey={(o) => `${o.entity}-${o.metric}`}
      urlKey="obs"
      pageSize={40}
      columns={[
        { key: "entity", label: "Entity", sort: (o) => o.entity, nowrap: true },
        { key: "metric", label: "Metric", sort: (o) => o.metric, render: (o) => <code title={metricText(o.metric)}>{o.metric}</code> },
        { key: "value", label: "Value · expected", align: "right", sort: (o) => o.value, render: (o) => (
          <>
            <span className={o.breached ? "s-warn" : undefined} style={{ fontWeight: o.breached ? 600 : undefined }}>{fmtNum(o.value)}</span>
            <span className="cell-sub">{o.expected_low == null && o.expected_high == null ? "no band" : `${fmtNum(o.expected_low)} – ${fmtNum(o.expected_high)}`}</span>
          </>
        ) },
        { key: "bar", label: "Against band", sort: (o) => Number(o.breached), render: (o) => (
          <span className="row" style={{ gap: 8, flexWrap: "nowrap" }}>
            <BandBar value={o.value} low={o.expected_low} high={o.expected_high} breached={o.breached} width={130} />
            {o.breached ? <span className="chip s-warn">breached</span> : null}
          </span>
        ) },
        { key: "history", label: `Last ${Math.max(0, ...obs.map((o) => o.history.length))} runs → this run`, render: (o) => <Sparkline values={[...o.history.map((h) => h.value), o.value]} low={o.expected_low} high={o.expected_high} breachedLast={o.breached} width={130} /> },
      ]}
    />
  );
}

// ---------------------------------------------------------------- 6 Data
function Data({ r }: { r: Report }) {
  const [params, setParams] = useSearchParams();
  const ents = r.entities.filter((e) => (e.bronze_rows ?? 0) > 0 || (e.quarantined ?? 0) > 0);
  const entity = ents.find((e) => e.entity === params.get("data")) ?? ents[0];
  const layer = params.get("layer") === "quarantine" && (entity?.quarantined ?? 0) > 0 ? "quarantine" : "bronze";
  const page = Math.max(1, Number(params.get("rpage") || 1));
  const rows = useLoad(
    () => (entity ? api.runRows(r.run.run_id, entity.entity, layer, { page, page_size: 25 }) : Promise.resolve(null)),
    [r.run.run_id, entity?.entity, layer, page],
  );
  const set = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    setParams(next, { replace: true });
  };
  if (!entity) return <Empty>This run landed no rows.</Empty>;
  return (
    <>
      <div className="tabs" role="tablist" aria-label="Entity">
        {ents.map((e) => (
          <button key={e.entity} className={e.entity === entity.entity ? "on" : ""} onClick={() => set({ data: e.entity, rpage: null, layer: null, "rows.cols": null })}>
            {e.entity} <span className="muted">{fmtInt(e.bronze_rows)}</span>
          </button>
        ))}
      </div>
      <div className="row" style={{ marginBottom: 8 }}>
        <div className="tabs" style={{ border: 0, marginBottom: 0 }}>
          <button className={layer === "bronze" ? "on" : ""} onClick={() => set({ layer: null, rpage: null, "rows.cols": null })}>bronze rows of this run ({fmtInt(entity.bronze_rows)})</button>
          <button className={layer === "quarantine" ? "on" : ""} disabled={!entity.quarantined} onClick={() => set({ layer: "quarantine", rpage: null, "rows.cols": null })}>
            quarantined by this run ({fmtInt(entity.quarantined)})
          </button>
        </div>
      </div>
      {rows.error ? <ErrorBox error={rows.error} /> : rows.loading || !rows.data ? <p className="muted">Loading…</p> : (
        <RowsTable page={rows.data} urlKey="rows" onPage={(n) => set({ rpage: n > 1 ? String(n) : null })} />
      )}
    </>
  );
}

// ---------------------------------------------------------------- the report
function Summary({ r }: { r: Report }) {
  const run = r.run;
  const p = run.params as Record<string, unknown>;
  const backfill = Array.isArray(p.backfill) ? (p.backfill as (string | null)[]) : null;
  const interval = typeof p.interval_start === "string" ? [p.interval_start as string, p.interval_end as string] : null;
  const failedStep = r.steps.find((s) => s.status === "failed");
  const items: [ReactNode, ReactNode][] = [
    ["Pipeline", <Link to={`/pipelines/${run.pipeline_id}`}><code>{run.pipeline_id}</code></Link>],
    ["Status", <><StatusChip status={run.status} /> <RcChip rc={run.return_code} /> <span className="muted">{rcText(run.return_code)}</span></>],
    ["Mode", <>{run.mode ?? <span className="muted">not set</span>}{typeof p.mode === "string" && p.mode !== run.mode && <span className="muted"> (params.mode: {p.mode as string})</span>}{typeof p.rebuild_layer === "string" && <> · rebuild layer <code>{p.rebuild_layer as string}</code></>}</>],
    ["Started · ended", <>{fmtTime(run.started_at, { year: true })} → {run.ended_at ? fmtTime(run.ended_at) : <span className="s-run">still running</span>} <span className="muted">({fmtDuration(run.duration_ms)})</span></>],
    ["Attempts · retries", <>{run.attempts == null ? <NotRecorded /> : run.attempts}{" · "}{run.retries == null ? <NotRecorded /> : `${run.retries} transient retr${run.retries === 1 ? "y" : "ies"}`}{typeof p.resumed_at === "string" && <span className="muted"> · resumed {fmtTime(p.resumed_at as string)}</span>}</>],
  ];
  if (run.failed_step) {
    items.push([
      "Failed step",
      <>
        <code>{run.failed_step}</code>
        {run.status === "succeeded" && <span className="muted"> on an earlier attempt; the resumed attempt finished the run</span>}
        {failedStep && <span className="cell-sub">{failedStep.entity ? `${failedStep.entity}: ` : ""}{stepMessage(failedStep.message)}</span>}
      </>,
    ]);
  }
  if (backfill) items.push(["Backfill window", `${fmtTime(backfill[0])} → ${fmtTime(backfill[1])}`]);
  if (interval) items.push(["Data interval", `${fmtTime(interval[0])} → ${fmtTime(interval[1])}`]);
  items.push(
    ["Config", <><code title={run.config_hash}>{shortHash(run.config_hash, 12)}</code>{run.config_changed ? <> <Badge tone="warn">changed</Badge> <span className="muted">previous run had <code>{shortHash(run.previous_config_hash, 12)}</code></span></> : <span className="muted"> same as the previous run</span>}</>],
    ["Previous · next run", <>{run.previous_run_id ? <Link to={`/runs/${run.previous_run_id}`}>#{run.previous_run_id}</Link> : DASH} · {run.next_run_id ? <Link to={`/runs/${run.next_run_id}`}>#{run.next_run_id}</Link> : <span className="muted">none yet</span>}</>],
  );
  return (
    <>
      <div className="tiles" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(140px, 1fr))" }}>
        <Tile label="Rows read" value={fmtInt(run.rows_read)} />
        <Tile label="Rows written" value={fmtInt(run.rows_written)} />
        <Tile label="Rows quarantined" value={fmtInt(run.rows_quarantined)} tone={run.rows_quarantined ? "warn" : undefined} />
        <Tile label="Breaches" value={fmtInt(run.breaches)} tone={run.breaches ? "warn" : undefined} sub={`of ${r.observations.length} observations`} />
        <Tile label="Steps" value={fmtInt(r.steps.length)} sub={`${r.steps.filter((s) => s.status === "failed").length} failed`}
          tone={r.steps.some((s) => s.status === "failed") ? (run.status === "failed" ? "fail" : "warn") : undefined} />
      </div>
      <KV items={items} />
    </>
  );
}

function Body({ r }: { r: Report }) {
  const { hash } = useLocation();
  useEffect(() => {
    if (hash) document.getElementById(hash.slice(1))?.scrollIntoView();
  }, [hash]);
  const sections: (TocItem & { body: ReactNode; note?: ReactNode })[] = [
    { n: 1, id: "summary", title: "Summary", state: summaryState(r), body: <Summary r={r} /> },
    { n: 2, id: "steps", title: "Steps", state: stepsState(r), body: <Steps r={r} /> },
    { n: 3, id: "entities", title: "Entities", state: entitiesState(r), body: <Entities r={r} />,
      note: "Rows per layer from ctl.reconciliation: source → bronze → silver → gold, with quarantine taken out before silver. A chip says whether the layer's count reconciles with the source." },
    { n: 4, id: "quality", title: "Quality", state: qualityState(r), body: <Quality r={r} /> },
    { n: 5, id: "observations", title: "Observations", state: obsState(r), body: <Observations r={r} />,
      note: "ctl.observation: each metric against the band it was judged by; the small line is the same metric over the previous runs of this pipeline and entity." },
    { n: 6, id: "data", title: "Data", state: r.entities.some((e) => (e.bronze_rows ?? 0) > 0) ? "ok" : "not recorded", body: <Data r={r} />,
      note: "Bronze rows this run landed (_run_id = this run) and rows it quarantined. PII comes masked from the API." },
    { n: 7, id: "params", title: "Params", state: Object.keys(r.run.params).length ? "ok" : "not recorded", body: <JsonView value={r.run.params} />,
      note: "ctl.run.params as stored." },
  ];
  return (
    <div className="report">
      <Toc items={sections} />
      <div>
        {sections.map((s) => (
          <Section key={s.id} n={s.n} id={s.id} title={s.title} state={s.state} note={s.note}>
            {s.body}
          </Section>
        ))}
      </div>
    </div>
  );
}

export default function RunReport() {
  const { runId = "" } = useParams();
  const navigate = useNavigate();
  const rep = useLoad(() => api.run(runId), [runId]);
  const run = rep.data?.run;
  return (
    <>
      <Crumbs trail={[{ label: "Runs", to: "/runs" }, ...(run ? [{ label: run.pipeline_id, to: `/pipelines/${run.pipeline_id}` }] : []), { label: `Run #${runId}` }]} />
      <div className="page-head">
        <div>
          <h2>Run #{runId}{run && <span className="muted" style={{ fontWeight: 400 }}> · {run.pipeline_id}</span>}</h2>
          <p className="lede">
            One run, step by step: what it read, what each layer holds after it, which rules matched, how its observations compare with
            their bands, and the rows it landed.
          </p>
        </div>
        {run && (
          <div className="right">
            <StatusChip status={run.status} />
            {run.config_changed && <Badge tone="warn">config changed</Badge>}
            {(run.attempts ?? 1) > 1 && <Badge tone="warn">{run.attempts} attempts</Badge>}
            <button disabled={!run.previous_run_id} onClick={() => navigate(`/runs/${run.previous_run_id}`)}>← #{run.previous_run_id ?? DASH}</button>
            <button disabled={!run.next_run_id} onClick={() => navigate(`/runs/${run.next_run_id}`)}>#{run.next_run_id ?? DASH} →</button>
          </div>
        )}
      </div>
      <Load state={rep}>
        {(r) => (
          <>
            <Body r={r} />
            <CitingAnalyses runId={r.run.run_id} pipelineId={r.run.pipeline_id} />
          </>
        )}
      </Load>
    </>
  );
}
