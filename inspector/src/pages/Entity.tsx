// Screen 6: the Entity page (spec section 3 item 6): column map, layers with rows, watermark history, observation trends,
// quarantine by rule and data tabs bronze / silver / quarantine. Same numbered sections and contents as the reports.
import type { ReactNode } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import { api, useLoad } from "../api";
import { BandLine, ProgressBar } from "../components/charts";
import { DataTable } from "../components/DataTable";
import { fmtAge, fmtCompact, fmtDuration, fmtInt, fmtNum, fmtTime, metricText, shortRule } from "../components/format";
import { RowsTable } from "../components/RowsTable";
import {
  Badge, ChartFrame, Crumbs, Empty, ErrorBox, KV, Load, NotRecorded, Section, Tile, Toc, type LegendItem, type TocItem,
} from "../components/ui";
import type { ColumnMap, EntityDetail, ObservationSeries, RowsLayer } from "../types";
import { ruleLabel } from "./Pipeline";

const BAND_LEGEND: LegendItem[] = [
  { label: "value", color: "var(--series-1)" },
  { label: "expected band", color: "", kind: "band" },
  { label: "breached", color: "var(--status-fail)" },
];

function ColumnTable({ cols, entityName }: { cols: ColumnMap[]; entityName: string }) {
  return (
    <DataTable<ColumnMap>
      rows={cols}
      rowKey={(c) => c.ordinal}
      urlKey="cols"
      columns={[
        { key: "ordinal", label: "#", align: "right", sort: (c) => c.ordinal, render: (c) => c.ordinal },
        { key: "map", label: "Target ← source", sort: (c) => c.target_column, render: (c) => (
          <span className="nowrap">
            <code style={{ fontWeight: 600 }}>{c.target_column}</code>
            <span className="cell-sub">← <code>{c.source_columns.join(", ")}</code></span>
          </span>
        ) },
        { key: "type", label: "Type", nowrap: true, render: (c) => <code>{c.target_type ?? "–"}</code> },
        { key: "transform", label: "Transform · default", render: (c) => (
          <>
            {c.transform ? <code className="wrap-any">{c.transform}</code> : <span className="muted">as is</span>}
            {c.default_value != null && <span className="cell-sub">default <code>{c.default_value}</code></span>}
          </>
        ) },
        { key: "pii", label: "PII", sort: (c) => Number(c.is_pii), render: (c) => (c.is_pii ? <Badge tone="warn" title="masked as ••• by the API">PII</Badge> : <span className="muted">–</span>) },
        { key: "ref", label: "References", render: (c) => (c.references ? <><code className="wrap-any">{c.references}</code><span className="cell-sub">missing: {c.on_missing ?? "–"}</span></> : <span className="muted">–</span>) },
        { key: "rules", label: "Rules", render: (c) => (c.rule_ids.length ? c.rule_ids.map((r) => <div key={r}><code style={{ fontSize: 11.5 }} title={r}>{ruleLabel(r, entityName)}</code></div>) : <span className="muted">–</span>) },
      ]}
    />
  );
}

function Trends({ series }: { series: ObservationSeries[] }) {
  if (!series.length) return <Empty>No observations recorded for this entity (the P2 API pipelines do not write ctl.observation).</Empty>;
  // null rates that never moved from 0 are summarised in one line instead of flat charts
  const flat = series.filter((s) => s.metric.startsWith("null_rate:") && s.points.every((p) => (p.value ?? 0) === 0));
  const charts = series.filter((s) => !flat.includes(s));
  return (
    <>
      <div className="grid2">
        {charts.map((s) => {
          const breached = s.points.filter((p) => p.breached).length;
          return (
            <ChartFrame key={s.metric} title={metricText(s.metric)}
              encodes={`Value per run (last ${s.points.length}) against the band it was judged by.${breached ? ` ${breached} breached.` : ""}`}
              legend={BAND_LEGEND}
              table={{ columns: ["run", "observed", "value", "low", "high", "breached"], rows: s.points.map((p) => [p.run_id, fmtTime(p.observed_at), p.value, p.low, p.high, p.breached ? "yes" : "no"]) }}>
              <BandLine points={s.points.map((p) => ({ label: `#${p.run_id}`, value: p.value, low: p.low, high: p.high, breached: p.breached }))} fmt={(v) => fmtCompact(v)} />
            </ChartFrame>
          );
        })}
      </div>
      {flat.length > 0 && (
        <p className="note">
          Always 0 over the shown runs: {flat.map((s) => <code key={s.metric} style={{ marginRight: 8 }}>{s.metric}</code>)}
        </p>
      )}
    </>
  );
}

function DataTabs({ pid, entity, hasSilver }: { pid: string; entity: string; hasSilver: boolean }) {
  const [params, setParams] = useSearchParams();
  const layers: RowsLayer[] = hasSilver ? ["bronze", "silver", "quarantine"] : ["bronze", "quarantine"];
  const layer = (layers.find((l) => l === params.get("layer")) ?? "bronze") as RowsLayer;
  const page = Math.max(1, Number(params.get("rpage") || 1));
  const rows = useLoad(() => api.entityRows(pid, entity, layer, { page, page_size: 25 }), [pid, entity, layer, page]);
  const set = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    setParams(next, { replace: true });
  };
  return (
    <>
      <div className="tabs" role="tablist">
        {layers.map((l) => (
          <button key={l} className={l === layer ? "on" : ""} onClick={() => set({ layer: l === "bronze" ? null : l, rpage: null, "rows.cols": null })}>{l}</button>
        ))}
      </div>
      {rows.error ? <ErrorBox error={rows.error} /> : rows.loading || !rows.data ? <p className="muted">Loading…</p> : (
        <RowsTable page={rows.data} urlKey="rows" onPage={(n) => set({ rpage: n > 1 ? String(n) : null })} />
      )}
    </>
  );
}

function Body({ d, pid }: { d: EntityDetail; pid: string }) {
  const e = d.entity;
  const q = d.quarantine;
  const breaches = d.observations.reduce((n, s) => n + s.points.filter((p) => p.breached).length, 0);
  const sections: (TocItem & { body: ReactNode; note?: ReactNode })[] = [
    {
      n: 1, id: "summary", title: "Summary", state: q.open || breaches ? "warning" : "ok",
      body: (
        <>
          <div className="tiles" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(128px, 1fr))" }}>
            <Tile label="Bronze rows" value={`${e.rows.estimated ? "≈ " : ""}${fmtCompact(e.rows.bronze)}`} title={fmtInt(e.rows.bronze)} />
            <Tile label="Silver rows" value={`${e.rows.estimated ? "≈ " : ""}${fmtCompact(e.rows.silver)}`} title={fmtInt(e.rows.silver)} />
            <Tile label="Open quarantine" value={fmtInt(q.open)} tone={q.open ? "warn" : undefined} to={`/quarantine?pipeline_id=${pid}&entity=${e.entity}`} sub={`${fmtInt(q.resolved)} resolved · ${fmtInt(q.discarded)} discarded`} />
            <Tile label="Watermark age" value={e.watermark ? fmtAge(e.watermark.age_minutes) : "–"} sub={e.watermark ? `moved by run #${e.watermark.last_run_id}` : e.load_type === "full" ? "full load: no watermark" : "no watermark yet"} />
            <Tile label="Columns" value={fmtInt(e.columns)} sub={`${e.pii_columns} PII · ${e.rules} rules`} />
            <Tile label="Breaches" value={fmtInt(breaches)} tone={breaches ? "warn" : undefined} sub="in the shown runs" />
          </div>
          <KV items={[
            ["Tables", <><code>src.{e.source_table}</code> → <code>{e.bronze}</code> → <code>{e.silver ?? "–"}</code> · quarantine <code>{e.quarantine_table ?? "–"}</code></>],
            ["Load", <>{e.load_type}{e.watermark_column && <> on <code>{e.watermark_column}</code>, overlap {e.overlap}</>}</>],
            ["Primary key", <code>{e.primary_key.join(", ")}</code>],
            ["Source filter", e.source_filter ? <code className="wrap-any">{e.source_filter}</code> : <span className="muted">none</span>],
            ["Watermark", e.watermark ? <>{fmtTime(e.watermark.last_value)} <span className="muted">(moved {fmtTime(e.watermark.updated_at)} by <Link to={`/runs/${e.watermark.last_run_id}`}>#{e.watermark.last_run_id}</Link>)</span></> : <NotRecorded what="none" />],
            ["State", e.enabled ? "enabled" : "disabled"],
          ]} />
        </>
      ),
    },
    { n: 2, id: "columns", title: "Column map", state: d.columns.length ? "ok" : "not recorded", body: <ColumnTable cols={d.columns} entityName={e.entity} />,
      note: "ctl.column_map: how each silver column is made from the source columns, with PII flags, references and the rules on it." },
    {
      n: 3, id: "layers", title: "Layers", state: d.layers.length ? "ok" : "not recorded",
      body: (
        <DataTable
          rows={d.layers}
          rowKey={(l) => l.layer}
          columns={[
            { key: "layer", label: "Layer", render: (l) => <strong>{l.layer}</strong> },
            { key: "table", label: "Table", render: (l) => <code>{l.table}</code> },
            { key: "rows", label: "Rows", align: "right", render: (l) => <span title={l.estimated ? "estimated from pg_class.reltuples" : "exact count"}>{l.estimated ? "≈ " : ""}{fmtInt(l.rows)}</span> },
            { key: "last", label: "Last written", render: (l) => fmtTime(l.last_ingested_at) },
          ]}
        />
      ),
    },
    {
      n: 4, id: "watermark", title: "Watermark history", state: d.watermark_history.length ? "ok" : "not recorded",
      body: d.watermark_history.length ? (
        <DataTable
          rows={d.watermark_history}
          rowKey={(w) => w.run_id}
          pageSize={10}
          urlKey="wm"
          columns={[
            { key: "run", label: "Run", render: (w) => <Link to={`/runs/${w.run_id}`}>#{w.run_id}</Link> },
            { key: "from", label: "From", render: (w) => fmtTime(w.from) },
            { key: "to", label: "To", render: (w) => fmtTime(w.to) },
            { key: "span", label: "Window", align: "right", render: (w) => (w.from && w.to ? fmtDuration(Date.parse(w.to) - Date.parse(w.from)) : "–") },
            { key: "ended", label: "Run ended", render: (w) => fmtTime(w.ended_at) },
          ]}
        />
      ) : (
        <Empty>{e.load_type === "full" ? "A full load: every run reads the whole table, so there is no watermark." : "No run has moved this entity's watermark yet."}</Empty>
      ),
      note: "Each run's window on the watermark column. A window longer than a day follows a run that did not move the watermark (a skip or a code 3).",
    },
    { n: 5, id: "observations", title: "Observation trends", state: d.observations.length ? (breaches ? "warning" : "ok") : "not recorded", body: <Trends series={d.observations} /> },
    {
      n: 6, id: "quarantine", title: "Quarantine by rule", state: q.open ? "warning" : q.resolved + q.discarded ? "ok" : "not recorded",
      body: (
        <DataTable
          rows={q.by_rule}
          rowKey={(r) => r.rule_id}
          empty="Nothing was ever quarantined for this entity."
          columns={[
            { key: "rule", label: "Rule", render: (r) => <code>{shortRule(r.rule_id)}</code> },
            { key: "open", label: "Open", align: "right", render: (r) => (r.open ? <Link className="s-warn" to={`/quarantine?pipeline_id=${pid}&entity=${e.entity}&rule_id=${encodeURIComponent(r.rule_id)}`}>{fmtInt(r.open)}</Link> : "0") },
            { key: "resolved", label: "Resolved", align: "right", render: (r) => fmtInt(r.resolved) },
            { key: "discarded", label: "Discarded", align: "right", render: (r) => fmtInt(r.discarded) },
            { key: "oldest", label: "Oldest open", render: (r) => (r.oldest_open_at ? fmtTime(r.oldest_open_at, { seconds: false }) : <span className="muted">none open</span>) },
            { key: "bar", label: "", render: (r) => <ProgressBar counts={{ open: r.open, resolved: r.resolved, discarded: r.discarded }} order={["resolved", "discarded", "open"]} /> },
          ]}
        />
      ),
    },
    { n: 7, id: "data", title: "Data", state: "ok", body: <DataTabs pid={pid} entity={e.entity} hasSilver={!!e.silver} />,
      note: "The newest rows of each layer (latest first). PII comes masked from the API." },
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

export default function Entity() {
  const { id = "", entity = "" } = useParams();
  const data = useLoad(() => api.entity(id, entity), [id, entity]);
  return (
    <>
      <Crumbs trail={[{ label: "Pipelines", to: "/pipelines" }, { label: id, to: `/pipelines/${id}` }, { label: entity }]} />
      <h2>{entity} <span className="muted" style={{ fontWeight: 400 }}>· {id}</span></h2>
      <p className="lede">
        One entity of the pipeline: how its columns are mapped, what each layer holds, how its watermark and observations moved, what
        was quarantined, and its newest rows.
        {data.data && <> {fmtNum(data.data.watermark_history.length)} windows and {fmtNum(data.data.observations.length)} metrics shown.</>}
      </p>
      <Load state={data}>{(d) => <Body d={d} pid={id} />}</Load>
    </>
  );
}
