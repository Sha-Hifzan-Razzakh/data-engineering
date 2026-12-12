// Screen 3: the Pipeline page (spec section 3 item 3): 1 Summary · 2 Configuration · 3 Entities and data · 4 Quality rules
// · 5 Runs · 6 Observations · 7 Schedule, with the same sticky contents and state dots as the run report.
import type { ReactNode } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";

import { api, useLoad, type Loaded } from "../api";
import { BandBar, Sparkline } from "../components/charts";
import { YamlView } from "../components/CodeView";
import { DataTable } from "../components/DataTable";
import { fmtAge, fmtCompact, fmtDuration, fmtInt, fmtNum, fmtTime, metricText, shortHash, shortRule } from "../components/format";
import {
  Badge, Crumbs, Empty, ErrorBox, KV, Load, NotRecorded, Section, StatusChip, Tile, Toc, type TocItem,
} from "../components/ui";
import type { EntityRow, Overview, PipelineDetail, RuleRow } from "../types";
import { RunsTable } from "./Runs";

function rowsText(n: number | null, estimated: boolean): ReactNode {
  if (n == null) return <span className="muted">–</span>;
  return <span title={`${fmtInt(n)}${estimated ? " (estimated from pg_class.reltuples)" : ""}`}>{estimated ? "≈ " : ""}{fmtCompact(n)}</span>;
}

export function isStale(e: EntityRow, maxMinutes: number | null): boolean | null {
  if (maxMinutes == null || e.watermark?.age_minutes == null) return null;
  return e.watermark.age_minutes > maxMinutes;
}

function Configuration({ d }: { d: PipelineDetail }) {
  const c = d.config;
  return (
    <>
      <KV items={[
        ["File", c.path ? <code>{c.path}</code> : <NotRecorded what="no pipeline.yaml matched this pipeline id" />],
        ["Config hash", <><code>{c.hash}</code> <span className="muted">applied</span></>],
        ["File hash", c.file_hash == null ? <NotRecorded what="the file was not read" /> : (
          <>
            <code>{c.file_hash}</code>{" "}
            {c.file_hash !== c.hash
              ? <Badge tone="warn" title="pipeline.yaml on disk has changed since this config was applied; the next run applies it">file differs from applied config</Badge>
              : <span className="muted">same as applied</span>}
          </>
        )],
        ["Applied", fmtTime(d.pipeline.applied_at, { year: true })],
      ]} />
      <h4 style={{ margin: "14px 0 6px" }}>Config versions</h4>
      <DataTable
        rows={c.versions}
        rowKey={(v) => v.config_hash}
        empty="No runs recorded a config hash."
        columns={[
          { key: "hash", label: "Config hash", render: (v) => <><code title={v.config_hash}>{shortHash(v.config_hash, 12)}</code> {v.current && <Badge tone="accent">current</Badge>}</> },
          { key: "first", label: "First run", render: (v) => (v.first_run_id ? <Link to={`/runs/${v.first_run_id}`}>#{v.first_run_id}</Link> : "–") },
          { key: "first_seen", label: "First seen", render: (v) => fmtTime(v.first_seen, { year: true }) },
          { key: "last_seen", label: "Last seen", render: (v) => fmtTime(v.last_seen, { year: true }) },
          { key: "runs", label: "Runs", align: "right", render: (v) => fmtInt(v.runs) },
        ]}
      />
      <h4 style={{ margin: "14px 0 6px" }}>pipeline.yaml</h4>
      {c.yaml ? <YamlView text={c.yaml} /> : <NotRecorded what="The YAML text was not found under specs/ (INSPECT_REPO_ROOT)." />}
    </>
  );
}

function Entities({ d }: { d: PipelineDetail }) {
  const navigate = useNavigate();
  const pid = d.pipeline.pipeline_id;
  const fmax = d.observability.freshness_max_minutes;
  return (
    <>
      <DataTable<EntityRow>
        rows={d.entities}
        rowKey={(e) => e.entity}
        onRowClick={(e) => navigate(`/pipelines/${pid}/entities/${e.entity}`)}
        urlKey="ent"
        columns={[
          { key: "entity", label: "Entity", width: 190, sort: (e) => e.entity, render: (e) => (
            <>
              <Link to={`/pipelines/${pid}/entities/${e.entity}`} onClick={(ev) => ev.stopPropagation()}>{e.entity}</Link>
              {!e.enabled && <> <StatusChip status="skipped" label="disabled" /></>}
              <span className="cell-sub nowrap">{e.load_type} · key <code>{e.primary_key.join(", ")}</code></span>
              <span className="cell-sub nowrap">{e.columns} cols · {e.pii_columns} PII · {e.rules} rule{e.rules === 1 ? "" : "s"}</span>
            </>
          ) },
          { key: "tables", label: "Tables: source → bronze → silver, quarantine", render: (e) => (
            <span style={{ fontSize: 12.5 }}>
              <code>{e.source_table}</code> → <code>{e.bronze}</code> → <code>{e.silver ?? "–"}</code>
              <span className="cell-sub"><code>{e.quarantine_table ?? "no quarantine table"}</code></span>
            </span>
          ) },
          { key: "rows", label: "Rows bronze · silver", align: "right", sort: (e) => e.rows.silver, render: (e) => (
            <>{rowsText(e.rows.bronze, e.rows.estimated)}<span className="cell-sub">{rowsText(e.rows.silver, e.rows.estimated)}</span></>
          ) },
          { key: "watermark", label: "Watermark age", sort: (e) => e.watermark?.age_minutes, render: (e) => {
            if (!e.watermark) return <span className="muted">{e.load_type === "full" ? "full load" : "none yet"}</span>;
            const stale = isStale(e, fmax);
            return (
              <>
                <span className={stale ? "s-warn" : undefined}>{fmtAge(e.watermark.age_minutes)}</span>
                <span className="cell-sub">on {e.watermark_column}, overlap {e.overlap}</span>
              </>
            );
          } },
          { key: "open_quarantine", label: "Open q.", title: "open quarantine rows", align: "right", sort: (e) => e.open_quarantine, render: (e) =>
            e.open_quarantine ? <Link className="s-warn" to={`/quarantine?pipeline_id=${pid}&entity=${e.entity}`} onClick={(ev) => ev.stopPropagation()}>{fmtInt(e.open_quarantine)}</Link> : fmtInt(e.open_quarantine) },
        ]}
      />
      {d.entities.some((e) => e.rows.estimated) && <p className="note">≈ marks counts estimated from pg_class.reltuples (tables above 100,000 rows).</p>}
      <h4 style={{ margin: "14px 0 6px" }}>Gold tables</h4>
      {d.gold.length ? (
        <div className="row" style={{ gap: 6 }}>
          {d.gold.map((g) => (
            <span key={g.table} className="badge" style={{ fontSize: 12 }}>
              <code>{g.table}</code> · {rowsText(g.rows, g.estimated)}
            </span>
          ))}
        </div>
      ) : (
        <NotRecorded what="Not listed for this pipeline (the API lists gold tables for P1 only)." />
      )}
    </>
  );
}

/** "e1_p1_core_banking.transaction.amount_czk.non_negative" -> "amount_czk.non_negative" (entity shown under it). */
export function ruleLabel(ruleId: string, entity: string): string {
  const short = shortRule(ruleId);
  return short.startsWith(`${entity}.`) ? short.slice(entity.length + 1) : short;
}

function Rules({ rules }: { rules: RuleRow[] }) {
  const entities = Array.from(new Set(rules.map((r) => r.entity)));
  return (
    <DataTable<RuleRow>
      rows={rules}
      rowKey={(r) => r.rule_id}
      urlKey="rules"
      pageSize={15}
      empty="No quality rules registered."
      defaultSort={{ key: "q", desc: true }}
      columns={[
        { key: "rule", label: "Rule · entity", width: 220, sort: (r) => r.rule_id, render: (r) => (
          <>
            <code title={r.rule_id} className="wrap-any">{ruleLabel(r.rule_id, r.entity)}</code>
            <span className="cell-sub">{r.entity}{!r.enabled && " · disabled"}</span>
          </>
        ) },
        { key: "expression", label: "Kind · expression", sort: (r) => entities.indexOf(r.entity), render: (r) => (
          <>
            <span className="muted">{r.kind}</span>
            <span className="cell-sub mono wrap-any clamp3" style={{ color: "var(--text)" }} title={r.expression}>{r.expression}</span>
          </>
        ) },
        { key: "action", label: "Severity · action", sort: (r) => r.action, nowrap: true, render: (r) => <>{r.severity}<span className="cell-sub">{r.action}</span></> },
        { key: "q", label: "Quarantined, 7 days", align: "right", sort: (r) => r.quarantined_7d ?? -1, render: (r) => (r.quarantined_7d == null ? <span className="muted" title="the rule does not quarantine">n/a</span> : r.quarantined_7d ? <span className="s-warn">{fmtInt(r.quarantined_7d)}</span> : "0") },
      ]}
    />
  );
}

/** Observations: breaches from /overview?days=30 and, per metric, the latest values from the newest report that has them. */
function Observations({ d, overview }: { d: PipelineDetail; overview: Loaded<Overview> }) {
  const pid = d.pipeline.pipeline_id;
  const latest = useLoad(async () => {
    const runs = await api.pipelineRuns(pid, { page_size: 10 });
    for (const r of runs.items.filter((x) => x.status !== "running" && x.status !== "skipped")) {
      try {
        const rep = await api.run(r.run_id);
        if (rep.observations.length) return rep;
      } catch {
        /* an older report may be missing: keep looking */
      }
    }
    return null;
  }, [pid]);
  const breaches = (overview.data?.breaches ?? []).filter((b) => b.pipeline_id === pid);
  const o = d.observability;
  return (
    <>
      <KV items={[
        ["freshness_max", o.freshness_max_minutes == null ? <span className="muted">not set</span> : fmtAge(o.freshness_max_minutes)],
        ["volume_band", o.volume_band == null ? <span className="muted">default (±50%)</span> : `±${Math.round(o.volume_band * 100)}% around the median of recent runs`],
        ["null_rate", o.null_rate == null ? <span className="muted">not set</span> : Array.isArray(o.null_rate) ? o.null_rate.join(", ") : o.null_rate],
        ["distribution", o.distribution.length ? o.distribution.join(", ") : <span className="muted">none</span>],
      ]} />
      <h4 style={{ margin: "14px 0 6px" }}>Breaches in the last 30 days ({breaches.length})</h4>
      {overview.error ? <ErrorBox error={overview.error} /> : (
        <DataTable
          rows={breaches}
          rowKey={(b) => `${b.run_id}-${b.entity}-${b.metric}`}
          pageSize={6}
          urlKey="br"
          empty="No breaches."
          columns={[
            { key: "run", label: "Run", nowrap: true, render: (b) => <><Link to={`/runs/${b.run_id}#observations`}>#{b.run_id}</Link><span className="cell-sub">{fmtTime(b.observed_at, { seconds: false })}</span></> },
            { key: "what", label: "Entity · metric", render: (b) => <>{b.entity}<span className="cell-sub">{metricText(b.metric)}</span></> },
            { key: "v", label: "Value · expected", align: "right", render: (b) => <>{fmtNum(b.value)}<span className="cell-sub">{fmtNum(b.expected_low)} – {fmtNum(b.expected_high)}</span></> },
            { key: "bar", label: "", render: (b) => <BandBar value={b.value} low={b.expected_low} high={b.expected_high} breached width={140} /> },
          ]}
        />
      )}
      <h4 style={{ margin: "14px 0 6px" }}>
        Latest values per metric {latest.data && <span className="muted" style={{ fontWeight: 400 }}>· run <Link to={`/runs/${latest.data.run.run_id}#observations`}>#{latest.data.run.run_id}</Link>, with its previous runs</span>}
      </h4>
      {latest.loading ? <p className="muted">Loading…</p> : !latest.data ? (
        <Empty>No recent run wrote observations{pid.startsWith("e1_p2") ? " (the P2 API pipelines do not write ctl.observation)" : ""}.</Empty>
      ) : (
        <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))", gap: 8 }}>
          {latest.data.observations.map((ob) => (
            <div key={`${ob.entity}-${ob.metric}`} className="panel" style={{ padding: "8px 10px", marginBottom: 0, borderColor: ob.breached ? "var(--status-warn)" : undefined }}>
              <div style={{ fontSize: 12, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }} title={`${ob.entity} · ${ob.metric}`}>
                <strong>{ob.entity}</strong> <span className="muted">{ob.metric}</span>
              </div>
              <div className="row" style={{ justifyContent: "space-between", alignItems: "flex-end" }}>
                <span style={{ fontSize: 16, fontWeight: 600 }}>{fmtNum(ob.value)}</span>
                <Sparkline values={[...ob.history.map((h) => h.value), ob.value]} low={ob.expected_low} high={ob.expected_high} breachedLast={ob.breached} width={110} height={28} />
              </div>
              <div className="muted" style={{ fontSize: 11 }}>
                {ob.expected_low == null && ob.expected_high == null ? "no band" : `expected ${fmtNum(ob.expected_low)} – ${fmtNum(ob.expected_high)}`}
                {ob.breached && <span className="s-warn"> · breached</span>}
              </div>
            </div>
          ))}
        </div>
      )}
    </>
  );
}

function Schedule({ d }: { d: PipelineDetail }) {
  const s = d.pipeline.schedule;
  const all = useLoad(() => api.schedules(), []);
  if (!s) return <Empty>No DAG runs this pipeline (PIPELINE_DAGS has no entry for it).</Empty>;
  const dag = all.data?.items.find((x) => x.dag_id === s.dag_id);
  return (
    <>
      <KV items={[
        ["DAG", <Link to={`/schedules#${s.dag_id}`}><code>{s.dag_id}</code></Link>],
        ["Schedule", <><code>{s.schedule ?? "on assets"}</code> {s.timezone && <Badge>{s.timezone}</Badge>}</>],
        ["Description", dag?.description ?? <span className="muted">–</span>],
      ]} />
      {dag && (
        <div style={{ marginTop: 10 }}>
          <DataTable
            rows={dag.tasks}
            rowKey={(t) => t.task_id}
            columns={[
              { key: "task_id", label: "Task", render: (t) => <code>{t.task_id}</code> },
              { key: "callable", label: "Callable", render: (t) => <code>{t.callable}</code> },
              { key: "depends_on", label: "After", render: (t) => (t.depends_on.length ? t.depends_on.join(", ") : <span className="muted">first</span>) },
            ]}
          />
        </div>
      )}
    </>
  );
}

function Body({ d }: { d: PipelineDetail }) {
  const p = d.pipeline;
  const runs = useLoad(() => api.pipelineRuns(p.pipeline_id, { page_size: 50 }), [p.pipeline_id]);
  const overview = useLoad(() => api.overview(30), []);
  const breaches = (overview.data?.breaches ?? []).filter((b) => b.pipeline_id === p.pipeline_id).length;
  const fmax = d.observability.freshness_max_minutes;
  const stale = d.entities.filter((e) => isStale(e, fmax)).length;
  const sections: (TocItem & { body: ReactNode; note?: ReactNode })[] = [
    {
      n: 1, id: "summary", title: "Summary",
      state: p.last_run?.status === "failed" ? "failed" : p.runs_7d.failed || stale || p.open_quarantine ? "warning" : "ok",
      body: (
        <>
          <div className="tiles" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(128px, 1fr))" }}>
            <Tile label="Last run" value={p.last_run ? <Link to={`/runs/${p.last_run.run_id}`}>#{p.last_run.run_id}</Link> : "–"}
              sub={p.last_run ? <><StatusChip status={p.last_run.status} /> {fmtTime(p.last_run.started_at, { seconds: false })}</> : "never ran"} />
            <Tile label="Runs, 7 days" value={fmtInt(p.runs_7d.succeeded + p.runs_7d.failed + p.runs_7d.skipped + p.runs_7d.running)}
              sub={`${p.runs_7d.failed} failed · ${p.runs_7d.skipped} skipped`} tone={p.runs_7d.failed ? "fail" : undefined} />
            <Tile label="Rows written, 7 days" value={fmtCompact(p.rows_written_7d)} title={fmtInt(p.rows_written_7d)} />
            <Tile label="Quarantined, 7 days" value={fmtInt(p.rows_quarantined_7d)} tone={p.rows_quarantined_7d ? "warn" : undefined} />
            <Tile label="Open quarantine" value={fmtInt(p.open_quarantine)} tone={p.open_quarantine ? "warn" : undefined} to={`/quarantine?pipeline_id=${p.pipeline_id}`} />
            <Tile label="Stale entities" value={fmtInt(p.stale_entities)} tone={p.stale_entities ? "warn" : undefined} sub={fmax == null ? "no freshness_max" : `freshness_max ${fmtAge(fmax)}`} />
          </div>
          <KV items={[
            ["Description", p.description ?? "–"],
            ["Owner · version", `${p.owner} · v${p.version}`],
            ["State", p.enabled ? "enabled" : <StatusChip status="skipped" label="disabled" />],
            ["Tags", p.tags?.length ? p.tags.map((t) => <Badge key={t}>{t}</Badge>) : "–"],
            ["Config", <><code>{shortHash(p.config_hash, 12)}</code> <span className="muted">applied {fmtTime(p.applied_at, { year: true })}</span></>],
            ["Last run", p.last_run ? <>{fmtTime(p.last_run.started_at)} · {fmtDuration(p.last_run.duration_ms)} · return code {p.last_run.return_code ?? "–"}</> : "–"],
          ]} />
        </>
      ),
    },
    { n: 2, id: "configuration", title: "Configuration", state: d.config.yaml ? (d.config.versions.length > 1 || (d.config.file_hash != null && d.config.file_hash !== d.config.hash) ? "warning" : "ok") : "not recorded", body: <Configuration d={d} />,
      note: "The pipeline.yaml whose pipeline.id matches, and every config hash its runs have recorded." },
    { n: 3, id: "entities", title: "Entities and data", state: stale ? "warning" : "ok", body: <Entities d={d} />,
      note: "ctl.pipeline_entity with the tables per layer, row counts, watermark age and open quarantine. A row opens the entity." },
    { n: 4, id: "rules", title: "Quality rules", state: d.rules.length ? (d.rules.some((r) => (r.quarantined_7d ?? 0) > 0) ? "warning" : "ok") : "not recorded", body: <Rules rules={d.rules} /> },
    {
      n: 5, id: "runs", title: "Runs", state: runs.data ? (runs.data.items.some((r) => r.status === "failed") ? "warning" : "ok") : "not recorded",
      body: (
        <>
          {runs.error ? <ErrorBox error={runs.error} /> : runs.loading || !runs.data ? <p className="muted">Loading…</p> : <RunsTable rows={runs.data.items} pipeline={false} />}
          {runs.data && <p className="note">The last {runs.data.items.length} of {fmtInt(runs.data.total)} runs. <Link to={`/runs?pipeline_id=${p.pipeline_id}`}>All runs of this pipeline →</Link></p>}
        </>
      ),
    },
    { n: 6, id: "observations", title: "Observations", state: breaches ? "warning" : p.pipeline_id.startsWith("e1_p2") ? "not recorded" : "ok", body: <Observations d={d} overview={overview} /> },
    { n: 7, id: "schedule", title: "Schedule", state: p.schedule ? "ok" : "not recorded", body: <Schedule d={d} /> },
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

export default function Pipeline() {
  const { id = "" } = useParams();
  const data = useLoad(() => api.pipeline(id), [id]);
  return (
    <>
      <Crumbs trail={[{ label: "Pipelines", to: "/pipelines" }, { label: id }]} />
      <div className="page-head">
        <div>
          <h2><code style={{ fontSize: 19 }}>{id}</code></h2>
          <p className="lede">{data.data?.pipeline.description ?? "The pipeline: its configuration, its entities and their data, its rules, runs, observations and schedule."}</p>
        </div>
        {data.data && (
          <div className="right">
            {data.data.config.file_hash != null && data.data.config.file_hash !== data.data.config.hash && <Badge tone="warn">file differs from applied config</Badge>}
            {data.data.pipeline.enabled ? <span className="chip s-ok">enabled</span> : <StatusChip status="skipped" label="disabled" />}
            <Link to={`/runs?pipeline_id=${id}`}><button>All runs</button></Link>
          </div>
        )}
      </div>
      <Load state={data}>{(d) => <Body d={d} />}</Load>
    </>
  );
}
