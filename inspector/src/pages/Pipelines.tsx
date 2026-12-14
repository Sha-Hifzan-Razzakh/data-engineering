// Screen 2: Pipelines - one row per pipeline in ctl.pipeline; a row opens the pipeline page.
import { Link, useNavigate } from "react-router-dom";

import { api, useLoad } from "../api";
import { DataTable } from "../components/DataTable";
import { fmtCompact, fmtDuration, fmtInt, fmtTime, shortHash } from "../components/format";
import { Badge, Load, StatusChip } from "../components/ui";
import type { PipelineRow, RunCounts } from "../types";

function Counts({ c }: { c: RunCounts }) {
  const parts: [keyof RunCounts, string][] = [["succeeded", "s-ok"], ["failed", "s-fail"], ["skipped", "s-none"], ["running", "s-run"]];
  return (
    <span>
      {parts.filter(([k]) => c[k]).map(([k, cls]) => (
        <span key={k} className="nowrap" style={{ display: "block" }}>
          <span className={cls} style={{ fontWeight: 600 }}>{c[k]}</span> {k}
        </span>
      ))}
      {!parts.some(([k]) => c[k]) && <span className="muted">no runs</span>}
    </span>
  );
}

export default function Pipelines() {
  const navigate = useNavigate();
  const data = useLoad(() => api.pipelines(), []);
  return (
    <>
      <h2>Pipelines</h2>
      <p className="lede">
        Every pipeline registered in <code>ctl.pipeline</code>: its config, its last run, what it did in the last 7 days and the DAG
        that schedules it. Click a pipeline for its page.
      </p>
      <div className="panel">
        <Load state={data}>
          {(d) => (
            <DataTable<PipelineRow>
              rows={d.items}
              rowKey={(p) => p.pipeline_id}
              onRowClick={(p) => navigate(`/pipelines/${p.pipeline_id}`)}
              urlKey="pl"
              empty="No pipelines registered."
              columns={[
                {
                  key: "pipeline_id", label: "Pipeline", width: "34%", sort: (p) => p.pipeline_id, render: (p) => (
                    <>
                      <Link to={`/pipelines/${p.pipeline_id}`} onClick={(e) => e.stopPropagation()}><code>{p.pipeline_id}</code></Link>
                      {!p.enabled && <> <StatusChip status="skipped" label="disabled" /></>}
                      <span className="cell-sub">{p.description}</span>
                      <span className="cell-sub">{p.entities} {p.entities === 1 ? "entity" : "entities"} · {p.owner}{p.tags?.length ? ` · ${p.tags.join(", ")}` : ""}</span>
                    </>
                  ),
                },
                {
                  key: "config", label: "Config", nowrap: true, render: (p) => (
                    <>v{p.version} · <code title={p.config_hash}>{shortHash(p.config_hash)}</code><span className="cell-sub">applied {fmtTime(p.applied_at, { seconds: false })}</span></>
                  ),
                },
                {
                  key: "last_run", label: "Last run", nowrap: true, sort: (p) => p.last_run?.started_at, render: (p) =>
                    p.last_run ? (
                      <>
                        <StatusChip status={p.last_run.status} /> <Link to={`/runs/${p.last_run.run_id}`} onClick={(e) => e.stopPropagation()}>#{p.last_run.run_id}</Link>
                        <span className="cell-sub">{fmtTime(p.last_run.started_at, { seconds: false })} · {fmtDuration(p.last_run.duration_ms)}</span>
                      </>
                    ) : <span className="muted">never ran</span>,
                },
                { key: "runs_7d", label: "Runs, 7 days", render: (p) => <Counts c={p.runs_7d} /> },
                {
                  key: "rows", label: "Rows, 7 days", title: "rows written, rows quarantined", align: "right", sort: (p) => p.rows_written_7d, render: (p) => (
                    <>
                      <span title={fmtInt(p.rows_written_7d)}>{fmtCompact(p.rows_written_7d)}</span>
                      <span className="cell-sub">{p.rows_quarantined_7d ? <span className="s-warn">{fmtInt(p.rows_quarantined_7d)} quarantined</span> : "none quarantined"}</span>
                    </>
                  ),
                },
                {
                  key: "attention", label: "Attention", title: "open quarantine rows, stale entities", align: "right", sort: (p) => (p.open_quarantine ?? 0) + p.stale_entities, render: (p) => (
                    <>
                      {p.open_quarantine ? <Link className="s-warn" to={`/quarantine?pipeline_id=${p.pipeline_id}`} onClick={(e) => e.stopPropagation()}>{fmtInt(p.open_quarantine)} open</Link> : <span className="muted">0 open</span>}
                      <span className="cell-sub">{p.stale_entities ? <span className="s-warn">{p.stale_entities} stale</span> : "0 stale"}</span>
                    </>
                  ),
                },
                {
                  key: "schedule", label: "Schedule", render: (p) =>
                    p.schedule ? (
                      <>
                        <Link to={`/schedules#${p.schedule.dag_id}`} onClick={(e) => e.stopPropagation()}><code>{p.schedule.dag_id}</code></Link>
                        <span className="cell-sub"><code>{p.schedule.schedule ?? "on assets"}</code> {p.schedule.timezone && <Badge>{p.schedule.timezone}</Badge>}</span>
                      </>
                    ) : <span className="muted">no DAG</span>,
                },
              ]}
            />
          )}
        </Load>
      </div>
    </>
  );
}
