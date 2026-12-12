// Screen 4: Runs - every run, newest first. Filters, page and sort live in the URL; the CSV export takes the same
// filters (GET /runs.csv). RunsTable is also the Pipeline page's "Runs" section.
import { useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";

import { api, downloadCsv, useLoad } from "../api";
import { DataTable, type Column, type ServerPaging } from "../components/DataTable";
import { fmtDuration, fmtInt, fmtTime, rcText, shortHash } from "../components/format";
import { Badge, ErrorBox, Load, RcChip, StatusChip } from "../components/ui";
import { KNOWN_MODES, type RunFilters, type RunRow, type RunStatus } from "../types";

const STATUSES: RunStatus[] = ["succeeded", "failed", "skipped", "running"];
const MODES = KNOWN_MODES;
const PAGE_SIZE = 50;

export function runColumns(opts: { pipeline?: boolean } = {}): Column<RunRow>[] {
  const cols: Column<RunRow>[] = [
    { key: "run_id", label: "Run", nowrap: true, render: (r) => <Link to={`/runs/${r.run_id}`} onClick={(e) => e.stopPropagation()}>#{r.run_id}</Link> },
    { key: "started_at", label: "Started", nowrap: true, render: (r) => <>{fmtTime(r.started_at)}<span className="cell-sub">{fmtDuration(r.duration_ms)}</span></> },
  ];
  if (opts.pipeline !== false) {
    cols.push({ key: "pipeline_id", label: "Pipeline", render: (r) => <code>{r.pipeline_id}</code> });
  }
  cols.push(
    {
      key: "status", label: "Status", render: (r) => (
        <>
          <span className="nowrap"><StatusChip status={r.status} /> <span title={rcText(r.return_code)}><RcChip rc={r.return_code} /></span></span>
          {r.status === "succeeded" && r.failed_step && <span className="cell-sub" title="params.failed_step from an earlier attempt">recovered from {r.failed_step}</span>}
          {r.status === "failed" && r.failed_step && <span className="cell-sub">at {r.failed_step}</span>}
        </>
      ),
    },
    {
      key: "mode", label: "Mode", nowrap: true, render: (r) => (
        <>
          {r.mode ?? <span className="muted" title="params.mode not set (a gold build or a bootstrap run)">–</span>}
          {(r.attempts ?? 0) > 1 || r.retries ? (
            <span className="cell-sub">
              {r.attempts != null && `${r.attempts} attempt${r.attempts === 1 ? "" : "s"}`}
              {r.retries ? ` · ${r.retries} retr${r.retries === 1 ? "y" : "ies"}` : ""}
            </span>
          ) : null}
        </>
      ),
    },
    { key: "rows", label: "Read → written", align: "right", render: (r) => <>{fmtInt(r.rows_read)} → {fmtInt(r.rows_written)}</> },
    { key: "rows_quarantined", label: "Quarantined", align: "right", render: (r) => (r.rows_quarantined ? <span className="s-warn">{fmtInt(r.rows_quarantined)}</span> : fmtInt(r.rows_quarantined)) },
    { key: "breaches", label: "Breaches", align: "right", render: (r) => (r.breaches ? <span className="s-warn">{r.breaches}</span> : fmtInt(r.breaches)) },
    {
      key: "config", label: "Config", nowrap: true, render: (r) => (
        <>
          <code title={r.config_hash}>{shortHash(r.config_hash)}</code>
          {r.config_changed && <span className="cell-sub"><Badge tone="warn" title="This run's config hash differs from the previous run of the pipeline">changed</Badge></span>}
        </>
      ),
    },
  );
  return cols;
}

export function RunsTable({ rows, server, empty, pipeline }: { rows: RunRow[]; server?: ServerPaging; empty?: string; pipeline?: boolean }) {
  const navigate = useNavigate();
  return (
    <DataTable
      rows={rows}
      columns={runColumns({ pipeline })}
      rowKey={(r) => r.run_id}
      onRowClick={(r) => navigate(`/runs/${r.run_id}`)}
      server={server}
      empty={empty ?? "No runs match."}
    />
  );
}

function useFilters(): [RunFilters, (name: keyof RunFilters | "page", value: string | null) => void, number, () => void] {
  const [params, setParams] = useSearchParams();
  const f: RunFilters = {
    pipeline_id: params.get("pipeline_id") || undefined,
    status: (params.get("status") as RunStatus) || undefined,
    mode: params.get("mode") || undefined,
    date_from: params.get("date_from") || undefined,
    date_to: params.get("date_to") || undefined,
    has_breach: params.get("has_breach") === "true" ? true : params.get("has_breach") === "false" ? false : undefined,
  };
  const page = Math.max(1, Number(params.get("page") || 1));
  const set = (name: keyof RunFilters | "page", value: string | null) => {
    const next = new URLSearchParams(params);
    if (value) next.set(name, value);
    else next.delete(name);
    if (name !== "page") next.delete("page");
    setParams(next);
  };
  return [f, set, page, () => setParams({})];
}

export default function Runs() {
  const [f, set, page, clear] = useFilters();
  const key = JSON.stringify(f);
  const pipelines = useLoad(() => api.pipelines(), []);
  const runs = useLoad(() => api.runs({ ...f, page, page_size: PAGE_SIZE }), [key, page]);
  const [csvError, setCsvError] = useState<Error | null>(null);
  const any = Object.values(f).some((v) => v !== undefined);
  return (
    <>
      <div className="page-head">
        <div>
          <h2>Runs</h2>
          <p className="lede">
            Every run in <code>ctl.run</code>, newest first. Rows read and written are as each run records them (P1 engine:
            rows landed in bronze; P2 loads: rows read from the source and merged into silver). Click a run for its report.
          </p>
        </div>
      </div>
      <div className="panel" role="search">
        <div className="filters">
          <select value={f.pipeline_id ?? ""} onChange={(e) => set("pipeline_id", e.target.value || null)} aria-label="Pipeline">
            <option value="">Any pipeline</option>
            {(pipelines.data?.items ?? []).map((p) => <option key={p.pipeline_id} value={p.pipeline_id}>{p.pipeline_id}</option>)}
          </select>
          <select value={f.status ?? ""} onChange={(e) => set("status", e.target.value || null)} aria-label="Status">
            <option value="">Any status</option>
            {STATUSES.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
          <select value={f.mode ?? ""} onChange={(e) => set("mode", e.target.value || null)} aria-label="Mode">
            <option value="">Any mode</option>
            {MODES.map((m) => <option key={m} value={m}>{m}</option>)}
          </select>
          <label>from <input type="date" value={f.date_from ?? ""} onChange={(e) => set("date_from", e.target.value || null)} /></label>
          <label>to <input type="date" value={f.date_to ?? ""} onChange={(e) => set("date_to", e.target.value || null)} /></label>
          <select value={f.has_breach === undefined ? "" : String(f.has_breach)} onChange={(e) => set("has_breach", e.target.value || null)} aria-label="Breaches">
            <option value="">Breaches: any</option>
            <option value="true">with a breach</option>
            <option value="false">without breaches</option>
          </select>
          {any && <button className="link" onClick={clear}>Clear filters</button>}
          <span style={{ marginLeft: "auto" }} />
          <button
            onClick={() => {
              setCsvError(null);
              downloadCsv("/runs.csv", { ...f }, "runs.csv").catch(setCsvError);
            }}
            title="GET /api/v1/inspect/runs.csv with these filters (no paging, at most 10,000 rows)"
          >
            Export CSV
          </button>
        </div>
        {csvError && <div style={{ marginTop: 8 }}><ErrorBox error={csvError} /></div>}
      </div>
      <div className="panel">
        <Load state={runs}>
          {(p) => (
            <RunsTable
              rows={p.items}
              server={{ total: p.total, page: p.page, pageSize: p.page_size, onPage: (n) => set("page", n > 1 ? String(n) : null) }}
              empty={any ? "No runs match these filters." : "No runs recorded yet."}
            />
          )}
        </Load>
      </div>
    </>
  );
}
