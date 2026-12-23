// Assist screen: Analyses - every stored analysis, newest first, with filters (text, status, pipeline, run, dates) and
// paging in the URL. A row opens its report.
import { useEffect, useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";

import { api, useLoad } from "../../api";
import { ANALYSIS_STATUSES, assist, type AnalysisFilters } from "../../api/assist";
import { AssistError, AssistGate, HealthLine } from "../../components/assist/common";
import { analysisColumns } from "../../components/assist/listColumns";
import { DataTable } from "../../components/DataTable";

const PAGE_SIZE = 50;
const KEYS = ["q", "status", "pipeline_id", "run_id", "from", "to"] as const;

function useFilters(): [AnalysisFilters, (k: (typeof KEYS)[number] | "page", v: string | null) => void, number, () => void] {
  const [params, setParams] = useSearchParams();
  const f: AnalysisFilters = Object.fromEntries(KEYS.map((k) => [k, params.get(k) || undefined]).filter(([, v]) => v)) as AnalysisFilters;
  const page = Math.max(1, Number(params.get("page") || 1));
  const set = (k: string, v: string | null) => {
    const next = new URLSearchParams(params);
    if (v) next.set(k, v);
    else next.delete(k);
    if (k !== "page") next.delete("page");
    setParams(next);
  };
  return [f, set, page, () => setParams({})];
}

/** A text filter that applies on Enter or when the field is left (not one request per key). */
function TextFilter({ value, onCommit, placeholder, label, width = 220, type = "search" }: {
  value: string | undefined; onCommit: (v: string | null) => void; placeholder: string; label: string; width?: number; type?: string;
}) {
  const [v, setV] = useState(value ?? "");
  useEffect(() => setV(value ?? ""), [value]);
  const commit = () => (v.trim() !== (value ?? "") ? onCommit(v.trim() || null) : undefined);
  return (
    <input type={type} aria-label={label} placeholder={placeholder} value={v} style={{ width }}
      onChange={(e) => setV(e.target.value)} onBlur={commit} onKeyDown={(e) => e.key === "Enter" && commit()} />
  );
}

function List() {
  const [f, set, page, clear] = useFilters();
  const navigate = useNavigate();
  const pipelines = useLoad(() => api.pipelines(), []);
  const list = useLoad(() => assist.analyses({ ...f, page, page_size: PAGE_SIZE }), [JSON.stringify(f), page]);
  const any = Object.values(f).some(Boolean);
  return (
    <>
      <div className="panel" role="search">
        <div className="filters">
          <TextFilter value={f.q} onCommit={(v) => set("q", v)} placeholder="Search the questions" label="Search" width={260} />
          <select value={f.status ?? ""} onChange={(e) => set("status", e.target.value || null)} aria-label="Status">
            <option value="">Any status</option>
            {ANALYSIS_STATUSES.map((s) => <option key={s} value={s}>{s.replace(/_/g, " ")}</option>)}
          </select>
          <select value={f.pipeline_id ?? ""} onChange={(e) => set("pipeline_id", e.target.value || null)} aria-label="Pipeline">
            <option value="">Any pipeline</option>
            {(pipelines.data?.items ?? []).map((p) => <option key={p.pipeline_id} value={p.pipeline_id}>{p.pipeline_id}</option>)}
          </select>
          <TextFilter value={f.run_id == null ? undefined : String(f.run_id)} onCommit={(v) => set("run_id", v)} placeholder="run #" label="Cites run" width={90} type="number" />
          <label>from <input type="date" value={f.from ?? ""} onChange={(e) => set("from", e.target.value || null)} /></label>
          <label>to <input type="date" value={f.to ?? ""} onChange={(e) => set("to", e.target.value || null)} /></label>
          {any && <button className="link" onClick={clear}>Clear filters</button>}
          <span style={{ marginLeft: "auto" }} />
          <Link to="/ask">Ask a question →</Link>
        </div>
        <p className="note">Dates are whole UTC days. "Cites run" lists the analyses whose evidence read that <code>ctl.run</code>.</p>
      </div>
      <div className="panel">
        {list.error ? <AssistError error={list.error} /> : list.loading || !list.data ? <p className="muted">Loading…</p> : (
          <DataTable
            rows={list.data.items}
            columns={analysisColumns}
            rowKey={(r) => r.analysis_id}
            onRowClick={(r) => navigate(`/analyses/${r.analysis_id}`)}
            server={{ total: list.data.total, page: list.data.page, pageSize: list.data.page_size, onPage: (n) => set("page", n > 1 ? String(n) : null) }}
            empty={any ? "No analysis matches these filters." : "No analyses yet: ask a question."}
          />
        )}
      </div>
    </>
  );
}

export default function Analyses() {
  return (
    <>
      <div className="page-head">
        <div>
          <h2>Analyses</h2>
          <p className="lede">
            Every question asked, as stored in <code>assist.analysis</code>: when it was asked, how fresh its evidence was, how many sources it
            used, what it took and cost. Click one for its report.
          </p>
        </div>
        <div className="right"><HealthLine /></div>
      </div>
      <AssistGate>
        <List />
      </AssistGate>
    </>
  );
}
