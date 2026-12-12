// Screen 7: Quarantine - the summary by rule, then the quarantined rows themselves, filtered (pipeline, entity, rule,
// status) and paged. Filters and page live in the URL; a summary row filters the list to that rule.
import { Link, useSearchParams } from "react-router-dom";

import { api, useLoad, type QuarantineFilters } from "../api";
import { ProgressBar, statusLegend } from "../components/charts";
import { DataTable } from "../components/DataTable";
import { fmtAge, fmtInt, fmtTime, shortRule } from "../components/format";
import { Legend, Load, StatusChip, Tile } from "../components/ui";
import type { QuarantineRow, QuarantineStatus, QuarantineSummaryRow } from "../types";

const STATUSES: (QuarantineStatus | "all")[] = ["open", "resolved", "discarded", "all"];
const PAGE_SIZE = 50;

function ageSince(iso: string | null, now: string | undefined): string {
  if (!iso || !now) return "–";
  return fmtAge(Math.max(0, Math.round((Date.parse(now) - Date.parse(iso)) / 60000)));
}

function keyText(key: Record<string, unknown>): string {
  return Object.entries(key).map(([k, v]) => `${k} ${v}`).join(", ");
}

export default function Quarantine() {
  const [params, setParams] = useSearchParams();
  const f: QuarantineFilters = {
    pipeline_id: params.get("pipeline_id") || undefined,
    entity: params.get("entity") || undefined,
    rule_id: params.get("rule_id") || undefined,
    status: (params.get("status") as QuarantineStatus | "all") || "open",
  };
  const page = Math.max(1, Number(params.get("page") || 1));
  const summary = useLoad(() => api.quarantineSummary(), []);
  const overview = useLoad(() => api.overview(1), []);
  const rows = useLoad(() => api.quarantine({ ...f, page, page_size: PAGE_SIZE }), [JSON.stringify(f), page]);
  const set = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    if (!("page" in patch)) next.delete("page");
    setParams(next);
  };
  const now = overview.data?.generated_at;
  const by = summary.data?.by_rule ?? [];
  const pipelines = Array.from(new Set(by.map((r) => r.pipeline_id)));
  const entities = Array.from(new Set(by.filter((r) => !f.pipeline_id || r.pipeline_id === f.pipeline_id).map((r) => r.entity)));
  const rules = by.filter((r) => (!f.pipeline_id || r.pipeline_id === f.pipeline_id) && (!f.entity || r.entity === f.entity)).map((r) => r.rule_id ?? "");
  const totals = by.reduce((t, r) => ({ open: t.open + r.open, resolved: t.resolved + r.resolved, discarded: t.discarded + r.discarded }), { open: 0, resolved: 0, discarded: 0 });
  const oldest = by.map((r) => r.oldest_open_at).filter((x): x is string => !!x).sort()[0] ?? null;
  return (
    <>
      <h2>Quarantine</h2>
      <p className="lede">
        Rows a quality rule kept out of silver, from every quarantine table. <em>Open</em> rows wait for a fix or a decision;{" "}
        <em>resolved</em> rows passed on a later run; <em>discarded</em> rows were dropped on purpose.
      </p>
      <Load state={summary}>
        {() => (
          <>
            <div className="tiles">
              <Tile label="Open" value={fmtInt(totals.open)} tone={totals.open ? "warn" : undefined} sub={`oldest ${ageSince(oldest, now)} ago`} />
              <Tile label="Resolved" value={fmtInt(totals.resolved)} tone="ok" sub="passed on a later run" />
              <Tile label="Discarded" value={fmtInt(totals.discarded)} sub="dropped on purpose" />
              <Tile label="Rules with rows" value={fmtInt(by.length)} sub={`${pipelines.length} pipelines`} />
            </div>
            <div className="panel">
              <div className="panel-title">By rule <span className="muted" style={{ fontWeight: 400 }}>· click a rule to list its rows</span></div>
              <DataTable<QuarantineSummaryRow>
                rows={by}
                rowKey={(r) => `${r.pipeline_id}-${r.entity}-${r.rule_id}`}
                urlKey="sum"
                defaultSort={{ key: "open", desc: true }}
                rowClass={(r) => (r.rule_id === f.rule_id ? "sel" : undefined)}
                onRowClick={(r) => set({ pipeline_id: r.pipeline_id, entity: r.entity, rule_id: r.rule_id, status: r.open ? null : "all" })}
                columns={[
                  { key: "rule", label: "Rule", sort: (r) => r.rule_id, render: (r) => <><code>{shortRule(r.rule_id)}</code><span className="cell-sub">{r.pipeline_id}</span></> },
                  { key: "entity", label: "Entity", sort: (r) => r.entity, render: (r) => <Link to={`/pipelines/${r.pipeline_id}/entities/${r.entity}`} onClick={(e) => e.stopPropagation()}>{r.entity}</Link> },
                  { key: "open", label: "Open", align: "right", sort: (r) => r.open, render: (r) => (r.open ? <span className="s-warn">{fmtInt(r.open)}</span> : "0") },
                  { key: "resolved", label: "Resolved", align: "right", sort: (r) => r.resolved, render: (r) => fmtInt(r.resolved) },
                  { key: "discarded", label: "Discarded", align: "right", sort: (r) => r.discarded, render: (r) => fmtInt(r.discarded) },
                  { key: "bar", label: "Share", render: (r) => <ProgressBar counts={{ open: r.open, resolved: r.resolved, discarded: r.discarded }} order={["resolved", "discarded", "open"]} /> },
                  { key: "oldest", label: "Oldest open", sort: (r) => r.oldest_open_at ?? "", render: (r) => (r.oldest_open_at ? <>{ageSince(r.oldest_open_at, now)}<span className="cell-sub">{fmtTime(r.oldest_open_at, { seconds: false })}</span></> : <span className="muted">none open</span>) },
                ]}
              />
              <Legend items={statusLegend(["resolved", "discarded", "open"])} />
            </div>
          </>
        )}
      </Load>

      <div className="panel" role="search">
        <div className="filters">
          <select value={f.pipeline_id ?? ""} onChange={(e) => set({ pipeline_id: e.target.value || null, entity: null, rule_id: null })} aria-label="Pipeline">
            <option value="">Any pipeline</option>
            {pipelines.map((p) => <option key={p} value={p}>{p}</option>)}
          </select>
          <select value={f.entity ?? ""} onChange={(e) => set({ entity: e.target.value || null, rule_id: null })} aria-label="Entity">
            <option value="">Any entity</option>
            {entities.map((x) => <option key={x} value={x}>{x}</option>)}
          </select>
          <select value={f.rule_id ?? ""} onChange={(e) => set({ rule_id: e.target.value || null })} aria-label="Rule">
            <option value="">Any rule</option>
            {Array.from(new Set(rules)).map((r) => <option key={r} value={r}>{shortRule(r)}</option>)}
          </select>
          <div className="tabs" style={{ border: 0, marginBottom: 0 }} role="tablist" aria-label="Status">
            {STATUSES.map((s) => (
              <button key={s} className={f.status === s ? "on" : ""} onClick={() => set({ status: s === "open" ? null : s })}>{s}</button>
            ))}
          </div>
          {(f.pipeline_id || f.entity || f.rule_id) && <button className="link" onClick={() => setParams(f.status === "open" ? {} : { status: f.status ?? "open" })}>Clear filters</button>}
        </div>
      </div>
      <div className="panel">
        <Load state={rows}>
          {(p) => (
            <DataTable<QuarantineRow>
              rows={p.items}
              rowKey={(q) => `${q.table}-${q.quarantine_id ?? JSON.stringify(q.key)}-${q.run_id}-${q.quarantined_at}`}
              server={{ total: p.total, page: p.page, pageSize: p.page_size, onPage: (n) => set({ page: n > 1 ? String(n) : null }) }}
              empty="No quarantined rows match."
              footNote={f.status === "all" ? "every status" : `status ${f.status}`}
              columns={[
                { key: "id", label: "Row", nowrap: true, render: (q) => <>{q.quarantine_id == null ? <span className="muted" title="P2 quarantine tables have no id column">–</span> : `#${q.quarantine_id}`}<span className="cell-sub">{fmtTime(q.quarantined_at, { seconds: false })}</span></> },
                { key: "where", label: "Entity · table", render: (q) => <><Link to={`/pipelines/${q.pipeline_id}/entities/${q.entity}`}>{q.entity}</Link><span className="cell-sub"><code>{q.table}</code></span></> },
                { key: "rule", label: "Rule · reason", render: (q) => (
                  <>
                    <code>{shortRule(q.rule_id)}</code>
                    {q.failed_rules.length > 1 && <span className="muted"> +{q.failed_rules.length - 1} more</span>}
                    <span className="cell-sub">{q.reason ?? "–"}</span>
                  </>
                ) },
                { key: "key", label: "Key", render: (q) => <code className="wrap-any">{keyText(q.key)}</code> },
                { key: "status", label: "Status", nowrap: true, render: (q) => <StatusChip status={q.status} /> },
                { key: "runs", label: "Run · resolved by", nowrap: true, render: (q) => (
                  <>
                    {q.run_id ? <Link to={`/runs/${q.run_id}#data`}>#{q.run_id}</Link> : "–"}
                    <span className="cell-sub">{q.resolved_run_id ? <>→ <Link to={`/runs/${q.resolved_run_id}`}>#{q.resolved_run_id}</Link></> : "–"}</span>
                  </>
                ) },
              ]}
            />
          )}
        </Load>
      </div>
    </>
  );
}
