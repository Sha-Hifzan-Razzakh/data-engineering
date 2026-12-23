// Assist screen: Raw numbers - the named query catalog (docs/assist/SPEC.md section 4). Pick a query, fill its params
// (a form from params_schema) and run it: the rows exactly as the query returns them, no planner and no LLM, with the
// as-of stamps that say how fresh they are. The picked query lives in the URL (?q=).
import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, type QueryResult, type QuerySpec } from "../../api/assist";
import { AssistError, AssistGate, HealthLine, ParamsText, RunLinks, Sha, When } from "../../components/assist/common";
import { ParamsForm } from "../../components/assist/ParamsForm";
import { ResultChart, ResultTable } from "../../components/assist/results";
import { fmtInt } from "../../components/format";
import { Crumbs, ErrorBox, KV } from "../../components/ui";

function Result({ r }: { r: QueryResult }) {
  return (
    <div className="panel">
      <h3 className="panel-title">
        <code>{r.name}</code> <span className="muted" style={{ fontWeight: 400, fontSize: 13 }}>· {fmtInt(r.row_count)} rows{r.truncated ? ", truncated at the limit" : ""}</span>
      </h3>
      <div className="note" style={{ marginBottom: 4 }}>params as run <ParamsText params={r.params} /></div>
      <div className="timestrip">
        <span><span className="k">analysed</span> <When iso={r.as_of.analysed_at} /></span>
        <span title="the newest change the source tables had seen"><span className="k">data as of</span> <When iso={r.as_of.data_as_of} /></span>
        <span><span className="k">business as of</span> <When iso={r.as_of.business_as_of} /></span>
        <span><span className="k">runs</span> <RunLinks ids={r.as_of.run_ids} max={10} /></span>
        <span><span className="k">sql</span> <Sha value={r.sql_sha256} /></span>
      </div>
      {r.missing_sources?.length > 0 && (
        <div className="callout">Missing sources: {r.missing_sources.map((s) => <code key={s} style={{ marginRight: 6 }}>{s}</code>)} (not built yet in this database: those parts read as empty)</div>
      )}
      <ResultChart columns={r.columns} rows={r.rows} height={180} />
      <ResultTable columns={r.columns} rows={r.rows} total={r.row_count} truncated={r.truncated} preview={50} />
    </div>
  );
}

function Detail({ q }: { q: QuerySpec }) {
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<QueryResult | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const run = (p: Record<string, unknown>) => {
    setBusy(true);
    setError(null);
    assist.runQuery(q.name, p).then(setResult, (e: Error) => setError(e)).finally(() => setBusy(false));
  };
  return (
    <>
      <div className="panel">
        <h3 className="panel-title"><code>{q.name}</code></h3>
        <p style={{ margin: "0 0 8px", fontSize: 13.5 }}>{q.description}</p>
        <KV items={[
          ["Grain", q.grain],
          ["Reads", <span className="row" style={{ gap: "2px 8px" }}>{q.sources.map((s) => <code key={s}>{s}</code>)}</span>],
          ["Columns", <span className="row" style={{ gap: "2px 8px" }}>{q.columns.map((c) => <code key={c}>{c}</code>)}</span>],
        ]} />
        <div style={{ marginTop: 12 }}>
          <ParamsForm
            key={q.name}
            schema={q.params_schema}
            onSubmit={run}
            actions={(p) => <button type="submit" className="primary" disabled={!p || busy}>{busy ? "Running…" : "Run query"}</button>}
            note={<span className="muted" style={{ fontSize: 12 }}>Read only, through the Inspector's read-only connection. PII as the API returns it.</span>}
          />
        </div>
        {error && <div style={{ marginTop: 8 }}><ErrorBox error={error} /></div>}
      </div>
      {result && result.name === q.name && <Result r={result} />}
    </>
  );
}

function Catalog() {
  const [params, setParams] = useSearchParams();
  const st = useLoad(() => assist.queries(), []);
  if (st.error) return <AssistError error={st.error} />;
  if (st.loading || !st.data) return <p className="muted">Loading…</p>;
  const items = st.data.items;
  const picked = items.find((q) => q.name === params.get("q")) ?? null;
  return (
    <div className="report" style={{ gridTemplateColumns: "240px minmax(0, 1fr)" }}>
      <nav className="toc panel" aria-label="Queries">
        {items.map((q) => (
          <Link key={q.name} to={`/analytics/queries?q=${q.name}`} replace className={picked?.name === q.name ? "on" : undefined} title={q.grain}>
            <code>{q.name}</code>
          </Link>
        ))}
      </nav>
      <div>
        {picked ? <Detail q={picked} /> : (
          <div className="panel">
            <p style={{ marginTop: 0 }}>Pick a query on the left. {items.length} named queries read <code>ctl.*</code>, silver and gold:</p>
            <ul style={{ margin: 0, paddingLeft: 18, fontSize: 13.5 }}>
              {items.map((q) => <li key={q.name}><button className="link" onClick={() => setParams({ q: q.name }, { replace: true })}>{q.name}</button> <span className="muted">· {q.grain}</span></li>)}
            </ul>
          </div>
        )}
      </div>
    </div>
  );
}

export default function Queries() {
  return (
    <>
      <Crumbs trail={[{ label: "Analytics", to: "/analytics" }, { label: "Raw numbers" }]} />
      <div className="page-head">
        <div>
          <h2>Raw numbers</h2>
          <p className="lede">
            The named queries the assistant reads (its <strong>D</strong> evidence) and the <Link to="/analytics">recipes</Link> build on: run
            one to see the unprocessed rows, stamped with when they were read and how fresh the data was.
          </p>
        </div>
        <div className="right"><HealthLine /></div>
      </div>
      <AssistGate>
        <Catalog />
      </AssistGate>
    </>
  );
}
