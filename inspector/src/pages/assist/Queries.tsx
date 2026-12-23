// Assist screen: Raw numbers - the named query catalog (docs/assist/SPEC.md section 4). Pick a query, fill its params
// (a form from params_schema) and run it: the rows exactly as the query returns them, no planner and no LLM, with the
// as-of stamps that say how fresh they are. The picked query lives in the URL (?q=).
// When the server has model-written SQL on (health sql.enabled, section 16) a "Write SQL" tab (?tab=sql) asks the SQL
// model for a query (Generate), lets you edit it and runs it through the same checks (Run).
import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, generatedSql, type QueryResult, type QuerySpec, type SqlGenerated, type SqlSchema } from "../../api/assist";
import { assistHealth, AssistError, AssistGate, HealthLine, localToIso, ParamsText, RunLinks, Sha, When } from "../../components/assist/common";
import { ParamsForm } from "../../components/assist/ParamsForm";
import { ResultChart, ResultTable } from "../../components/assist/results";
import { SqlBadge, SqlBlock, ValidationNote } from "../../components/assist/sql";
import { fmtInt } from "../../components/format";
import { Crumbs, ErrorBox, KV } from "../../components/ui";

function Result({ r }: { r: QueryResult }) {
  const sql = generatedSql(r);
  return (
    <div className="panel">
      <h3 className="panel-title">
        <code>{r.name}</code> {sql && <SqlBadge />} <span className="muted" style={{ fontWeight: 400, fontSize: 13 }}>· {fmtInt(r.row_count)} rows{r.truncated ? ", truncated at the limit" : ""}</span>
      </h3>
      <div className="note" style={{ marginBottom: 4 }}>params as run <ParamsText params={r.params} skip={sql ? ["sql", "tables", "masked", "limit"] : []} /></div>
      {sql && (
        <>
          <ValidationNote params={r.params} />
          <SqlBlock sql={sql} title="SQL that ran" />
        </>
      )}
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

// ---------------------------------------------------------------- Write SQL (model-written SQL)
function SchemaView() {
  const [open, setOpen] = useState(false);
  const [schema, setSchema] = useState<SqlSchema | null>(null);
  const [error, setError] = useState<Error | null>(null);
  useEffect(() => {
    if (open && !schema && !error) assist.sqlSchema().then(setSchema, (e: Error) => setError(e));
  }, [open, schema, error]);
  return (
    <details className="sql-block" onToggle={(e) => setOpen((e.target as HTMLDetailsElement).open)}>
      <summary>What it may read <span className="muted">· the schema context the SQL model sees{schema ? `: ${schema.tables.length} tables` : ""}</span></summary>
      {error && <ErrorBox error={error} />}
      {schema ? <pre className="sql-code">{schema.text}</pre> : !error && <p className="muted">Loading…</p>}
    </details>
  );
}

function WriteSql() {
  const [params, setParams] = useSearchParams();
  const [question, setQuestion] = useState(params.get("sq") ?? "");
  const [asOf, setAsOf] = useState("");
  const [sql, setSql] = useState("");
  const [generated, setGenerated] = useState<SqlGenerated | null>(null);
  const [result, setResult] = useState<QueryResult | null>(null);
  const [busy, setBusy] = useState<"generate" | "run" | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const iso = asOf ? localToIso(asOf) : undefined;

  const generate = () => {
    const q = question.trim();
    if (!q) return;
    setBusy("generate");
    setError(null);
    setResult(null);
    const next = new URLSearchParams(params);
    next.set("sq", q);
    setParams(next, { replace: true });
    assist
      .sqlGenerate({ question: q, as_of: iso })
      .then((g) => {
        setGenerated(g);
        setSql(g.sql);
      }, (e: Error) => setError(e))
      .finally(() => setBusy(null));
  };
  const run = () => {
    if (!sql.trim()) return;
    setBusy("run");
    setError(null);
    assist
      .sqlRun({ sql, question: question.trim() || undefined, as_of: iso })
      .then(setResult, (e: Error) => setError(e))
      .finally(() => setBusy(null));
  };
  const edited = generated != null && sql !== generated.sql;
  return (
    <>
      <div className="panel">
        <p style={{ margin: "0 0 8px", fontSize: 13.5 }}>
          Ask the SQL model for one read-only query, check it, edit it if you like, and run it. What runs is checked first: a single{" "}
          <code>SELECT</code> over schema-qualified tables of the allow-list, no writes, no denied functions, no system catalogs; then it
          runs in a read-only transaction with the statement timeout, PII masked. A model wrote it, so its rows are less certain than a
          named query's.
        </p>
        <SchemaView />
        <label htmlFor="sql-q" className="muted" style={{ fontSize: 12.5 }}>Question</label>
        <div className="askbox" style={{ position: "static" }}>
          <textarea id="sql-q" value={question} maxLength={2000} placeholder="e.g. How many entities does each pipeline load, by load type?"
            onChange={(e) => setQuestion(e.target.value)}
            onKeyDown={(e) => { if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); generate(); } }} />
        </div>
        <div className="filters" style={{ marginTop: 6 }}>
          <label title="Write the query for this past time (Dubai time): the model filters by it">
            as of
            <input type="datetime-local" value={asOf} onChange={(e) => setAsOf(e.target.value)} />
            {asOf ? <button type="button" className="link" onClick={() => setAsOf("")}>now</button> : <span className="muted">now</span>}
          </label>
          <span style={{ marginLeft: "auto" }} />
          <button className="primary" onClick={generate} disabled={busy != null || !question.trim()}>{busy === "generate" ? "Writing…" : "Generate"}</button>
        </div>
      </div>
      {(generated || sql) && (
        <div className="panel">
          <h3 className="panel-title">SQL <SqlBadge /></h3>
          {generated && (
            <div className="note" style={{ marginBottom: 6 }}>
              {generated.explanation && <div>{generated.explanation}</div>}
              <div>
                {generated.valid ? <span className="s-ok">passes the checks</span> : <span className="s-warn">rejected</span>}
                {generated.tables.length > 0 && <> · reads {generated.tables.map((t) => <code key={t} style={{ marginRight: 4 }}>{t}</code>)}</>}
                {" "}· {generated.attempts.length} attempt{generated.attempts.length === 1 ? "" : "s"} · {generated.model ?? "model"} · {generated.prompt_version}
                {edited && <> · <span className="s-warn">edited</span> (checked again when it runs)</>}
              </div>
              {generated.problems.map((p, i) => <div key={i} className="s-warn">! {p}</div>)}
            </div>
          )}
          <textarea className="sql-edit" value={sql} onChange={(e) => setSql(e.target.value)} spellCheck={false} aria-label="SQL to run" />
          <div className="filters" style={{ marginTop: 6 }}>
            <span className="muted" style={{ fontSize: 12 }}>Runs read-only through the Inspector's read connection.</span>
            <span style={{ marginLeft: "auto" }} />
            <button className="primary" onClick={run} disabled={busy != null || !sql.trim()}>{busy === "run" ? "Running…" : "Run"}</button>
          </div>
        </div>
      )}
      {error && <div className="panel"><ErrorBox error={error} /></div>}
      {result && <Result r={result} />}
    </>
  );
}

function Tabs() {
  const [params, setParams] = useSearchParams();
  const [sqlOn, setSqlOn] = useState(false);
  useEffect(() => {
    let live = true;
    assistHealth().then((h) => live && setSqlOn(!!h.sql?.enabled), () => undefined);
    return () => {
      live = false;
    };
  }, []);
  const tab = sqlOn && params.get("tab") === "sql" ? "sql" : "named";
  const pick = (t: string) => {
    const next = new URLSearchParams(params);
    if (t === "sql") next.set("tab", "sql");
    else next.delete("tab");
    setParams(next, { replace: true });
  };
  return (
    <>
      {sqlOn && (
        <div className="tabs" role="tablist" aria-label="Raw numbers">
          <button role="tab" aria-selected={tab === "named"} className={tab === "named" ? "on" : undefined} onClick={() => pick("named")}>Named queries</button>
          <button role="tab" aria-selected={tab === "sql"} className={tab === "sql" ? "on" : undefined} onClick={() => pick("sql")}>Write SQL</button>
        </div>
      )}
      {tab === "sql" ? <WriteSql /> : <Catalog />}
    </>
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
        <Tabs />
      </AssistGate>
    </>
  );
}
