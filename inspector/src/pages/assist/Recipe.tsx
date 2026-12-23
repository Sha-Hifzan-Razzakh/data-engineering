// Assist screen: one recipe. Its definition, a params form generated from params_schema, Run (reuse a run with the
// same fingerprint) and Force recompute, the run history (paged, newest first) and the mart rows of the picked run with
// a chart and its time stamps. The picked run and the history page live in the URL (?run=, ?hpage=).
import { useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, type MartPage, type MartResult, type Recipe as R, type RecipeRun } from "../../api/assist";
import { AssistError, AssistGate, FreshChip, ParamsText, RunLinks, Sha, When } from "../../components/assist/common";
import { ParamsForm } from "../../components/assist/ParamsForm";
import { ResultChart, ResultTable } from "../../components/assist/results";
import { DataTable } from "../../components/DataTable";
import { DASH, fmtDuration, fmtInt } from "../../components/format";
import { Badge, Crumbs, ErrorBox, KV, StatusChip } from "../../components/ui";

const HISTORY_SIZE = 20;
const MART_SIZE = 200;

function took(r: RecipeRun): number | null {
  return r.ended_at ? Date.parse(r.ended_at) - Date.parse(r.started_at) : null;
}

function RunStamps({ r }: { r: { analysed_at: string | null; data_as_of: string | null; business_as_of: string | null; run_ids: number[] } }) {
  return (
    <div className="timestrip">
      <span><span className="k">analysed</span> <When iso={r.analysed_at} /></span>
      <span title="the oldest data_as_of of the inputs: the result is only as fresh as its stalest input"><span className="k">data as of</span> <When iso={r.data_as_of} /></span>
      <span><span className="k">business as of</span> <When iso={r.business_as_of} /></span>
      <span><span className="k">runs</span> <RunLinks ids={r.run_ids} max={10} /></span>
    </div>
  );
}

/** The inputs a run read: which query, its params, rows and stamps, and the hashes that make the fingerprint. */
function Inputs({ run }: { run: RecipeRun }) {
  const rows = Object.entries(run.inputs ?? {}).map(([input, x]) => ({ input, ...x }));
  return (
    <DataTable
      className="compact"
      rows={rows}
      rowKey={(r) => r.input}
      empty="No inputs recorded."
      columns={[
        { key: "input", label: "Input", render: (r) => <><code>{r.input}</code><span className="cell-sub"><Link to={`/analytics/queries?q=${r.name}`}>{r.name}</Link></span></> },
        { key: "params", label: "Params", render: (r) => <ParamsText params={r.params} /> },
        { key: "row_count", label: "Rows", align: "right", render: (r) => <>{fmtInt(r.row_count)}{r.truncated && <span className="cell-sub s-warn">truncated</span>}</> },
        { key: "data_as_of", label: "Data as of", render: (r) => <><When iso={r.data_as_of} /><span className="cell-sub">business <When iso={r.business_as_of} /></span></> },
        { key: "sha", label: "SQL · rows sha256", render: (r) => <><Sha value={r.sql_sha256} /> · <Sha value={r.rows_sha256} /></> },
        { key: "missing", label: "Missing sources", render: (r) => (r.missing_sources?.length ? <span className="s-warn">{r.missing_sources.join(", ")}</span> : <span className="muted">none</span>) },
      ]}
    />
  );
}

function MartView({ m, onPage }: { m: MartPage; onPage: (p: number) => void }) {
  const run = m.run;
  return (
    <>
      {run ? (
        <>
          <div className="row" style={{ marginBottom: 4 }}>
            <strong>Run #{run.recipe_run_id}</strong>
            <StatusChip status={run.status} />
            <span className="muted" style={{ fontSize: 13 }}>
              by {run.triggered_by} · v{run.version} · {fmtInt(run.rows_written)} rows · took {fmtDuration(took(run))}
              {run.reuse_count > 0 && <> · reused {fmtInt(run.reuse_count)}×, inputs last checked <When iso={run.last_checked_at} /></>}
              {run.analysis_id && <> · for analysis <Link to={`/analyses/${run.analysis_id}`}>{run.analysis_id.slice(0, 8)}</Link></>}
            </span>
          </div>
          {run.error && <div className="callout fail" role="alert"><strong>The run failed:</strong> <span style={{ whiteSpace: "pre-wrap" }}>{run.error}</span></div>}
          <RunStamps r={run} />
          <div className="note" style={{ marginBottom: 6 }}>params <ParamsText params={run.params} nulls /> · params hash <Sha value={run.params_hash} /> · fingerprint <Sha value={run.fingerprint} /></div>
        </>
      ) : (
        <p className="muted">No succeeded run yet: run the recipe above.</p>
      )}
      {m.rows.length > 0 && <ResultChart columns={m.columns} rows={m.rows} height={180} />}
      {run && run.status !== "failed" && <ResultTable columns={m.columns} rows={m.rows} preview={50} />}
      {m.total > m.page_size && (
        <div className="table-foot">
          <span>rows {((m.page - 1) * m.page_size + 1).toLocaleString()}–{Math.min(m.page * m.page_size, m.total).toLocaleString()} of {m.total.toLocaleString()} (chart and table show this page)</span>
          <span className="row">
            <button disabled={m.page <= 1} onClick={() => onPage(m.page - 1)}>Previous</button>
            <button disabled={m.page * m.page_size >= m.total} onClick={() => onPage(m.page + 1)}>Next</button>
          </span>
        </div>
      )}
      {run && (
        <details className="trace" style={{ marginTop: 10 }}>
          <summary>Inputs of this run <span className="muted">{Object.keys(run.inputs ?? {}).length} queries</span></summary>
          <Inputs run={run} />
        </details>
      )}
    </>
  );
}

function RunResult({ r, onPick }: { r: MartResult; onPick: (id: number) => void }) {
  return (
    <div className="panel" style={{ borderLeft: "3px solid var(--accent)" }}>
      <div className="row" style={{ marginBottom: 4 }}>
        <strong>Your run</strong>
        <Badge tone={r.reused ? undefined : "accent"} title={r.reused ? "A succeeded run with the same fingerprint existed: its rows were read back, nothing was written" : "Computed now and written to the mart"}>
          {r.reused ? "reused" : "computed"}
        </Badge>
        <button className="link" onClick={() => onPick(r.recipe_run_id)}>recipe run #{r.recipe_run_id}</button>
        <span className="muted" style={{ fontSize: 13 }}>{fmtInt(r.row_count)} rows{r.truncated ? " (first ones shown)" : ""}</span>
      </div>
      <RunStamps r={r.as_of} />
      <p className="note" style={{ margin: 0 }}>Its rows are under Mart rows below{r.reused ? " (the run that was reused)" : ""}.</p>
    </div>
  );
}

function RecipeBody({ recipe, onRan }: { recipe: R; onRan: () => void }) {
  const [params, setParams] = useSearchParams();
  const runId = params.get("run");
  const hpage = Math.max(1, Number(params.get("hpage") || 1));
  const mpage = Math.max(1, Number(params.get("mpage") || 1));
  const [tick, setTick] = useState(0);
  const [busy, setBusy] = useState<"run" | "force" | null>(null);
  const [result, setResult] = useState<MartResult | null>(null);
  const [runError, setRunError] = useState<Error | null>(null);
  const history = useLoad(() => assist.recipeRuns(recipe.name, { page: hpage, page_size: HISTORY_SIZE }), [recipe.name, hpage, tick]);
  const mart = useLoad(() => assist.mart(recipe.name, { recipe_run_id: runId ?? undefined, page: mpage, page_size: MART_SIZE }), [recipe.name, runId, mpage, tick]);
  const set = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    setParams(next, { replace: true });
  };
  const run = (p: Record<string, unknown>, reuse: boolean) => {
    setBusy(reuse ? "run" : "force");
    setRunError(null);
    assist
      .runRecipe(recipe.name, p, reuse)
      .then(
        (r) => {
          setResult(r);
          setTick((t) => t + 1);
          onRan(); // the catalog's latest run and freshness
          set({ run: String(r.recipe_run_id), mpage: null, hpage: null });
        },
        (e: Error) => {
          setRunError(e);
          setTick((t) => t + 1); // a failed run is recorded: show it in the history
        },
      )
      .finally(() => setBusy(null));
  };
  const shownRun = mart.data?.recipe_run_id ?? null;
  return (
    <>
      <div className="grid2" style={{ marginBottom: 14 }}>
        <div className="panel" style={{ marginBottom: 0 }}>
          <h3 className="panel-title">Definition</h3>
          <KV items={[
            ["Description", recipe.description],
            ["Mart", <code>{recipe.mart}</code>],
            ["Key", <code>{recipe.key.join(", ")}</code>],
            ["Columns", <span className="row" style={{ gap: "2px 8px" }}>{recipe.columns.map((c) => <code key={c}>{c}</code>)}</span>],
            ["Inputs", <span className="row" style={{ gap: 6 }}>{recipe.inputs.map((q) => <Link key={q} to={`/analytics/queries?q=${q}`}><code>{q}</code></Link>)}</span>],
            ["Schedule", <>{recipe.schedule ?? <span className="muted">on demand</span>} <FreshChip schedule={recipe.schedule} analysedAt={recipe.latest_run?.analysed_at} status={recipe.latest_run?.status} checkedAt={recipe.latest_run?.last_checked_at} /></>],
            ["Version", recipe.version],
          ]} />
        </div>
        <div className="panel" style={{ marginBottom: 0 }}>
          <h3 className="panel-title">Run it</h3>
          <ParamsForm
            schema={recipe.params_schema}
            onSubmit={(p) => run(p, true)}
            actions={(p) => (
              <>
                <button type="submit" className="primary" disabled={!p || busy !== null}>{busy === "run" ? "Running…" : "Run"}</button>
                <button type="button" disabled={!p || busy !== null} onClick={() => p && run(p, false)}
                  title="Compute again even when a run with the same fingerprint exists (reuse=false)">
                  {busy === "force" ? "Recomputing…" : "Force recompute"}
                </button>
              </>
            )}
            note={<span className="muted" style={{ fontSize: 12 }}>Recorded as triggered by <code>ui</code>. Empty fields use the recipe's defaults.</span>}
          />
          {runError && <div style={{ marginTop: 8 }}><ErrorBox error={runError} /></div>}
        </div>
      </div>
      {result && <RunResult r={result} onPick={(id) => set({ run: String(id), mpage: null })} />}
      <div className="panel">
        <h3 className="panel-title">Run history <span className="muted" style={{ fontWeight: 400, fontSize: 13 }}>· newest first; pick a run for its rows</span></h3>
        {history.error ? <AssistError error={history.error} /> : history.loading && !history.data ? <p className="muted">Loading…</p> : history.data && (
          <DataTable<RecipeRun>
            rows={history.data.items}
            rowKey={(r) => r.recipe_run_id}
            onRowClick={(r) => set({ run: String(r.recipe_run_id), mpage: null })}
            rowClass={(r) => (r.recipe_run_id === shownRun ? "sel" : undefined)}
            server={{ total: history.data.total, page: history.data.page, pageSize: history.data.page_size, onPage: (n) => set({ hpage: n > 1 ? String(n) : null }) }}
            empty="Never run."
            columns={[
              { key: "id", label: "Run", render: (r) => <span className="nowrap">#{r.recipe_run_id}</span> },
              { key: "status", label: "Status", render: (r) => <><StatusChip status={r.status} />{r.error && <span className="cell-sub s-fail clamp3" title={r.error}>{r.error}</span>}</> },
              { key: "triggered_by", label: "By", render: (r) => r.triggered_by },
              { key: "analysed_at", label: "Analysed", render: (r) => <><When iso={r.analysed_at} />{r.reuse_count > 0 && <span className="cell-sub" title="Later calls found the inputs unchanged and reused this run">reused {fmtInt(r.reuse_count)}× · checked <When iso={r.last_checked_at} /></span>}</> },
              { key: "data_as_of", label: "Data as of", render: (r) => <><When iso={r.data_as_of} /><span className="cell-sub">business <When iso={r.business_as_of} /></span></> },
              { key: "params", label: "Params", render: (r) => <ParamsText params={r.params} /> },
              { key: "rows_written", label: "Rows", align: "right", render: (r) => fmtInt(r.rows_written) },
              { key: "took", label: "Took", align: "right", render: (r) => fmtDuration(took(r)) },
              { key: "analysis", label: "Analysis", render: (r) => (r.analysis_id ? <Link to={`/analyses/${r.analysis_id}`} onClick={(e) => e.stopPropagation()}>{r.analysis_id.slice(0, 8)}</Link> : <span className="muted">{DASH}</span>) },
            ]}
          />
        )}
      </div>
      <div className="panel">
        <h3 className="panel-title">
          Mart rows {runId ? <>of run #{runId}</> : <span className="muted" style={{ fontWeight: 400, fontSize: 13 }}>· the newest succeeded run (any params)</span>}
          {runId && <button className="link" style={{ marginLeft: 10, fontSize: 13, fontWeight: 400 }} onClick={() => set({ run: null, mpage: null })}>newest</button>}
        </h3>
        {mart.error ? <AssistError error={mart.error} /> : mart.loading && !mart.data ? <p className="muted">Loading…</p> : mart.data && (
          <MartView m={mart.data} onPage={(p) => set({ mpage: p > 1 ? String(p) : null })} />
        )}
      </div>
    </>
  );
}

function Loaded({ name }: { name: string }) {
  const st = useLoad(() => assist.recipes(), [name]);
  if (st.error) return <AssistError error={st.error} />;
  if (!st.data) return <p className="muted">Loading…</p>;
  const recipe = st.data.items.find((r) => r.name === name);
  if (!recipe) return <div className="callout fail">No recipe <code>{name}</code>. <Link to="/analytics">All recipes</Link></div>;
  return <RecipeBody key={recipe.name} recipe={recipe} onRan={st.reload} />;
}

export default function Recipe() {
  const { recipe = "" } = useParams();
  return (
    <>
      <Crumbs trail={[{ label: "Analytics", to: "/analytics" }, { label: <code>{recipe}</code> }]} />
      <div className="page-head">
        <div>
          <h2><code style={{ fontSize: 18 }}>{recipe}</code></h2>
          <p className="lede">Processed analytics: run the recipe, read its mart rows per run, and see how fresh each run's inputs were.</p>
        </div>
      </div>
      <AssistGate>
        <Loaded name={recipe} />
      </AssistGate>
    </>
  );
}
