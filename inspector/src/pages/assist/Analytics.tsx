// Assist screen: Analytics - the recipe catalog (docs/assist/SPEC.md sections 5 and 11). Each recipe turns named queries
// into a mart in schema analytics; the table shows its schedule, its latest run and how fresh that run is.
import { Link, useNavigate } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, type Recipe, type RecipeRun } from "../../api/assist";
import { AssistError, AssistGate, FreshChip, HealthLine, When } from "../../components/assist/common";
import { DataTable } from "../../components/DataTable";
import { StatusChip } from "../../components/ui";

/** When the latest run was computed or last re-checked (the later one): what freshness sorts by. */
function lastSeen(run: RecipeRun | null | undefined): string | undefined {
  if (!run) return undefined;
  return run.last_checked_at && run.last_checked_at > run.analysed_at ? run.last_checked_at : run.analysed_at;
}

function Catalog() {
  const navigate = useNavigate();
  const st = useLoad(() => assist.recipes(), []);
  if (st.error) return <AssistError error={st.error} />;
  if (st.loading || !st.data) return <p className="muted">Loading…</p>;
  return (
    <div className="panel">
      <DataTable<Recipe>
        rows={st.data.items}
        rowKey={(r) => r.name}
        onRowClick={(r) => navigate(`/analytics/${r.name}`)}
        defaultSort={{ key: "name" }}
        empty="No recipes registered."
        columns={[
          {
            key: "name", label: "Recipe", sort: (r) => r.name, render: (r) => (
              <>
                <Link to={`/analytics/${r.name}`} onClick={(e) => e.stopPropagation()}><code>{r.name}</code></Link> <span className="muted" style={{ fontSize: 12 }}>v{r.version}</span>
                <span className="cell-sub clamp3" style={{ maxWidth: 560 }}>{r.description}</span>
              </>
            ),
          },
          { key: "schedule", label: "Schedule", sort: (r) => r.schedule ?? "~", render: (r) => r.schedule ?? <span className="muted">on demand</span> },
          {
            key: "mart", label: "Mart · inputs", render: (r) => (
              <>
                <code>{r.mart}</code>
                <span className="cell-sub">
                  from {r.inputs.map((q, i) => <span key={q}>{i > 0 && ", "}<Link to={`/analytics/queries?q=${q}`} onClick={(e) => e.stopPropagation()}>{q}</Link></span>)}
                </span>
              </>
            ),
          },
          {
            key: "latest", label: "Latest run", sort: (r) => r.latest_run?.analysed_at, render: (r) => {
              const run = r.latest_run;
              if (!run) return <span className="muted">never run</span>;
              return (
                <>
                  <span className="nowrap"><StatusChip status={run.status} /> <Link to={`/analytics/${r.name}?run=${run.recipe_run_id}`} onClick={(e) => e.stopPropagation()}>#{run.recipe_run_id}</Link> <span className="muted">by {run.triggered_by}</span></span>
                  <span className="cell-sub">analysed <When iso={run.analysed_at} /></span>
                  <span className="cell-sub">data as of <When iso={run.data_as_of} /></span>
                </>
              );
            },
          },
          {
            key: "fresh", label: "Freshness", sort: (r) => lastSeen(r.latest_run), render: (r) => (
              <FreshChip schedule={r.schedule} analysedAt={r.latest_run?.analysed_at} status={r.latest_run?.status} checkedAt={r.latest_run?.last_checked_at} />
            ),
          },
        ]}
      />
      <p className="note">
        A run is reused when a succeeded run with the same fingerprint exists (same params, same input data as of, same SQL, same rows): then
        no new run is recorded. Freshness follows the scheduler: a daily recipe is due 20 h after its last run, a weekly one after 6.5 days.
      </p>
    </div>
  );
}

export default function Analytics() {
  return (
    <>
      <div className="page-head">
        <div>
          <h2>Analytics</h2>
          <p className="lede">
            Recipes: pure computations over named queries, written as marts in <code>analytics.*</code> with the time stamps of their inputs.
            Open one to run it with your params, see its run history and the rows of any run. The unprocessed numbers behind them are
            under <Link to="/analytics/queries">Raw numbers</Link>.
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
