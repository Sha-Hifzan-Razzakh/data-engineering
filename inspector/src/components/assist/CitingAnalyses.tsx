// The Run report's "Analyses citing this run" panel: stored analyses whose evidence read this ctl.run
// (GET /api/v1/assist/analyses?run_id=). Renders nothing while loading and nothing at all when assist is not
// mounted (404) or not available (503), so the report looks the same on an Inspector without assist.
import { Link, useNavigate } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, isNotMounted, isUnavailable } from "../../api/assist";
import { DataTable } from "../DataTable";
import { ErrorBox } from "../ui";
import { analysisColumnsLite } from "./listColumns";

export default function CitingAnalyses({ runId, pipelineId }: { runId: number; pipelineId: string }) {
  const navigate = useNavigate();
  const st = useLoad(() => assist.analyses({ run_id: runId, page_size: 10 }), [runId]);
  if (st.loading || (st.error && (isNotMounted(st.error) || isUnavailable(st.error)))) return null;
  return (
    <section className="panel" aria-label="Analyses citing this run">
      <h3 className="panel-title">
        Analyses citing this run{" "}
        {st.data && st.data.total > 0 && <span className="muted" style={{ fontWeight: 400, fontSize: 13 }}>· {st.data.total}</span>}
        {st.data && st.data.total > st.data.items.length && (
          <Link to={`/analyses?run_id=${runId}`} style={{ marginLeft: 10, fontSize: 13, fontWeight: 400 }}>all {st.data.total} →</Link>
        )}
      </h3>
      {st.error ? (
        <ErrorBox error={st.error} />
      ) : st.data && st.data.items.length ? (
        <DataTable rows={st.data.items} columns={analysisColumnsLite} rowKey={(r) => r.analysis_id} onRowClick={(r) => navigate(`/analyses/${r.analysis_id}`)} />
      ) : (
        <p className="muted" style={{ margin: 0, fontSize: 13 }}>
          No stored analysis read this run.{" "}
          <Link to={`/ask?q=${encodeURIComponent(`How did run ${runId} of ${pipelineId} go?`)}`}>Ask about it</Link>
        </p>
      )}
    </section>
  );
}
