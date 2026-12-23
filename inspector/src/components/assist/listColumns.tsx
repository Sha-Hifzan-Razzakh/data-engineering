// The columns of an analyses list (the Analyses screen, and a lighter set for the Run report's panel).
import { Link } from "react-router-dom";

import type { AnalysisItem } from "../../api/assist";
import type { Column } from "../DataTable";
import { fmtDuration, fmtInt } from "../format";
import { Badge } from "../ui";
import { AnalysisStatusChip, fmtCost, Range, When } from "./common";

export const analysisColumns: Column<AnalysisItem>[] = [
  {
    key: "analysed_at", label: "Asked", nowrap: true, render: (r) => (
      <>
        <When iso={r.analysed_at} />
        {r.requested_as_of && <span className="cell-sub" title="asked about this past time">as of <When iso={r.requested_as_of} /></span>}
      </>
    ),
  },
  {
    key: "question", label: "Question", render: (r) => (
      <>
        <Link to={`/analyses/${r.analysis_id}`} onClick={(e) => e.stopPropagation()} style={{ color: "inherit", textDecoration: "none", fontWeight: 500 }}>{r.question}</Link>
        {r.rerun_of && <> <Badge tone="accent" title={`re-run of ${r.rerun_of}`}>re-run</Badge></>}
        {r.answer_text && <span className="cell-sub clamp3" style={{ maxWidth: 640 }}>{r.answer_text}</span>}
      </>
    ),
  },
  { key: "status", label: "Status", render: (r) => <AnalysisStatusChip status={r.status} /> },
  {
    key: "data", label: "Data as of", title: "data_as_of of the evidence (oldest – newest); business time below", render: (r) => (
      <span style={{ fontSize: 12.5 }}>
        <Range min={r.data_as_of_min} max={r.data_as_of_max} />
        {r.business_as_of_max && <span className="cell-sub">business to <When iso={r.business_as_of_max} /></span>}
      </span>
    ),
  },
  { key: "source_count", label: "Sources", align: "right", render: (r) => fmtInt(r.source_count) },
  { key: "latency_ms", label: "Latency", align: "right", render: (r) => fmtDuration(r.latency_ms) },
  { key: "cost_usd", label: "Cost", align: "right", render: (r) => <span title={r.model ?? undefined}>{fmtCost(r.cost_usd)}</span> },
];

const LITE = ["analysed_at", "question", "status", "data", "source_count"];
export const analysisColumnsLite: Column<AnalysisItem>[] = analysisColumns.filter((c) => LITE.includes(c.key));
