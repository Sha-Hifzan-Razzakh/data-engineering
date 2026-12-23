// Evidence rows on screen: a compact table (first 20 rows, then every stored row with paging) and, when the rows sit on
// a day / month / quarter axis, a line chart of one measure at a time (the app's own SVG Lines; one y-axis per chart).
import { useMemo, useState, type ReactNode } from "react";

import type { Cell, RowDict } from "../../api/assist";
import { Lines, SERIES } from "../charts";
import { DataTable, type Column } from "../DataTable";
import { MASK } from "../RowsTable";
import { Legend } from "../ui";
import { cellText, chartData, chartPlan, toRecords, xLabel } from "./rows";

export function CellView({ v, column }: { v: Cell | undefined; column: string }): ReactNode {
  if (v === null || v === undefined) return <span className="null">null</span>;
  if (v === MASK) return <span className="masked" title="PII: masked by the API">{MASK}</span>;
  const text = cellText(v, column);
  if (typeof v === "string" && text !== v) return <span className="nowrap" title={v}>{text}</span>;
  return text.length > 24 ? <span className="cellclip" title={text}>{text}</span> : text;
}

function isNumericColumn(rows: Cell[][], i: number): boolean {
  const vals = rows.map((r) => r[i]).filter((v) => v !== null && v !== undefined);
  return vals.length > 0 && vals.every((v) => typeof v === "number");
}

/** Rows as stored with the evidence: the first `preview` rows, a button for all of them (paged, sortable). */
export function ResultTable({ columns, rows, total, truncated, preview = 20, highlight }: {
  columns: string[];
  rows: Cell[][];
  /** rows the source had in total (row_count); more than `rows.length` when only some were stored */
  total?: number | null;
  truncated?: boolean;
  preview?: number;
  /** 0-based row index to mark (a figure found there) */
  highlight?: number | null;
}) {
  const [all, setAll] = useState(false);
  const recs = useMemo(() => toRecords(columns, rows).map((r, i) => ({ ...r, __i: i })), [columns, rows]);
  const cols: Column<RowDict & { __i: number }>[] = columns.map((c, i) => {
    const numeric = isNumericColumn(rows, i);
    return {
      key: c,
      label: c.replace(/_/g, "_\u200b"),
      align: numeric && !/(^|_)id$|^cert$/.test(c) ? "right" : undefined,
      sort: (r) => {
        const v = r[c];
        return typeof v === "boolean" ? Number(v) : v;
      },
      render: (r) => <CellView v={r[c]} column={c} />,
    };
  });
  const shown = all ? recs : recs.slice(0, preview);
  const more = rows.length - shown.length;
  const notStored = total != null && total > rows.length ? total - rows.length : 0;
  return (
    <div>
      <DataTable
        className="compact data-rows"
        rows={shown}
        columns={cols}
        rowKey={(r) => r.__i}
        rowClass={(r) => (highlight != null && r.__i === highlight ? "sel" : undefined)}
        pageSize={all ? 50 : 0}
        empty="No rows: the query returned nothing for these params."
      />
      {(more > 0 || all || notStored > 0 || truncated) && (
        <div className="table-foot">
          <span>
            {shown.length.toLocaleString()} of {rows.length.toLocaleString()} stored row{rows.length === 1 ? "" : "s"}
            {notStored > 0 && <> · {total?.toLocaleString()} in the source ({notStored.toLocaleString()} not stored with the evidence)</>}
            {truncated && <> · <span className="s-warn" title="The query hit its row limit: there were more rows than it returned">truncated at the limit</span></>}
          </span>
          {rows.length > preview && <button onClick={() => setAll((v) => !v)}>{all ? `First ${preview} only` : `Show all ${rows.length.toLocaleString()} stored rows`}</button>}
        </div>
      )}
    </div>
  );
}

/** One measure over day / month_start / quarter, a series per group; null when the rows do not make a chart. */
export function ResultChart({ columns, rows, height = 150 }: { columns: string[]; rows: Cell[][]; height?: number }) {
  const plan = useMemo(() => chartPlan(columns, rows), [columns, rows]);
  const [measure, setMeasure] = useState<string | null>(null);
  if (!plan) return null;
  const m = measure && plan.measures.includes(measure) ? measure : plan.measures[0];
  const data = chartData(columns, rows, plan, m);
  return (
    <figure className="chart" style={{ margin: "4px 0 8px", maxWidth: 760 }}>
      <div className="row" style={{ justifyContent: "space-between", fontSize: 12.5 }}>
        <span className="muted">
          <strong style={{ color: "var(--text)" }}>{m}</strong> by {plan.x}
          {plan.group && <> · one line per {plan.group}</>}
        </span>
        {plan.measures.length > 1 && (
          <select value={m} onChange={(e) => setMeasure(e.target.value)} aria-label="Measure to chart" style={{ fontSize: 12, padding: "2px 6px" }}>
            {plan.measures.map((c) => <option key={c} value={c}>{c}</option>)}
          </select>
        )}
      </div>
      {plan.group && <Legend items={data.series.map((s, i) => ({ label: s.label, color: SERIES[i % SERIES.length] }))} />}
      <Lines x={data.x} series={data.series} label={xLabel(plan.x)} height={height} />
    </figure>
  );
}
