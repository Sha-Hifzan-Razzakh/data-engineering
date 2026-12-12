// Rows of a layer table (bronze / silver / quarantine) as the API returns them: masked PII shows as •••, nulls as
// "null", engine columns (_run_id, _row_hash, ...) start hidden behind the column picker. Paging is the server's.
import type { ReactNode } from "react";

import type { RowColumn, RowsPage } from "../types";
import { DataTable, type Column } from "./DataTable";
import { shortHash, shortRule } from "./format";
import { Badge } from "./ui";

export const MASK = "•••";
const ENGINE_COLS = new Set(["_run_id", "_ingested_at", "_source_ref", "_row_hash", "_src_updated_at", "failed_rules", "quarantined_at", "resolved_run_id"]);

function cell(v: unknown, col: RowColumn): ReactNode {
  if (v === null || v === undefined) return <span className="null">null</span>;
  if (v === MASK) return <span className="masked" title="PII: masked by the API (INSPECT_SHOW_PII=false)">{MASK}</span>;
  if (Array.isArray(v)) return v.join(", ");
  if (typeof v === "boolean") return v ? "true" : "false";
  if (col.name === "_row_hash" && typeof v === "string") return <code title={v}>{shortHash(v, 12)}</code>;
  if (col.name === "rule_id" && typeof v === "string") return <code title={v}>{shortRule(v)}</code>;
  if (typeof v === "number") {
    const scale = col.type.match(/numeric\(\d+,\s*(\d+)\)/);
    const digits = scale ? Number(scale[1]) : undefined;
    return v.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits ?? 6, useGrouping: !/_id$|^cert$/.test(col.name) });
  }
  const s = String(v);
  // long text wraps to at most two lines instead of widening the table
  return s.length > 18 ? <span className="cellclip" title={s}>{s}</span> : s;
}

export function RowsTable({ page, onPage, urlKey, maxDefault = 7 }: {
  page: RowsPage;
  onPage: (page: number) => void;
  urlKey?: string;
  maxDefault?: number;
}) {
  let business = 0;
  // quarantine rows carry their own columns first: show fewer of the batch's columns by default
  const limit = page.columns.some((c) => c.name === "quarantine_id") ? Math.min(maxDefault, 4) : maxDefault;
  const columns: Column<Record<string, unknown>>[] = page.columns.map((c) => {
    const engine = ENGINE_COLS.has(c.name);
    // PII columns always start visible (so the masking shows); other business columns after `maxDefault` start hidden
    const keep = c.pii || ["quarantine_id", "rule_id", "reason", "status", "run_id"].includes(c.name);
    const optional = engine || (!keep && ++business > limit);
    return {
      key: c.name,
      label: c.name.replace(/_/g, "_\u200b"), // long column names break after an underscore
      title: `${c.type}${c.pii ? " · PII" : ""}`,
      optional,
      nowrap: !/text|char/.test(c.type),
      align: /int|numeric|bigint|smallint/.test(c.type) && !/_id$/.test(c.name) ? "right" : undefined,
      render: (r) => cell(r[c.name], c),
    };
  });
  return (
    <>
      <div className="row" style={{ marginBottom: 6, fontSize: 12 }}>
        {page.pii_masked ? <Badge title="INSPECT_SHOW_PII is false on the API">PII masked as {MASK}</Badge> : <Badge tone="warn">PII shown (INSPECT_SHOW_PII=true)</Badge>}
        <span className="muted">{page.columns.filter((c) => c.pii).map((c) => c.name).join(", ") || "no PII columns"}</span>
        {page.table && <span className="muted" style={{ marginLeft: "auto" }}>from <code>{page.table}</code>{page.estimated ? " · total estimated (pg_class)" : ""}</span>}
      </div>
      <DataTable
        className="data-rows"
        rows={page.items}
        columns={columns}
        rowKey={(r) => String(r.quarantine_id ?? r._row_hash ?? JSON.stringify(r).slice(0, 80))}
        server={{ total: page.total, page: page.page, pageSize: page.page_size, onPage }}
        picker
        urlKey={urlKey}
        empty="No rows."
      />
    </>
  );
}
