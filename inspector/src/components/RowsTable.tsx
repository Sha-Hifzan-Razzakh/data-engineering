// Rows of a layer table (bronze / silver / quarantine) as the API returns them: masked PII shows as •••, nulls as
// "null", engine columns (_run_id, _row_hash, ...) start hidden behind the column picker. Paging is the server's.
import type { ReactNode } from "react";

import type { RowColumn, RowsPage } from "../types";
import { DataTable, type Column } from "./DataTable";
import { shortHash } from "./format";
import { Badge } from "./ui";

export const MASK = "•••";
const ENGINE_COLS = new Set(["_run_id", "_ingested_at", "_source_ref", "_row_hash", "_src_updated_at", "failed_rules", "quarantined_at", "resolved_run_id"]);

function cell(v: unknown, col: RowColumn): ReactNode {
  if (v === null || v === undefined) return <span className="null">null</span>;
  if (v === MASK) return <span className="masked" title="PII: masked by the API (INSPECT_SHOW_PII=false)">{MASK}</span>;
  if (Array.isArray(v)) return v.join(", ");
  if (typeof v === "boolean") return v ? "true" : "false";
  if (col.name === "_row_hash" && typeof v === "string") return <code title={v}>{shortHash(v, 12)}</code>;
  if (typeof v === "number") {
    const scale = col.type.match(/numeric\(\d+,\s*(\d+)\)/);
    const digits = scale ? Number(scale[1]) : undefined;
    return v.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits ?? 6, useGrouping: !/_id$|^cert$/.test(col.name) });
  }
  const s = String(v);
  return s.length > 40 ? <span title={s}>{s.slice(0, 38)}…</span> : s;
}

export function RowsTable({ page, onPage, urlKey, maxDefault = 9 }: {
  page: RowsPage;
  onPage: (page: number) => void;
  urlKey?: string;
  maxDefault?: number;
}) {
  let business = 0;
  const columns: Column<Record<string, unknown>>[] = page.columns.map((c) => {
    const engine = ENGINE_COLS.has(c.name);
    // PII columns always start visible (so the masking shows); other business columns after `maxDefault` start hidden
    const keep = c.pii || ["quarantine_id", "rule_id", "reason", "status", "run_id"].includes(c.name);
    const optional = engine || (!keep && ++business > maxDefault);
    return {
      key: c.name,
      label: c.name,
      title: `${c.type}${c.pii ? " · PII" : ""}`,
      optional,
      nowrap: true,
      align: /int|numeric|bigint|smallint/.test(c.type) && !/_id$/.test(c.name) ? "right" : undefined,
      render: (r) => cell(r[c.name], c),
    };
  });
  return (
    <>
      <div className="row" style={{ marginBottom: 6, fontSize: 12 }}>
        {page.pii_masked ? <Badge title="INSPECT_SHOW_PII is false on the API">PII masked as {MASK}</Badge> : <Badge tone="warn">PII shown (INSPECT_SHOW_PII=true)</Badge>}
        <span className="muted">{page.columns.filter((c) => c.pii).map((c) => c.name).join(", ") || "no PII columns"}</span>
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
