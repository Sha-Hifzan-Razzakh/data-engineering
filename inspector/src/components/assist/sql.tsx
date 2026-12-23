// Model-written SQL on screen (ASSIST-10, docs/assist/SPEC.md section 16): the badge that marks rows a model's query
// read, the query itself in a collapsible code block with a copy button, and the note that says how it was checked.
import { useState } from "react";

import type { JsonObject } from "../../api/assist";
import { fmtInt } from "../format";
import { Badge } from "../ui";

export const SQL_BADGE_TITLE =
  "A model wrote this query for the question: no named query or recipe fit. It was checked (one read-only SELECT over allowed tables) " +
  "and ran read-only with the statement timeout and PII masked, but it was not reviewed like a named query: its rows are less certain.";

export function SqlBadge() {
  return (
    <Badge tone="warn" title={SQL_BADGE_TITLE}>
      Model-written SQL
    </Badge>
  );
}

/** Copy `text` to the clipboard; says "copied" for a moment. */
export function CopyButton({ text, label = "Copy" }: { text: string; label?: string }) {
  const [done, setDone] = useState<"copied" | "failed" | null>(null);
  const copy = () => {
    const ok = () => setDone("copied");
    const fail = () => setDone("failed");
    if (navigator.clipboard?.writeText) navigator.clipboard.writeText(text).then(ok, fail);
    else fail();
    window.setTimeout(() => setDone(null), 1500);
  };
  return (
    <button type="button" className="link" onClick={copy} title="Copy the SQL to the clipboard">
      {done ?? label}
    </button>
  );
}

/** The SQL that ran, collapsible, with a copy button. */
export function SqlBlock({ sql, open = false, title = "SQL" }: { sql: string; open?: boolean; title?: string }) {
  const lines = sql.split("\n").length;
  return (
    <details className="sql-block" open={open}>
      <summary>
        <span>{title}</span> <span className="muted">· {lines} line{lines === 1 ? "" : "s"}</span>
        <span className="right" onClick={(e) => e.preventDefault()}>
          <CopyButton text={sql} />
        </span>
      </summary>
      <pre className="sql-code"><code>{sql}</code></pre>
    </details>
  );
}

function strings(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
}

/** How the query was checked before it ran, from the params the API stored with it. */
export function ValidationNote({ params }: { params: JsonObject | null | undefined }) {
  const tables = strings(params?.tables);
  const masked = strings(params?.masked);
  const limit = typeof params?.limit === "number" ? params.limit : null;
  return (
    <p className="note sql-note">
      Checked before it ran: one read-only <code>SELECT</code>, schema-qualified tables from the allow-list only
      {tables.length > 0 && <> ({tables.map((t, i) => <span key={t}>{i > 0 && ", "}<code>{t}</code></span>)})</>}, no writes, no denied
      functions, no system catalogs. It ran in a read-only transaction with the statement timeout
      {limit != null && <>, at most {fmtInt(limit)} rows</>}.{" "}
      {masked.length > 0 ? <>PII masked: {masked.map((c, i) => <span key={`${c}${i}`}>{i > 0 && ", "}<code>{c}</code></span>)}.</> : <>No PII column in the output.</>}{" "}
      A model wrote it, so its rows are less certain than a named query's; the as-of filter is the model's too.
    </p>
  );
}
