// Pure helpers over evidence rows (columns + rows as arrays, the shape every assist result uses): which columns can be
// charted, how a cell reads, how a compare diff lays out as a table. No React here.
import type { Cell, RowDiff, RowDict } from "../../api/assist";

/** Columns that put rows on a time axis, in order of preference (the query contract's names). */
export const X_COLUMNS = ["day", "month_start", "quarter"];
/** Numeric columns that are identifiers or ranks, not measures. */
const NOT_MEASURES = /(^|_)id$|^cert$|^rank|^step_no$|^return_code$/;

export interface ChartPlan {
  x: string;
  measures: string[];
  /** a small text column that splits the rows into series (e.g. pipeline_id, product) */
  group: string | null;
}

function distinct(values: Cell[]): Cell[] {
  return Array.from(new Set(values));
}

/**
 * Whether the rows make a time chart: a day / month_start / quarter column, at least one numeric measure, and one row
 * per x (or per x and a group column with at most `maxGroups` values). Null when no honest chart can be drawn.
 */
export function chartPlan(columns: string[], rows: Cell[][], maxGroups = 5): ChartPlan | null {
  if (rows.length < 1) return null;
  const x = X_COLUMNS.find((c) => columns.includes(c));
  if (!x) return null;
  const xi = columns.indexOf(x);
  const measures = columns.filter((c, i) => {
    if (c === x || NOT_MEASURES.test(c)) return false;
    const vals = rows.map((r) => r[i]).filter((v) => v !== null && v !== undefined);
    return vals.length > 0 && vals.every((v) => typeof v === "number");
  });
  if (!measures.length) return null;
  const xs = rows.map((r) => String(r[xi]));
  if (new Set(xs).size === xs.length) return { x, measures, group: null };
  for (const [i, c] of columns.entries()) {
    if (c === x || measures.includes(c)) continue;
    const vals = rows.map((r) => r[i]);
    if (!vals.every((v) => typeof v === "string")) continue;
    const groups = distinct(vals);
    if (groups.length < 2 || groups.length > maxGroups) continue;
    const pairs = new Set(rows.map((r) => `${r[i]}\u0000${r[xi]}`));
    if (pairs.size === rows.length) return { x, measures, group: c };
  }
  return null;
}

export interface ChartData {
  x: string[];
  series: { label: string; values: (number | null)[] }[];
}

/** The plan's measure as one series per group, on the sorted x values (ISO dates and "2026Q3" sort as text). */
export function chartData(columns: string[], rows: Cell[][], plan: ChartPlan, measure: string): ChartData {
  const xi = columns.indexOf(plan.x);
  const mi = columns.indexOf(measure);
  const gi = plan.group ? columns.indexOf(plan.group) : -1;
  const x = Array.from(new Set(rows.map((r) => String(r[xi])))).sort();
  const groups = gi >= 0 ? Array.from(new Set(rows.map((r) => String(r[gi])))).sort() : [measure];
  const series = groups.map((g) => {
    const byX = new Map<string, number | null>();
    for (const r of rows) {
      if (gi >= 0 && String(r[gi]) !== g) continue;
      const v = r[mi];
      byX.set(String(r[xi]), typeof v === "number" ? v : null);
    }
    return { label: g, values: x.map((d) => byX.get(d) ?? null) };
  });
  return { x, series };
}

/** Axis labels: "18 Dec" for days, "2026-09" for months, the quarter as is. */
export function xLabel(column: string): (v: string) => string {
  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  if (column === "day") return (v) => (/^\d{4}-\d{2}-\d{2}/.test(v) ? `${Number(v.slice(8, 10))} ${MONTHS[Number(v.slice(5, 7)) - 1]}` : v);
  if (column === "month_start") return (v) => (/^\d{4}-\d{2}/.test(v) ? `${MONTHS[Number(v.slice(5, 7)) - 1]} ${v.slice(2, 4)}` : v);
  return (v) => v;
}

/** How a stored cell reads: numbers grouped (ids not), UTC timestamps shortened but on the same clock. */
export function cellText(v: Cell | undefined, column: string): string {
  if (v === null || v === undefined) return "null";
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "number") {
    return v.toLocaleString("en-US", { maximumFractionDigits: 6, useGrouping: !NOT_MEASURES.test(column) && !/year/.test(column) });
  }
  const m = v.match(/^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(?:\.\d+)?(\+00:00|Z)$/);
  return m ? `${m[1]} ${m[2]} UTC` : v;
}

/** Rows as objects keyed by column (for the shared DataTable). */
export function toRecords(columns: string[], rows: Cell[][]): RowDict[] {
  return rows.map((r) => Object.fromEntries(columns.map((c, i) => [c, r[i] ?? null])));
}

// ---------------------------------------------------------------- compare
export type DiffKind = "added" | "removed" | "changed";

export interface DiffRow {
  kind: DiffKind;
  /** the row's cells (for "changed": the key cells, then the new value of each changed cell) */
  cells: RowDict;
  /** changed cells only: column -> old and new value */
  changes: Record<string, { old: Cell; new: Cell }>;
}

/**
 * A row diff as one table: the key columns first, then every other column that appears in an added, removed or
 * changed row, in first-seen order. Added rows first, then changed, then removed (the order a reader checks them).
 */
export function diffTable(diff: RowDiff): { columns: string[]; rows: DiffRow[] } {
  const cols: string[] = [...diff.key];
  const see = (c: string) => {
    if (!cols.includes(c)) cols.push(c);
  };
  diff.added.forEach((r) => Object.keys(r).forEach(see));
  diff.changed.forEach((r) => Object.keys(r.cells).forEach(see));
  diff.removed.forEach((r) => Object.keys(r).forEach(see));
  const rows: DiffRow[] = [
    ...diff.added.map((r) => ({ kind: "added" as const, cells: r, changes: {} })),
    ...diff.changed.map((r) => ({
      kind: "changed" as const,
      cells: { ...r.key, ...Object.fromEntries(Object.entries(r.cells).map(([c, v]) => [c, v.new])) },
      changes: r.cells,
    })),
    ...diff.removed.map((r) => ({ kind: "removed" as const, cells: r, changes: {} })),
  ];
  return { columns: cols, rows };
}

// ---------------------------------------------------------------- answer text
export type AnswerPart = { text: string } | { labels: string[] } | { figure: string };

const LABELS = /\[((?:[DMS]\d+)(?:\s*,\s*[DMS]\d+)*)\]/g;

function escapeRe(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Split answer text into plain text, evidence label chips ("[D1]", "[D1, M2]") and the figures the check could not
 * find in the evidence (`badFigures`, matched as whole numbers so "12" does not mark "120").
 */
export function answerParts(text: string, badFigures: string[] = []): AnswerPart[] {
  const out: AnswerPart[] = [];
  const figs = Array.from(new Set(badFigures.filter(Boolean))).sort((a, b) => b.length - a.length);
  const figRe = figs.length ? new RegExp(`(?<![\\w.,])(${figs.map(escapeRe).join("|")})(?![\\w]|[.,]\\d)`, "g") : null;
  const pushText = (s: string) => {
    if (!s) return;
    if (!figRe) {
      out.push({ text: s });
      return;
    }
    let last = 0;
    for (const m of s.matchAll(figRe)) {
      const at = m.index ?? 0;
      if (at > last) out.push({ text: s.slice(last, at) });
      out.push({ figure: m[0] });
      last = at + m[0].length;
    }
    if (last < s.length) out.push({ text: s.slice(last) });
  };
  let last = 0;
  for (const m of text.matchAll(LABELS)) {
    const at = m.index ?? 0;
    pushText(text.slice(last, at));
    out.push({ labels: m[1].split(",").map((l) => l.trim()) });
    last = at + m[0].length;
  }
  pushText(text.slice(last));
  return out;
}

/** "unsupported_figure:12.5" -> "figure 12.5 is not in the evidence"; other issue codes in words. */
export function issueText(issue: string): string {
  const [code, ...rest] = issue.split(":");
  const arg = rest.join(":");
  if (code === "unsupported_figure") return `figure ${arg} is not in the evidence`;
  if (code === "unknown_label") return `cites ${arg || "a label"} that is not in the evidence`;
  if (code === "no_source" || code === "uncited") return "cites no evidence";
  return issue.replace(/_/g, " ");
}
