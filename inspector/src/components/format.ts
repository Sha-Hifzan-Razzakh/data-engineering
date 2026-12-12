// Formatters. Missing values print as "–" (the API sends null for missing, never 0). Times are shown in the offset
// the API wrote them in (the pipelines run on Asia/Dubai), not the browser's, so a run that started at 01:00 reads 01:00.

export const DASH = "–";
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function fmtInt(v: number | null | undefined): string {
  return v == null ? DASH : Math.round(v).toLocaleString("en-US");
}

export function fmtCompact(v: number | null | undefined): string {
  if (v == null) return DASH;
  const a = Math.abs(v);
  if (a >= 1e9) return `${(v / 1e9).toFixed(a >= 1e10 ? 0 : 1)} B`;
  if (a >= 1e6) return `${(v / 1e6).toFixed(a >= 1e7 ? 0 : 1)} M`;
  if (a >= 1e4) return `${(v / 1e3).toFixed(a >= 1e5 ? 0 : 1)} k`;
  return fmtInt(v);
}

/** A number as it was measured: integers stay integers, others get up to `digits` decimals. */
export function fmtNum(v: number | null | undefined, digits = 2): string {
  if (v == null) return DASH;
  if (Number.isInteger(v)) return fmtInt(v);
  const a = Math.abs(v);
  if (a >= 1000) return v.toLocaleString("en-US", { maximumFractionDigits: 0 });
  return v.toLocaleString("en-US", { maximumFractionDigits: a < 1 ? 4 : digits });
}

export function fmtMoney(v: string | number | null | undefined): string {
  if (v == null) return DASH;
  const n = typeof v === "string" ? Number(v) : v;
  return Number.isFinite(n) ? n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : String(v);
}

export function fmtDuration(ms: number | null | undefined): string {
  if (ms == null) return DASH;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 59_950) return `${(ms / 1000).toFixed(ms < 9_950 ? 1 : 0)} s`;
  const total = Math.round(ms / 1000);
  const m = Math.floor(total / 60);
  if (m < 60) return `${m} m ${String(total % 60).padStart(2, "0")} s`;
  return `${Math.floor(m / 60)} h ${String(m % 60).padStart(2, "0")} m`;
}

export function fmtAge(minutes: number | null | undefined): string {
  if (minutes == null) return DASH;
  if (minutes < 60) return `${minutes} min`;
  const h = Math.floor(minutes / 60);
  if (h < 48) return `${h} h ${String(minutes % 60).padStart(2, "0")} m`;
  return `${Math.floor(h / 24)} d ${h % 24} h`;
}

interface Parts { y: string; mo: number; d: number; time: string; off: string }
function parts(iso: string): Parts | null {
  const m = iso.match(/^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?)(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})?)?$/);
  if (!m) return null;
  return { y: m[1], mo: Number(m[2]), d: Number(m[3]), time: m[4] ?? "", off: m[5] ?? "" };
}

/** "12 Dec 01:00:02" (seconds kept: runs are short). */
export function fmtTime(iso: string | null | undefined, opts: { seconds?: boolean; year?: boolean } = {}): string {
  if (!iso) return DASH;
  const p = parts(iso);
  if (!p) return iso;
  const t = opts.seconds === false ? p.time.slice(0, 5) : p.time;
  return `${p.d} ${MONTHS[p.mo - 1]}${opts.year ? ` ${p.y}` : ""}${t ? ` ${t}` : ""}`;
}

export function fmtClock(iso: string | null | undefined): string {
  if (!iso) return DASH;
  return parts(iso)?.time ?? iso;
}

export function fmtDate(iso: string | null | undefined, year = false): string {
  if (!iso) return DASH;
  const p = parts(iso);
  return p ? `${p.d} ${MONTHS[p.mo - 1]}${year ? ` ${p.y}` : ""}` : iso;
}

export function fmtDay(day: string): string {
  return fmtDate(day);
}

export function tzOf(iso: string | null | undefined): string {
  if (!iso) return "";
  const p = parts(iso);
  return p?.off === "+04:00" ? "Dubai time (+04:00)" : p?.off ? `UTC${p.off}` : "";
}

export function shortHash(h: string | null | undefined, n = 8): string {
  return h ? h.slice(0, n) : DASH;
}

/** Rule ids are "<pipeline>.<id>" or "<pipeline>.<entity>.<column>.<rule>": drop the pipeline part. */
export function shortRule(ruleId: string | null | undefined): string {
  if (!ruleId) return DASH;
  const i = ruleId.indexOf(".");
  return i > 0 && ruleId.slice(0, i).startsWith("e1_") ? ruleId.slice(i + 1) : ruleId;
}

export const RC_LABEL: Record<number, string> = {
  0: "success",
  1: "success with quarantine",
  2: "no new data",
  3: "quality threshold breached",
  4: "failure",
};

export function rcText(rc: number | null | undefined): string {
  return rc == null ? DASH : `${rc} · ${RC_LABEL[rc] ?? "unknown"}`;
}

export function pct(part: number, whole: number): string {
  if (!whole) return DASH;
  const v = (part / whole) * 100;
  return `${v < 1 && v > 0 ? v.toFixed(2) : v.toFixed(v < 10 ? 1 : 0)}%`;
}

/** A metric name as the engine writes it ("p95:amount_czk") in words. */
export function metricText(metric: string): string {
  const [kind, col] = metric.split(":");
  const words: Record<string, string> = {
    volume: "rows landed (volume)",
    freshness_s: "freshness (s since newest change)",
    null_rate: "null rate",
    p50: "median (p50)",
    p95: "p95",
  };
  return col ? `${words[kind] ?? kind} · ${col}` : words[kind] ?? kind;
}

/** step_log messages: the engine writes JSON summaries for validate / silver_merge / rule rows; say them in words. */
export function stepMessage(msg: string | null | undefined): string {
  if (!msg) return DASH;
  if (!msg.startsWith("{")) return msg;
  try {
    const m = JSON.parse(msg) as Record<string, unknown>;
    const n = (k: string) => (typeof m[k] === "number" ? (m[k] as number).toLocaleString("en-US") : String(m[k] ?? DASH));
    if ("quarantine_share" in m && "threshold" in m) {
      const share = Number(m.quarantine_share) * 100;
      const thr = Number(m.threshold) * 100;
      const over = share > thr;
      return `${n("quarantined")} of ${n("rows_in")} rows quarantined (${share.toFixed(share < 1 ? 2 : 0)}%${over ? `, above the ${thr}% threshold` : ""}); ${n("rows_out")} passed, ${n("fixed")} fixed`;
    }
    if ("inserted" in m && "staged" in m) {
      return `staged ${n("staged")}: inserted ${n("inserted")}, updated ${n("updated")}, unchanged ${n("unchanged")}${m.reconciled === false ? " · not reconciled" : ""}`;
    }
    if ("action" in m && "reason" in m) return `${m.reason} → ${m.action}`;
    return Object.entries(m).map(([k, v]) => `${k} ${typeof v === "object" ? JSON.stringify(v) : v}`).join(", ");
  } catch {
    return msg;
  }
}
