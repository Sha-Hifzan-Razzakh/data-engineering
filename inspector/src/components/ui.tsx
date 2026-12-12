// Shared pieces: tiles, status chips, chart frame with "show table", numbered sections with a sticky contents list,
// empty and not-recorded states, breadcrumbs, the loading/error wrapper.
import { useEffect, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import type { Loaded } from "../api";
import { DASH, RC_LABEL } from "./format";

// ---------------------------------------------------------------- statuses
export type Tone = "ok" | "warn" | "fail" | "none" | "run";

/** Every status the API returns, mapped to one of five status colours (and nothing else uses them). */
export const STATUS_TONE: Record<string, Tone> = {
  // runs and steps
  succeeded: "ok",
  failed: "fail",
  skipped: "none",
  running: "run",
  // quarantine rows
  open: "warn",
  resolved: "ok",
  discarded: "none",
  // backfills and their intervals
  planned: "none",
  pending: "none",
  no_new_data: "ok",
  partial: "warn",
  // freshness
  stale: "warn",
  fresh: "ok",
};

export const TONE_COLOR: Record<Tone, string> = {
  ok: "var(--status-ok)",
  warn: "var(--status-warn)",
  fail: "var(--status-fail)",
  none: "var(--status-none)",
  run: "var(--status-run)",
};

export function toneOf(status: string | null | undefined): Tone {
  return (status && STATUS_TONE[status]) || "none";
}

export function statusColor(status: string | null | undefined): string {
  return TONE_COLOR[toneOf(status)];
}

export function StatusChip({ status, label, title }: { status: string | null | undefined; label?: string; title?: string }) {
  if (!status) return <span className="muted">{DASH}</span>;
  return (
    <span className={`chip s-${toneOf(status)}`} title={title}>
      {label ?? status.replace(/_/g, " ")}
    </span>
  );
}

/** Return codes 0-4 as the engine defines them (de_core.errors.ReturnCode). */
export function RcChip({ rc }: { rc: number | null | undefined }) {
  if (rc == null) return <span className="muted">{DASH}</span>;
  const tone: Tone = rc <= 1 ? "ok" : rc === 2 ? "none" : rc === 3 ? "warn" : "fail";
  return (
    <span className={`chip s-${tone}`} title={RC_LABEL[rc]}>
      {rc}
    </span>
  );
}

export function Badge({ children, tone, title }: { children: ReactNode; tone?: "warn" | "accent"; title?: string }) {
  return (
    <span className={`badge ${tone ?? ""}`} title={title}>
      {children}
    </span>
  );
}

export function Dot({ color, title }: { color: string; title?: string }) {
  return <span className="dot" style={{ background: color }} title={title} />;
}

// ---------------------------------------------------------------- tiles
export function Tile({ label, value, sub, tone, to, title }: {
  label: string;
  value: ReactNode;
  sub?: ReactNode;
  tone?: Tone;
  to?: string;
  title?: string;
}) {
  const body = (
    <>
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {sub != null && <div className="tile-sub">{sub}</div>}
    </>
  );
  const cls = `tile ${tone ? `t-${tone}` : ""}`;
  return to ? (
    <Link className={cls} to={to} title={title}>
      {body}
    </Link>
  ) : (
    <div className={cls} title={title}>
      {body}
    </div>
  );
}

// ---------------------------------------------------------------- charts
export interface LegendItem {
  label: string;
  color: string;
  kind?: "band";
}

export function Legend({ items }: { items: LegendItem[] }) {
  return (
    <div className="legend">
      {items.map((i) => (
        <span key={i.label}>
          <span className={`swatch ${i.kind ?? ""}`} style={i.kind ? undefined : { background: i.color }} />
          {i.label}
        </span>
      ))}
    </div>
  );
}

export type Cell = string | number | null | undefined;

/** Every chart: a title, one sentence on what it encodes, a legend, and the same data as a table. */
export function ChartFrame(props: {
  title: string;
  encodes: string;
  legend?: LegendItem[];
  table: { columns: string[]; rows: Cell[][] };
  children: ReactNode;
  className?: string;
}) {
  const [asTable, setAsTable] = useState(false);
  return (
    <figure className={`panel chart ${props.className ?? ""}`}>
      <div className="chart-head">
        <figcaption>
          <strong>{props.title}</strong>
          <span className="muted">{props.encodes}</span>
        </figcaption>
        <button onClick={() => setAsTable((v) => !v)} className="nowrap">
          {asTable ? "Show chart" : "Show table"}
        </button>
      </div>
      {props.legend && !asTable && <Legend items={props.legend} />}
      {asTable ? (
        <div className="table-wrap" style={{ marginTop: 8, maxHeight: 360, overflowY: "auto" }}>
          <table>
            <thead>
              <tr>{props.table.columns.map((c) => <th key={c}>{c}</th>)}</tr>
            </thead>
            <tbody>
              {props.table.rows.map((r, i) => (
                <tr key={i}>
                  {r.map((v, j) => (
                    <td key={j} className={typeof v === "number" ? "num" : undefined}>
                      {v == null ? DASH : typeof v === "number" ? v.toLocaleString("en-US") : v}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        props.children
      )}
    </figure>
  );
}

// ---------------------------------------------------------------- report sections and contents
export type SectionState = "ok" | "warning" | "failed" | "not recorded";

export const STATE_COLOR: Record<SectionState, string> = {
  ok: "var(--status-ok)",
  warning: "var(--status-warn)",
  failed: "var(--status-fail)",
  "not recorded": "var(--line)",
};

export interface TocItem {
  n: number;
  id: string;
  title: string;
  state: SectionState;
}

export function StateChip({ state }: { state: SectionState }) {
  const tone: Tone = state === "ok" ? "ok" : state === "warning" ? "warn" : state === "failed" ? "fail" : "none";
  return <span className={`chip s-${tone}`}>{state}</span>;
}

export function Section(props: {
  n: number;
  id: string;
  title: string;
  state: SectionState;
  children: ReactNode;
  note?: ReactNode;
  right?: ReactNode;
}) {
  return (
    <section className="panel report-section" id={props.id}>
      <h3>
        <span>
          {props.n} · {props.title}
        </span>
        <StateChip state={props.state} />
        {props.right && <span className="right">{props.right}</span>}
      </h3>
      {props.note && <p className="note" style={{ marginTop: -4, marginBottom: 10 }}>{props.note}</p>}
      {props.children}
    </section>
  );
}

/** Sticky contents: one line per section with its state dot; highlights the section in view. */
export function Toc({ items }: { items: TocItem[] }) {
  const [active, setActive] = useState<string | null>(null);
  useEffect(() => {
    const els = items.map((i) => document.getElementById(i.id)).filter((e): e is HTMLElement => !!e);
    if (!els.length || typeof IntersectionObserver === "undefined") return;
    const io = new IntersectionObserver(
      (entries) => {
        const seen = entries.filter((e) => e.isIntersecting).sort((a, b) => a.boundingClientRect.top - b.boundingClientRect.top);
        if (seen[0]) setActive(seen[0].target.id);
      },
      { rootMargin: "0px 0px -70% 0px" },
    );
    els.forEach((e) => io.observe(e));
    return () => io.disconnect();
  }, [items]);
  return (
    <nav className="toc panel" aria-label="Report sections">
      {items.map((s) => (
        <a
          key={s.id}
          href={`#${s.id}`}
          className={active === s.id ? "on" : undefined}
          onClick={(e) => {
            e.preventDefault();
            document.getElementById(s.id)?.scrollIntoView({ behavior: "smooth" });
          }}
        >
          <span>
            {s.n} · {s.title}
          </span>
          <Dot color={STATE_COLOR[s.state]} title={s.state} />
        </a>
      ))}
      <div className="legend-mini">
        {(Object.keys(STATE_COLOR) as SectionState[]).map((s) => (
          <span key={s}>
            <Dot color={STATE_COLOR[s]} /> {s}
          </span>
        ))}
      </div>
    </nav>
  );
}

// ---------------------------------------------------------------- empty, not recorded, loading
export function Empty({ children }: { children?: ReactNode }) {
  return <p className="empty">{children ?? "Nothing here."}</p>;
}

export function NotRecorded({ what }: { what?: ReactNode }) {
  return <span className="not-recorded">{what ?? "not recorded"}</span>;
}

export function ErrorBox({ error }: { error: Error }) {
  const code = (error as { code?: string }).code;
  return (
    <div className="callout fail" role="alert">
      <strong>{code ? `${code}: ` : ""}</strong>
      {error.message}
    </div>
  );
}

/** Render `children(data)` once loaded; loading and errors look the same everywhere. */
export function Load<T>({ state, children }: { state: Loaded<T>; children: (data: T) => ReactNode }) {
  if (state.error) return <ErrorBox error={state.error} />;
  if (state.loading || state.data === null) return <p className="muted">Loading…</p>;
  return <>{children(state.data)}</>;
}

export function Crumbs({ trail }: { trail: { label: ReactNode; to?: string }[] }) {
  return (
    <nav className="crumbs" aria-label="Breadcrumbs">
      {trail.map((t, i) => (
        <span key={i} className="row" style={{ gap: 8 }}>
          {i > 0 && <span className="sep">/</span>}
          {t.to ? <Link to={t.to}>{t.label}</Link> : <span>{t.label}</span>}
        </span>
      ))}
    </nav>
  );
}

export function KV({ items }: { items: [ReactNode, ReactNode][] }) {
  return (
    <dl className="kv">
      {items.map(([k, v], i) => (
        <div key={i} style={{ display: "contents" }}>
          <dt>{k}</dt>
          <dd>{v}</dd>
        </div>
      ))}
    </dl>
  );
}
