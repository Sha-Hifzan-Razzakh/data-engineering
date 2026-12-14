// Hand-written SVG / HTML charts (no chart library). Colours come from CSS tokens; status colours only encode
// statuses and always come with a second cue (fixed order, a label, a glyph or a tooltip). One y-axis per chart.
import { useState, type ReactNode } from "react";

import { fmtCompact, fmtDuration, fmtNum } from "./format";
import { statusColor, TONE_COLOR, type LegendItem } from "./ui";

export const SERIES = ["var(--series-1)", "var(--series-2)", "var(--series-3)", "var(--series-4)", "var(--series-5)"];

export function statusLegend(keys: string[]): LegendItem[] {
  return keys.map((k) => ({ label: k.replace(/_/g, " "), color: statusColor(k) }));
}

/** Round a maximum up to a readable axis top (1, 2, 2.5, 5 x 10^n). */
export function niceMax(v: number): number {
  if (v <= 0) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 2, 2.5, 5, 10]) if (v <= m * p) return m * p;
  return 10 * p;
}

function Tip({ x, w, children }: { x: number; w: number; children: ReactNode }) {
  const left = (x / w) * 100;
  return (
    <div
      role="tooltip"
      style={{
        position: "absolute",
        top: 0,
        left: `${left}%`,
        transform: `translateX(${left > 70 ? "-100%" : left < 15 ? "0" : "-50%"})`,
        background: "var(--panel)",
        border: "1px solid var(--line)",
        borderRadius: 6,
        padding: "4px 8px",
        fontSize: 12,
        pointerEvents: "none",
        whiteSpace: "nowrap",
        boxShadow: "0 4px 14px rgba(0,0,0,.12)",
        zIndex: 3,
      }}
    >
      {children}
    </div>
  );
}

function YAxis({ max, w, pad, h, top, fmt }: { max: number; w: number; pad: number; h: number; top: number; fmt: (v: number) => string }) {
  return (
    <>
      {[0, 0.5, 1].map((f) => {
        const y = h - f * (h - top);
        return (
          <g key={f}>
            <line x1={pad} x2={w - 8} y1={y} y2={y} className={f ? "grid" : undefined} stroke={f ? undefined : "var(--line)"} />
            <text x={pad - 6} y={y + 3} textAnchor="end" className="axis">{fmt(max * f)}</text>
          </g>
        );
      })}
    </>
  );
}

function labelEvery(n: number): number {
  return n <= 10 ? 1 : n <= 16 ? 2 : n <= 31 ? 4 : Math.ceil(n / 8);
}

/** One stacked bar per day; segments in a fixed order (first key at the bottom), 2 px gaps between segments. */
export function StackedBars({ days, keys, colors, label = (d) => d.slice(5), fmt = fmtCompact, height = 190 }: {
  days: { day: string; counts: Record<string, number> }[];
  keys: string[];
  colors?: Record<string, string>;
  label?: (day: string) => string;
  fmt?: (v: number) => string;
  height?: number;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const w = 640, h = height, pad = 40, topPad = 16;
  const totals = days.map((d) => keys.reduce((s, k) => s + (d.counts[k] ?? 0), 0));
  const top = niceMax(Math.max(1, ...totals));
  const max = top % 2 && Number.isInteger(top) ? top + 1 : top; // counts: keep the middle tick a whole number
  const slot = (w - pad - 8) / Math.max(1, days.length);
  const bw = Math.max(3, Math.min(34, slot - 4));
  const every = labelEvery(days.length);
  const color = (k: string) => colors?.[k] ?? statusColor(k);
  return (
    <div style={{ position: "relative" }} onMouseLeave={() => setHover(null)}>
      <svg viewBox={`0 0 ${w} ${h + 18}`} className="svg-chart" role="img" aria-label={`Stacked bars per day: ${keys.join(", ")}`}>
        <YAxis max={max} w={w} pad={pad} h={h} top={topPad} fmt={fmt} />
        {days.map((d, i) => {
          let y = h;
          const x = pad + i * slot + (slot - bw) / 2;
          const shown = keys.filter((k) => (d.counts[k] ?? 0) > 0);
          return (
            <g key={d.day}>
              {shown.map((k, si) => {
                const v = d.counts[k] ?? 0;
                const bh = Math.max(1, (v / max) * (h - topPad));
                y -= bh;
                const gap = si < shown.length - 1 ? 2 : 0; // surface gap above every segment but the top one
                return (
                  <rect key={k} x={x} y={y + gap} width={bw} height={Math.max(1, bh - gap)} fill={color(k)}
                    rx={si === shown.length - 1 ? 2 : 0} opacity={hover === null || hover === i ? 1 : 0.55} />
                );
              })}
              {i % every === 0 && (
                <text x={x + bw / 2} y={h + 13} textAnchor="middle" className="axis">{label(d.day)}</text>
              )}
              <rect x={pad + i * slot} y={0} width={slot} height={h} fill="transparent" onMouseEnter={() => setHover(i)}>
                <title>{`${d.day}: ${keys.map((k) => `${k.replace(/_/g, " ")} ${d.counts[k] ?? 0}`).join(", ")}`}</title>
              </rect>
            </g>
          );
        })}
      </svg>
      {hover !== null && days[hover] && (
        <Tip x={pad + hover * slot + slot / 2} w={w}>
          <strong>{days[hover].day}</strong> · {totals[hover]} total
          {keys.map((k) => (
            <div key={k}>
              <span className="swatch" style={{ background: color(k) }} />
              {k.replace(/_/g, " ")}: {days[hover].counts[k] ?? 0}
            </div>
          ))}
        </Tip>
      )}
    </div>
  );
}

/** One or more lines on ONE shared scale (never two y-axes: different measures get separate charts). */
export function Lines({ x, series, label = (d) => d.slice(5), fmt = fmtCompact, height = 170 }: {
  x: string[];
  series: { label: string; values: (number | null)[]; color?: string }[];
  label?: (x: string) => string;
  fmt?: (v: number) => string;
  height?: number;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const w = 640, h = height, pad = 44, top = 14;
  const max = niceMax(Math.max(1e-9, ...series.flatMap((s) => s.values.filter((v): v is number => v != null))));
  const px = (i: number) => pad + 6 + (x.length <= 1 ? (w - pad - 20) / 2 : (i * (w - pad - 20)) / (x.length - 1));
  const py = (v: number) => h - (v / max) * (h - top);
  const every = labelEvery(x.length);
  const col = (si: number) => series[si].color ?? SERIES[si % SERIES.length];
  return (
    <div style={{ position: "relative" }} onMouseLeave={() => setHover(null)}>
      <svg viewBox={`0 0 ${w} ${h + 18}`} className="svg-chart" role="img" aria-label={series.map((s) => s.label).join(", ")}>
        <YAxis max={max} w={w} pad={pad} h={h} top={top} fmt={fmt} />
        {hover !== null && <line x1={px(hover)} x2={px(hover)} y1={top - 6} y2={h} stroke="var(--muted)" strokeDasharray="2 2" />}
        {series.map((s, si) => {
          const segs: string[][] = [[]];
          s.values.forEach((v, i) => (v == null ? segs.push([]) : segs[segs.length - 1].push(`${px(i)},${py(v)}`)));
          return (
            <g key={s.label}>
              {segs.filter((g) => g.length > 1).map((g, gi) => (
                <polyline key={gi} points={g.join(" ")} fill="none" stroke={col(si)} strokeWidth={2} strokeLinejoin="round" />
              ))}
              {s.values.map((v, i) => v != null && (hover === i || x.length <= 14) && (
                <circle key={i} cx={px(i)} cy={py(v)} r={hover === i ? 4.5 : 3} fill={col(si)} stroke="var(--panel)" strokeWidth={1.5} />
              ))}
            </g>
          );
        })}
        {x.map((d, i) => i % every === 0 && (
          <text key={d + i} x={px(i)} y={h + 13} textAnchor="middle" className="axis">{label(d)}</text>
        ))}
        {x.map((d, i) => (
          <rect key={`hit${i}`} x={px(i) - (w - pad) / Math.max(2, x.length) / 2} y={0} width={(w - pad) / Math.max(2, x.length)} height={h}
            fill="transparent" onMouseEnter={() => setHover(i)}>
            <title>{`${d}: ${series.map((s) => `${s.label} ${s.values[i] ?? "–"}`).join(", ")}`}</title>
          </rect>
        ))}
      </svg>
      {hover !== null && (
        <Tip x={px(hover)} w={w}>
          <strong>{x[hover]}</strong>
          {series.map((s, si) => (
            <div key={s.label}>
              <span className="swatch" style={{ background: col(si) }} />
              {s.label}: {s.values[hover] == null ? "–" : fmtNum(s.values[hover])}
            </div>
          ))}
        </Tip>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- waterfall: one bar per step attempt, by time
export interface WaterfallBar {
  key: string;
  label: ReactNode;
  title: string;
  start: number; // epoch ms
  end: number;
  status: string;
  group?: string; // a heading row is drawn when the group changes (run attempts)
}

/** Time axis with long idle gaps (a resumed run waits minutes between attempts) cut out and marked. */
function timeScale(bars: WaterfallBar[]) {
  const spans = bars.map((b) => [b.start, Math.max(b.end, b.start)] as [number, number]).sort((x, y) => x[0] - y[0]);
  const t0 = spans[0][0];
  const t1 = Math.max(...spans.map((x) => x[1]), t0 + 1);
  const total = t1 - t0;
  const minGap = Math.max(20_000, total * 0.1);
  const busy: [number, number][] = [];
  for (const [s, e] of spans) {
    const last = busy[busy.length - 1];
    if (last && s - last[1] <= minGap) last[1] = Math.max(last[1], e);
    else busy.push([s, e]);
  }
  const gapW = 0.05;
  const gaps = busy.length - 1;
  // each busy stretch gets its share of the time plus a floor, so stretches of instant steps stay visible
  const raw = busy.reduce((n, [s, e]) => n + (e - s), 0);
  const floor = raw / (2 * busy.length) + 1;
  const busyTotal = raw + floor * busy.length;
  const width = 1 - gaps * gapW;
  const segs: { t0: number; t1: number; p0: number; p1: number; gap: boolean }[] = [];
  let p = 0;
  busy.forEach(([s, e], i) => {
    if (i > 0) {
      const prev = busy[i - 1][1];
      segs.push({ t0: prev, t1: s, p0: p, p1: p + gapW, gap: true });
      p += gapW;
    }
    const w = ((e - s + floor) / busyTotal) * width;
    segs.push({ t0: s, t1: e, p0: p, p1: p + w, gap: false });
    p += w;
  });
  const pos = (t: number) => {
    const seg = segs.find((g) => t <= g.t1) ?? segs[segs.length - 1];
    const f = seg.t1 > seg.t0 ? (Math.min(Math.max(t, seg.t0), seg.t1) - seg.t0) / (seg.t1 - seg.t0) : 0;
    return (seg.p0 + f * (seg.p1 - seg.p0)) * 100;
  };
  return { t0, t1, pos, segs };
}

export function Waterfall({ bars, onPick, picked }: { bars: WaterfallBar[]; onPick?: (key: string) => void; picked?: string | null }) {
  if (!bars.length) return null;
  const { t0, t1, pos, segs } = timeScale(bars);
  const gapTicks = segs.filter((x) => x.gap).map((g) => ({ at: ((g.p0 + g.p1) / 2) * 100, text: `⋯ ${fmtDuration(g.t1 - g.t0)} idle ⋯`, gap: true }));
  // keep labels apart: idle-gap labels win over the start and end labels when they would collide
  const ticks: { at: number; text: string; gap?: boolean }[] = [
    ...(gapTicks.some((g) => g.at < 18) ? [] : [{ at: 0, text: "start" }]),
    ...gapTicks,
    ...(gapTicks.some((g) => g.at > 82) ? [] : [{ at: 100, text: `+${fmtDuration(t1 - t0)}` }]),
  ];
  let lastGroup: string | undefined;
  return (
    <div className="wf" role="table" aria-label="Steps by time">
      <div className="muted" style={{ fontSize: 11 }}>step · entity</div>
      <div className="wf-axis" aria-hidden>
        {ticks.map((t) => (
          <span key={t.at} style={{ left: `${t.at}%`, transform: t.at === 0 ? "none" : t.at === 100 ? "translateX(-100%)" : undefined, fontStyle: t.gap ? "italic" : undefined }}>{t.text}</span>
        ))}
      </div>
      <div className="muted" style={{ fontSize: 11, textAlign: "right" }}>took</div>
      {bars.map((b) => {
        const head = b.group && b.group !== lastGroup ? b.group : null;
        lastGroup = b.group;
        const failed = b.status === "failed";
        const left = pos(b.start);
        return (
          <div key={b.key} style={{ display: "contents" }}>
            {head && <div className="wf-attempt">{head}</div>}
            <div className="wf-row" role="row" title={b.title} onClick={() => onPick?.(b.key)} style={{ cursor: onPick ? "pointer" : undefined }}>
              <div className="wf-label" style={picked === b.key ? { fontWeight: 600 } : undefined}>
                {failed && <span style={{ color: TONE_COLOR.fail }} aria-label="failed">✕ </span>}
                {b.status === "skipped" && <span className="muted" aria-label="skipped">⤼ </span>}
                {b.label}
              </div>
              <div className="wf-track">
                {segs.filter((g) => g.gap).map((g) => (
                  <span key={g.t0} className="wf-gap" style={{ left: `${g.p0 * 100}%`, width: `${(g.p1 - g.p0) * 100}%` }} />
                ))}
                <span
                  className="wf-bar"
                  style={{
                    left: `${left}%`,
                    width: `${Math.max(0, pos(b.end) - left)}%`,
                    background: statusColor(b.status),
                    outline: picked === b.key ? "2px solid var(--text)" : undefined,
                  }}
                />
              </div>
              <div className="wf-dur">{fmtDuration(b.end - b.start)}</div>
            </div>
          </div>
        );
      })}
    </div>
  );
}

// ---------------------------------------------------------------- value against its expected band
export function BandBar({ value, low, high, breached, width = 160 }: {
  value: number | null; low: number | null; high: number | null; breached: boolean; width?: number;
}) {
  if (value == null) return <span className="muted">no value</span>;
  const lo = low ?? value, hi = high ?? value;
  const min = Math.min(lo, value), max = Math.max(hi, value);
  const padv = (max - min) * 0.15 || Math.abs(max) * 0.2 || 1;
  const d0 = Math.max(0, min - padv), d1 = max + padv;
  const p = (v: number) => `${((v - d0) / (d1 - d0)) * 100}%`;
  return (
    <span className="bandbar" style={{ display: "inline-block", width }} title={`value ${fmtNum(value)} · expected ${low == null ? "–" : fmtNum(low)} to ${high == null ? "–" : fmtNum(high)}`}>
      {low != null && high != null && <span className="rng" style={{ left: p(low), width: `calc(${p(high)} - ${p(low)})`, minWidth: 2 }} />}
      <span className="val" style={{ left: p(value), background: breached ? TONE_COLOR.fail : "var(--text)" }} />
    </span>
  );
}

/** A small history line; the band (when given) is shaded, the last point is marked. */
export function Sparkline({ values, low, high, width = 140, height = 30, breachedLast }: {
  values: (number | null)[]; low?: number | null; high?: number | null; width?: number; height?: number; breachedLast?: boolean;
}) {
  const nums = values.filter((v): v is number => v != null);
  if (!nums.length) return <span className="muted">no history</span>;
  const lo = Math.min(...nums, low ?? Infinity), hi = Math.max(...nums, high ?? -Infinity);
  const span = hi - lo || Math.abs(hi) || 1;
  const y = (v: number) => height - 3 - ((v - lo) / span) * (height - 6);
  const x = (i: number) => (values.length <= 1 ? width / 2 : 3 + (i * (width - 6)) / (values.length - 1));
  const pts = values.map((v, i) => (v == null ? null : `${x(i)},${y(v)}`)).filter(Boolean).join(" ");
  const last = values.length - 1;
  return (
    <svg width={width} height={height} className="spark" role="img" aria-label={`history of ${values.length} runs`}>
      {low != null && high != null && <rect x={0} width={width} y={y(high)} height={Math.max(1, y(low) - y(high))} fill="var(--band)" />}
      <polyline points={pts} fill="none" stroke="var(--series-1)" strokeWidth={1.5} />
      {values[last] != null && (
        <circle cx={x(last)} cy={y(values[last] as number)} r={3} fill={breachedLast ? TONE_COLOR.fail : "var(--series-1)"} stroke="var(--panel)" strokeWidth={1} />
      )}
      <title>{values.map((v) => (v == null ? "–" : fmtNum(v))).join(" → ")}</title>
    </svg>
  );
}

/** Value per run against its expected band (shaded), breached points marked in the failure colour + a ring. */
export function BandLine({ points, fmt = fmtNum, height = 150 }: {
  points: { label: string; value: number | null; low: number | null; high: number | null; breached: boolean }[];
  fmt?: (v: number) => string;
  height?: number;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const w = 420, h = height, pad = 46, top = 10;
  const all = points.flatMap((p) => [p.value, p.low, p.high]).filter((v): v is number => v != null);
  const max = niceMax(Math.max(1e-9, ...all));
  const px = (i: number) => pad + 4 + (points.length <= 1 ? (w - pad - 12) / 2 : (i * (w - pad - 12)) / (points.length - 1));
  const py = (v: number) => h - (v / max) * (h - top);
  const banded = points.map((p, i) => ({ p, i })).filter(({ p }) => p.low != null && p.high != null);
  const area = banded.length > 1
    ? [...banded.map(({ p, i }) => `${px(i)},${py(p.high as number)}`), ...banded.slice().reverse().map(({ p, i }) => `${px(i)},${py(p.low as number)}`)].join(" ")
    : null;
  const line = points.map((p, i) => (p.value == null ? null : `${px(i)},${py(p.value)}`)).filter(Boolean).join(" ");
  const every = labelEvery(points.length);
  return (
    <div style={{ position: "relative" }} onMouseLeave={() => setHover(null)}>
      <svg viewBox={`0 0 ${w} ${h + 18}`} className="svg-chart" role="img" aria-label="value per run against the expected band">
        <YAxis max={max} w={w} pad={pad} h={h} top={top} fmt={fmt} />
        {area && <polygon points={area} fill="var(--band)" />}
        <polyline points={line} fill="none" stroke="var(--series-1)" strokeWidth={2} strokeLinejoin="round" />
        {points.map((p, i) => p.value != null && (p.breached || hover === i) && (
          <circle key={i} cx={px(i)} cy={py(p.value)} r={p.breached ? 4.5 : 3.5} fill={p.breached ? TONE_COLOR.fail : "var(--series-1)"} stroke="var(--panel)" strokeWidth={1.5} />
        ))}
        {points.map((p, i) => i % every === 0 && (
          <text key={`l${i}`} x={px(i)} y={h + 13} textAnchor="middle" className="axis">{p.label}</text>
        ))}
        {points.map((_, i) => (
          <rect key={`h${i}`} x={px(i) - (w - pad) / Math.max(2, points.length) / 2} y={0} width={(w - pad) / Math.max(2, points.length)} height={h}
            fill="transparent" onMouseEnter={() => setHover(i)} />
        ))}
      </svg>
      {hover !== null && points[hover] && (
        <Tip x={px(hover)} w={w}>
          <strong>{points[hover].label}</strong>: {points[hover].value == null ? "–" : fmtNum(points[hover].value)}
          <div className="muted">
            expected {points[hover].low == null ? "–" : fmtNum(points[hover].low)} to {points[hover].high == null ? "–" : fmtNum(points[hover].high)}
            {points[hover].breached ? " · breached" : ""}
          </div>
        </Tip>
      )}
    </div>
  );
}

/** Horizontal bars, one per label (rows by rule). */
export function HBars({ items, color = SERIES[0], fmt = fmtNum }: {
  items: { label: ReactNode; value: number; key: string; color?: string; sub?: ReactNode }[];
  color?: string;
  fmt?: (v: number) => string;
}) {
  const max = Math.max(1e-9, ...items.map((i) => i.value));
  return (
    <div style={{ display: "grid", gridTemplateColumns: "minmax(160px, 280px) minmax(0, 1fr) 70px", gap: "4px 10px", alignItems: "center", fontSize: 13 }}>
      {items.map((i) => (
        <div key={i.key} style={{ display: "contents" }}>
          <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{i.label}{i.sub && <span className="cell-sub">{i.sub}</span>}</span>
          <span style={{ height: 12, background: "var(--bg)", border: "1px solid var(--line)", borderRadius: 4, overflow: "hidden" }}>
            <span style={{ display: "block", height: "100%", width: `${(i.value / max) * 100}%`, background: i.color ?? color, borderRadius: "0 3px 3px 0" }} />
          </span>
          <span className="num muted">{fmt(i.value)}</span>
        </div>
      ))}
    </div>
  );
}

/** One thin bar split by status (backfill progress); order is fixed. */
export function ProgressBar({ counts, order, total }: { counts: Record<string, number>; order: string[]; total?: number }) {
  const sum = total ?? order.reduce((s, k) => s + (counts[k] ?? 0), 0);
  return (
    <span className="progress" title={order.map((k) => `${k.replace(/_/g, " ")} ${counts[k] ?? 0}`).join(" · ")}>
      {order.map((k, i) =>
        counts[k] ? (
          <span key={k} style={{ width: `${(counts[k] / Math.max(1, sum)) * 100}%`, background: k === "pending" ? "transparent" : statusColor(k), marginLeft: i ? 1 : 0 }} />
        ) : null,
      )}
    </span>
  );
}

const GLYPH: Record<string, string> = { succeeded: "✓", no_new_data: "∅", failed: "✕", running: "…", pending: "·" };

/** One cell per interval, coloured by status, with a glyph so the status never rests on colour alone. */
export function IntervalGrid({ cells, picked, onPick }: {
  cells: { key: string; label: string; status: string; title: string }[];
  picked?: string | null;
  onPick?: (key: string) => void;
}) {
  return (
    <div className="igrid" role="grid">
      {cells.map((c) => (
        <button
          key={c.key}
          className={`icell ${c.status} ${picked === c.key ? "on" : ""}`}
          style={c.status === "pending" ? undefined : { background: statusColor(c.status) }}
          title={c.title}
          onClick={() => onPick?.(c.key)}
        >
          <div style={{ fontWeight: 600 }}>{GLYPH[c.status] ?? "?"}</div>
          <div>{c.label}</div>
        </button>
      ))}
    </div>
  );
}
