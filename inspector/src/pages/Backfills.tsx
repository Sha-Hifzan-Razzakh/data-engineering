// Screen 8: Backfills (ctl.backfill) with a progress bar each, and one backfill's page: an interval grid (one cell per
// interval, coloured by status, with a glyph) and the interval table. The picked interval lives in the URL.
import { Link, useNavigate, useParams, useSearchParams } from "react-router-dom";

import { api, useLoad } from "../api";
import { IntervalGrid, ProgressBar, statusLegend } from "../components/charts";
import { DataTable } from "../components/DataTable";
import { dayOf, fmtDate, fmtDuration, fmtInt, fmtTime, rcText } from "../components/format";
import { Crumbs, Empty, KV, Legend, Load, RcChip, StatusChip, Tile } from "../components/ui";
import type { Backfill, BackfillDetail, BackfillInterval, IntervalStatus } from "../types";

const ORDER: IntervalStatus[] = ["succeeded", "no_new_data", "failed", "running", "pending"];

function progress(b: Backfill) {
  const done = b.counts.succeeded + b.counts.no_new_data;
  return (
    <span className="row" style={{ gap: 8, flexWrap: "nowrap" }}>
      <ProgressBar counts={b.counts} order={ORDER} total={b.intervals_total} />
      <span className="nowrap muted" style={{ fontSize: 12 }}>{done}/{b.intervals_total}</span>
    </span>
  );
}

function intervalLabel(iv: BackfillInterval, weekly: boolean): string {
  return weekly ? fmtDate(iv.interval_start) : fmtDate(iv.interval_start).split(" ")[0];
}

export function BackfillList() {
  const navigate = useNavigate();
  const data = useLoad(() => api.backfills(), []);
  return (
    <>
      <h2>Backfills</h2>
      <p className="lede">
        Every backfill in <code>ctl.backfill</code>: a DAG re-run over a date range, one interval per scheduled slot, a few at a time.
        Done counts <em>succeeded</em> and <em>no new data</em>. Click a backfill for its intervals.
      </p>
      <div className="panel">
        <Load state={data}>
          {(d) => (
            <>
              <DataTable<Backfill>
                rows={d.items}
                rowKey={(b) => b.backfill_id}
                onRowClick={(b) => navigate(`/backfills/${b.backfill_id}`)}
                empty="No backfills (or ctl.backfill does not exist yet)."
                columns={[
                  { key: "id", label: "Backfill", sort: (b) => b.backfill_id, render: (b) => <><Link to={`/backfills/${b.backfill_id}`} onClick={(e) => e.stopPropagation()}>#{b.backfill_id}</Link><span className="cell-sub"><code>{b.dag_id}</code></span></> },
                  { key: "range", label: "Range", render: (b) => <><span className="nowrap">{fmtDate(b.from_date, true)} → {fmtDate(b.to_date, true)}</span><span className="cell-sub">{b.intervals_total} intervals{b.notes ? ` · ${b.notes}` : ""}</span></> },
                  { key: "status", label: "Status", render: (b) => <StatusChip status={b.status} /> },
                  { key: "progress", label: "Progress", render: progress },
                  { key: "counts", label: "Failed · running · pending", render: (b) => (
                    <span style={{ fontSize: 13 }}>
                      <span className={b.counts.failed ? "s-fail" : "muted"}>{b.counts.failed} failed</span> ·{" "}
                      <span className={b.counts.running ? "s-run" : "muted"}>{b.counts.running} running</span> ·{" "}
                      <span className="muted">{b.counts.pending} pending</span>
                    </span>
                  ) },
                  { key: "requested", label: "Requested", render: (b) => <>{fmtTime(b.requested_at, { seconds: false })}<span className="cell-sub">by {b.requested_by}</span></> },
                  { key: "ran", label: "Ran", render: (b) => (
                    <>{b.started_at ? fmtTime(b.started_at, { seconds: false }) : <span className="muted">not started</span>}
                      <span className="cell-sub">{b.finished_at ? `finished ${fmtTime(b.finished_at, { seconds: false })}` : b.started_at ? "not finished" : ""}</span></>
                  ) },
                  { key: "dup", label: "Duplicate keys", align: "right", render: (b) => (b.duplicate_keys == null ? <span className="muted" title="verified when the backfill finishes">not checked</span> : b.duplicate_keys ? <span className="s-fail">{fmtInt(b.duplicate_keys)}</span> : "0") },
                ]}
              />
              <Legend items={statusLegend(ORDER)} />
            </>
          )}
        </Load>
      </div>
    </>
  );
}

function Detail({ b }: { b: BackfillDetail }) {
  const [params, setParams] = useSearchParams();
  const picked = params.get("iv");
  const weekly = b.intervals.length > 1 && Date.parse(b.intervals[1].interval_start) - Date.parse(b.intervals[0].interval_start) > 2 * 86400_000;
  const dags = useLoad(() => api.schedules(), []);
  const pipeline = dags.data?.items.find((d) => d.dag_id === b.dag_id)?.pipelines[0];
  const sel = b.intervals.find((i) => i.interval_start === picked) ?? null;
  const durations = b.intervals.map((i) => i.duration_ms).filter((x): x is number => x != null);
  const errors = b.intervals.filter((i) => i.error);
  return (
    <>
      <div className="tiles">
        <Tile label="Done" value={`${b.intervals_succeeded} / ${b.intervals_total}`} sub={`${b.counts.succeeded} succeeded · ${b.counts.no_new_data} no new data`} tone="ok" />
        <Tile label="Failed" value={fmtInt(b.counts.failed)} tone={b.counts.failed ? "fail" : undefined} sub="retry with engine backfill run" />
        <Tile label="Running · pending" value={`${b.counts.running} · ${b.counts.pending}`} tone={b.counts.running ? "run" : undefined} />
        <Tile label="Interval time" value={durations.length ? fmtDuration(durations.reduce((a, c) => a + c, 0) / durations.length) : "–"} sub="average, finished intervals" />
        <Tile label="Duplicate keys" value={b.duplicate_keys == null ? "–" : fmtInt(b.duplicate_keys)} tone={b.duplicate_keys ? "fail" : undefined} sub={b.duplicate_keys == null ? "checked when it finishes" : "natural keys seen twice"} />
      </div>
      <div className="panel">
        <KV items={[
          ["DAG", <Link to={`/schedules#${b.dag_id}`}><code>{b.dag_id}</code></Link>],
          ["Pipeline", pipeline ? <Link to={`/pipelines/${pipeline}`}><code>{pipeline}</code></Link> : <span className="muted">–</span>],
          ["Range", `${fmtDate(b.from_date, true)} → ${fmtDate(b.to_date, true)} · ${b.intervals_total} ${weekly ? "weekly" : "daily"} intervals`],
          ["Requested", `${fmtTime(b.requested_at)} by ${b.requested_by}`],
          ["Settings", `${b.timezone ?? "–"} · up to ${b.max_parallel ?? "–"} intervals at a time`],
          ...(b.notes ? [["Notes", b.notes] as [string, string]] : []),
          ["Ran", `${b.started_at ? fmtTime(b.started_at) : "not started"} → ${b.finished_at ? fmtTime(b.finished_at) : "not finished"}`],
          ["Interval runs", pipeline && b.started_at ? <Link to={`/runs?pipeline_id=${pipeline}&date_from=${dayOf(b.started_at)}${b.finished_at ? `&date_to=${dayOf(b.finished_at)}` : ""}`}>runs of {pipeline} in that period →</Link> : <span className="muted">–</span>],
        ]} />
      </div>
      <figure className="panel chart">
        <div className="chart-head">
          <figcaption>
            <strong>Intervals</strong>
            <span className="muted">One cell per interval in date order, coloured by status (✓ succeeded, ∅ no new data, ✕ failed, … running, · pending). Click a cell for its row.</span>
          </figcaption>
        </div>
        <Legend items={statusLegend(ORDER)} />
        <IntervalGrid
          picked={picked}
          onPick={(k) => {
            const next = new URLSearchParams(params);
            if (k === picked) next.delete("iv");
            else next.set("iv", k);
            setParams(next, { replace: true });
          }}
          cells={b.intervals.map((i) => ({
            key: i.interval_start,
            label: intervalLabel(i, weekly),
            status: i.status,
            title: `${fmtTime(i.interval_start, { seconds: false })} → ${fmtTime(i.interval_end, { seconds: false })}: ${i.status.replace(/_/g, " ")}${i.attempts > 1 ? `, ${i.attempts} attempts` : ""}${i.error ? ` · ${i.error}` : ""}`,
          }))}
        />
        {sel && (
          <div className="callout info" style={{ marginTop: 10, marginBottom: 0 }}>
            <strong>{fmtTime(sel.interval_start, { seconds: false })} → {fmtTime(sel.interval_end, { seconds: false })}</strong>: <StatusChip status={sel.status} />{" "}
            {rcText(sel.return_code)} · {sel.attempts} attempt{sel.attempts === 1 ? "" : "s"} · {fmtDuration(sel.duration_ms)}
            {sel.error && <div className="error" style={{ marginTop: 4 }}>{sel.error}</div>}
          </div>
        )}
      </figure>
      {errors.length > 0 && (
        <div className="callout fail">
          <strong>{errors.length} interval{errors.length === 1 ? "" : "s"} failed.</strong> {errors[0].error}
        </div>
      )}
      <div className="panel">
        <DataTable<BackfillInterval>
          rows={b.intervals}
          rowKey={(i) => i.interval_start}
          urlKey="ivt"
          pageSize={31}
          rowClass={(i) => (i.interval_start === picked ? "sel" : undefined)}
          onRowClick={(i) => setParams((p) => { const n = new URLSearchParams(p); n.set("iv", i.interval_start); return n; }, { replace: true })}
          columns={[
            { key: "start", label: "Interval", nowrap: true, sort: (i) => i.interval_start, render: (i) => <>{fmtTime(i.interval_start, { seconds: false })} → {fmtTime(i.interval_end, { seconds: false })}</> },
            { key: "status", label: "Status", nowrap: true, sort: (i) => ORDER.indexOf(i.status), render: (i) => <><StatusChip status={i.status} /> <RcChip rc={i.return_code} /></> },
            { key: "attempts", label: "Attempts", align: "right", sort: (i) => i.attempts, render: (i) => i.attempts },
            { key: "ran", label: "Ran", nowrap: true, sort: (i) => i.started_at ?? "", render: (i) => (i.started_at ? <>{fmtTime(i.started_at)}<span className="cell-sub">{i.finished_at ? `→ ${fmtTime(i.finished_at)}` : "running"}</span></> : <span className="muted">not started</span>) },
            { key: "dur", label: "Took", align: "right", sort: (i) => i.duration_ms, render: (i) => fmtDuration(i.duration_ms) },
            { key: "error", label: "Error", render: (i) => (i.error ? <span className="error wrap-any" style={{ fontSize: 12.5 }}>{i.error}</span> : <span className="muted">–</span>) },
          ]}
        />
      </div>
    </>
  );
}

export function BackfillPage() {
  const { id = "" } = useParams();
  const data = useLoad(() => api.backfill(id), [id]);
  return (
    <>
      <Crumbs trail={[{ label: "Backfills", to: "/backfills" }, { label: `#${id}` }]} />
      <div className="page-head">
        <div>
          <h2>Backfill #{id}{data.data && <span className="muted" style={{ fontWeight: 400 }}> · {data.data.dag_id}</span>}</h2>
          <p className="lede">Each interval of the range, how it ended and how long it took.</p>
        </div>
        {data.data && <div className="right"><StatusChip status={data.data.status} /></div>}
      </div>
      <Load state={data}>{(b) => (b.intervals.length ? <Detail b={b} /> : <Empty>This backfill has no intervals yet.</Empty>)}</Load>
    </>
  );
}
