// Screen 1: Overview - what needs attention across every E1 pipeline over 1, 7 or 30 days (the period lives in the URL).
import { Link, useNavigate, useSearchParams } from "react-router-dom";

import { api, useLoad } from "../api";
import { BandBar, Lines, SERIES, StackedBars, statusLegend } from "../components/charts";
import { DataTable } from "../components/DataTable";
import { fmtAge, fmtCompact, fmtDay, fmtInt, fmtNum, fmtTime, metricText, rcText, stepMessage } from "../components/format";
import { ChartFrame, Empty, Load, RcChip, StatusChip, Tile } from "../components/ui";
import type { Overview as OverviewData } from "../types";

const RUN_KEYS = ["succeeded", "failed", "skipped"];
const PERIODS = [1, 7, 30];

export function since(o: OverviewData): string {
  return o.series[0]?.day ?? o.generated_at.slice(0, 10);
}

function Body({ o }: { o: OverviewData }) {
  const navigate = useNavigate();
  const t = o.tiles;
  const from = since(o);
  const runsLink = (extra: string) => `/runs?date_from=${from}${extra}`;
  const s = o.series;
  return (
    <>
      <div className="tiles">
        <Tile label="Runs" value={fmtInt(t.runs)} to={runsLink("")}
          sub={`${t.succeeded} succeeded · ${t.skipped} skipped`} />
        <Tile label="Failed runs" value={fmtInt(t.failed)} tone={t.failed ? "fail" : undefined} to={runsLink("&status=failed")}
          sub="return code 3 or 4" />
        <Tile label="Running now" value={fmtInt(t.running)} tone={t.running ? "run" : undefined} to="/runs?status=running" sub="started, not closed" />
        <Tile label="Rows read" value={fmtCompact(t.rows_read)} title={fmtInt(t.rows_read)} sub="from sources" />
        <Tile label="Rows written" value={fmtCompact(t.rows_written)} title={fmtInt(t.rows_written)} sub="as each run counts them" />
        <Tile label="Rows quarantined" value={fmtInt(t.rows_quarantined)} tone={t.rows_quarantined ? "warn" : undefined}
          sub={`${t.rows_read ? ((t.rows_quarantined / t.rows_read) * 100).toFixed(3) : "–"}% of rows read`} />
        <Tile label="Open quarantine" value={fmtInt(t.open_quarantine)} tone={t.open_quarantine ? "warn" : undefined} to="/quarantine"
          sub="rows waiting, all time" />
        <Tile label="Observation breaches" value={fmtInt(t.breaches)} tone={t.breaches ? "warn" : undefined} to={runsLink("&has_breach=true")}
          sub="value outside its band" />
        <Tile label="Stale entities" value={fmtInt(t.stale_entities)} tone={t.stale_entities ? "warn" : undefined}
          sub="watermark older than freshness_max" />
        <Tile label="Pipelines" value={`${t.enabled_pipelines} / ${t.pipelines}`} to="/pipelines" sub="enabled / registered" />
      </div>

      <div className="grid2">
        <ChartFrame title="Runs by status, per day"
          encodes="Each bar is one day; its height is the number of runs that started that day, split by how they ended (running runs are left out)."
          legend={statusLegend(RUN_KEYS)}
          table={{ columns: ["day", ...RUN_KEYS], rows: s.map((d) => [d.day, d.succeeded, d.failed, d.skipped]) }}>
          <StackedBars days={s.map((d) => ({ day: d.day, counts: { succeeded: d.succeeded, failed: d.failed, skipped: d.skipped } }))}
            keys={RUN_KEYS} fmt={(v) => fmtInt(v)} label={fmtDay} />
        </ChartFrame>
        <ChartFrame title="Rows written and quarantined, per day"
          encodes="Two lines on two separate scales (top: rows written; bottom: rows quarantined), summed over the runs that started that day."
          legend={[{ label: "rows written", color: SERIES[0] }, { label: "rows quarantined", color: SERIES[1] }]}
          table={{ columns: ["day", "rows written", "rows quarantined"], rows: s.map((d) => [d.day, d.rows_written, d.rows_quarantined]) }}>
          <Lines x={s.map((d) => d.day)} series={[{ label: "rows written", values: s.map((d) => d.rows_written), color: SERIES[0] }]} height={92} label={fmtDay} />
          <Lines x={s.map((d) => d.day)} series={[{ label: "rows quarantined", values: s.map((d) => d.rows_quarantined), color: SERIES[1] }]} height={70} fmt={fmtInt} label={fmtDay} />
        </ChartFrame>
      </div>

      <h3 style={{ margin: "18px 0 8px" }}>Needs attention</h3>
      <div className="panel">
        <div className="panel-title">Failing runs <span className="muted" style={{ fontWeight: 400 }}>· {o.failing.length} in the period, newest first</span></div>
        <DataTable
          rows={o.failing}
          rowKey={(r) => r.run_id}
          onRowClick={(r) => navigate(`/runs/${r.run_id}`)}
          empty="No failed runs in this period."
          columns={[
            { key: "run", label: "Run", render: (r) => <Link to={`/runs/${r.run_id}`} onClick={(e) => e.stopPropagation()}>#{r.run_id}</Link>, nowrap: true },
            { key: "started_at", label: "Started", render: (r) => fmtTime(r.started_at), nowrap: true },
            { key: "pipeline_id", label: "Pipeline", render: (r) => <code>{r.pipeline_id}</code> },
            { key: "rc", label: "Code", render: (r) => <span title={rcText(r.return_code)}><RcChip rc={r.return_code} /></span> },
            { key: "where", label: "Failed at", render: (r) => <>{r.failed_step ?? "–"}{r.entity && <span className="cell-sub">{r.entity}</span>}</>, nowrap: true },
            { key: "message", label: "Message", render: (r) => <span className="wrap-any" style={{ fontSize: 12.5 }}>{stepMessage(r.message)}</span> },
          ]}
        />
      </div>
      <div className="grid2">
        <div className="panel">
          <div className="panel-title">Observation breaches <span className="muted" style={{ fontWeight: 400 }}>· {o.breaches.length}</span></div>
          <DataTable
            rows={o.breaches}
            rowKey={(b) => `${b.run_id}-${b.entity}-${b.metric}`}
            onRowClick={(b) => navigate(`/runs/${b.run_id}#observations`)}
            pageSize={8}
            urlKey="br"
            empty="No breaches in this period."
            columns={[
              { key: "run", label: "Run", render: (b) => <>#{b.run_id}<span className="cell-sub">{fmtTime(b.observed_at, { seconds: false })}</span></>, nowrap: true },
              { key: "what", label: "Entity · metric", render: (b) => <>{b.entity}<span className="cell-sub">{metricText(b.metric)}</span></> },
              { key: "value", label: "Value vs expected", render: (b) => (
                <>
                  <BandBar value={b.value} low={b.expected_low} high={b.expected_high} breached width={130} />
                  <span className="cell-sub">{fmtNum(b.value)} · expected {fmtNum(b.expected_low)}–{fmtNum(b.expected_high)}</span>
                </>
              ) },
            ]}
          />
        </div>
        <div className="panel">
          <div className="panel-title">Freshness <span className="muted" style={{ fontWeight: 400 }}>· watermark age against the pipeline's freshness_max</span></div>
          <DataTable
            rows={o.freshness}
            rowKey={(f) => `${f.pipeline_id}-${f.entity}`}
            onRowClick={(f) => navigate(`/pipelines/${f.pipeline_id}/entities/${f.entity}`)}
            defaultSort={{ key: "age", desc: true }}
            empty="No entity has a watermark."
            columns={[
              { key: "entity", label: "Entity", render: (f) => <>{f.entity}<span className="cell-sub">{f.pipeline_id}</span></>, sort: (f) => f.entity },
              { key: "age", label: "Age", align: "right", render: (f) => fmtAge(f.age_minutes), sort: (f) => f.age_minutes },
              { key: "max", label: "Max", align: "right", render: (f) => (f.freshness_max_minutes == null ? "not set" : fmtAge(f.freshness_max_minutes)) },
              { key: "updated", label: "Watermark moved", render: (f) => fmtTime(f.updated_at), nowrap: true },
              { key: "state", label: "", render: (f) => (f.stale == null ? <span className="muted">not judged</span> : <StatusChip status={f.stale ? "stale" : "fresh"} />) },
            ]}
          />
          {!o.freshness.length && <Empty />}
        </div>
      </div>
    </>
  );
}

export default function Overview() {
  const [params, setParams] = useSearchParams();
  const days = PERIODS.includes(Number(params.get("days"))) ? Number(params.get("days")) : 7;
  const data = useLoad(() => api.overview(days), [days]);
  return (
    <>
      <div className="page-head">
        <div>
          <h2>Overview</h2>
          <p className="lede">
            Every E1 pipeline at a glance: runs and how they ended, rows moved, failures, breached observations and stale
            watermarks. Counts cover runs that started in the period.
            {data.data && <> Generated {fmtTime(data.data.generated_at)}.</>}
          </p>
        </div>
        <div className="right">
          <div className="tabs" role="tablist" aria-label="Period" style={{ marginBottom: 10 }}>
            {PERIODS.map((d) => (
              <button key={d} className={d === days ? "on" : ""} onClick={() => setParams(d === 7 ? {} : { days: String(d) })}>
                {d === 1 ? "Today" : `${d} days`}
              </button>
            ))}
          </div>
        </div>
      </div>
      <Load state={data}>{(o) => <Body o={o} />}</Load>
    </>
  );
}
