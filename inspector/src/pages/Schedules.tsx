// Screen 9: Schedules - the Airflow DAGs from airflow/config/dags/*.yaml: schedule, timezone, tasks in dependency order
// and the pipelines each DAG runs. #/schedules#<dag_id> scrolls to that DAG.
import { useEffect } from "react";
import { Link, useLocation } from "react-router-dom";

import { api, useLoad } from "../api";
import { Badge, Empty, Load } from "../components/ui";
import type { Schedule, ScheduleTask } from "../types";

const DAYS = ["Sundays", "Mondays", "Tuesdays", "Wednesdays", "Thursdays", "Fridays", "Saturdays"];

/** Common 5-field crons in words ("0 3 * * 1" -> "Mondays at 03:00"); anything else is shown as is. */
export function cronText(cron: string | null): string {
  if (!cron) return "no cron: triggered by assets or by hand";
  const f = cron.trim().split(/\s+/);
  if (f.length !== 5 || !/^\d+$/.test(f[0]) || !/^\d+$/.test(f[1]) || f[2] !== "*" || f[3] !== "*") return cron;
  const at = `${f[1].padStart(2, "0")}:${f[0].padStart(2, "0")}`;
  if (f[4] === "*") return `daily at ${at}`;
  if (f[4] === "1-5") return `weekdays (Mon–Fri) at ${at}`;
  if (/^\d$/.test(f[4])) return `${DAYS[Number(f[4]) % 7]} at ${at}`;
  return cron;
}

/** Tasks grouped by dependency depth: level 0 has no upstream, level n waits for level n-1. */
function levels(tasks: ScheduleTask[]): ScheduleTask[][] {
  const depth = new Map<string, number>();
  const find = (t: ScheduleTask, seen = new Set<string>()): number => {
    if (depth.has(t.task_id)) return depth.get(t.task_id) as number;
    if (seen.has(t.task_id)) return 0;
    seen.add(t.task_id);
    const d = t.depends_on.length ? 1 + Math.max(...t.depends_on.map((u) => {
      const up = tasks.find((x) => x.task_id === u);
      return up ? find(up, seen) : 0;
    })) : 0;
    depth.set(t.task_id, d);
    return d;
  };
  tasks.forEach((t) => find(t));
  const out: ScheduleTask[][] = [];
  tasks.forEach((t) => (out[depth.get(t.task_id) ?? 0] ??= []).push(t));
  return out.filter(Boolean);
}

function Dag({ s }: { s: Schedule }) {
  const lv = levels(s.tasks);
  return (
    <section className="panel report-section" id={s.dag_id}>
      <h3>
        <code style={{ fontSize: 15 }}>{s.dag_id}</code>
        {(s.tags ?? []).map((t) => <Badge key={t}>{t}</Badge>)}
      </h3>
      <div className="grid2" style={{ gridTemplateColumns: "minmax(0, 1fr) minmax(0, 1.4fr)" }}>
        <dl className="kv">
          <dt>What</dt><dd>{s.description ?? "–"}</dd>
          <dt>Schedule</dt>
          <dd>
            {s.schedule ? <><code>{s.schedule}</code> <span className="muted">· {cronText(s.schedule)}</span></> : s.schedule_assets?.length ? (
              <>when these assets update: {s.schedule_assets.map((a) => <code key={a} style={{ marginRight: 6 }}>{a}</code>)}</>
            ) : <span className="muted">{cronText(null)}</span>}
          </dd>
          <dt>Timezone</dt><dd>{s.timezone ?? <span className="muted">–</span>}</dd>
          <dt>Pipelines</dt>
          <dd>{s.pipelines.length ? s.pipelines.map((p) => <Link key={p} to={`/pipelines/${p}`} style={{ marginRight: 8 }}><code>{p}</code></Link>) : <span className="muted">none in PIPELINE_DAGS</span>}</dd>
        </dl>
        <div>
          <div className="muted" style={{ fontSize: 12, marginBottom: 6 }}>Tasks, in dependency order</div>
          <div className="row" style={{ alignItems: "stretch", gap: 0 }}>
            {lv.map((group, i) => (
              <div key={i} className="row" style={{ gap: 0, flexWrap: "nowrap", alignItems: "center" }}>
                {i > 0 && <span className="muted" style={{ padding: "0 8px" }}>→</span>}
                <div style={{ display: "grid", gap: 4 }}>
                  {group.map((t) => (
                    <div key={t.task_id} className="flow-node" style={{ minWidth: 0 }} title={t.depends_on.length ? `after ${t.depends_on.join(", ")}` : "first task"}>
                      <div style={{ fontWeight: 600, fontSize: 13 }}>{t.task_id}</div>
                      <div className="mono muted" style={{ fontSize: 11 }}>{t.callable}</div>
                    </div>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

export default function Schedules() {
  const data = useLoad(() => api.schedules(), []);
  const { hash } = useLocation();
  useEffect(() => {
    if (hash && data.data) document.getElementById(hash.slice(1))?.scrollIntoView();
  }, [hash, data.data]);
  return (
    <>
      <h2>Schedules</h2>
      <p className="lede">
        The Airflow DAGs in <code>airflow/config/dags/</code>: when each runs, its tasks in order and the pipelines it runs
        (<code>PIPELINE_DAGS</code>). Times are in each DAG's timezone.
      </p>
      <Load state={data}>
        {(d) => (d.items.length ? <>{d.items.map((s) => <Dag key={s.dag_id} s={s} />)}</> : <Empty>No DAG configs found.</Empty>)}
      </Load>
    </>
  );
}
