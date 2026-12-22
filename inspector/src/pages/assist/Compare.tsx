// Assist screen: compare two analyses (usually one and its re-run). What changed: the answer, the status, each source
// matched by kind, name and params (without the moving since/until window), its as-of stamps, and its rows - added,
// removed and changed cells highlighted (the API caps each list at 200 rows).
import type { ReactNode } from "react";
import { Link, useParams } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, type Cell, type Changed, type CompareSide, type CompareSource, type Comparison } from "../../api/assist";
import { AnalysisStatusChip, AssistError, AssistGate, ParamsText, Range, Sha, When } from "../../components/assist/common";
import { KIND_TEXT } from "../../components/assist/evidence";
import { CellView } from "../../components/assist/results";
import { diffTable } from "../../components/assist/rows";
import { DASH, fmtInt } from "../../components/format";
import { Badge, Crumbs, Empty, KV, Tile } from "../../components/ui";

function AB<T>({ v, show }: { v: Changed<T> | { a: T; b: T } | undefined; show: (x: T) => ReactNode }) {
  if (!v) return <span className="muted">{DASH}</span>;
  const changed = "changed" in v ? v.changed : v.a !== v.b;
  if (!changed) return <span className="ab">{show(v.a)} <span className="muted">(same)</span></span>;
  return (
    <span className="ab changed">
      <span className="a">{show(v.a)}</span>
      <span className="arrow">→</span>
      <span className="b">{show(v.b)}</span>
    </span>
  );
}

function SideHead({ s, which }: { s: CompareSide; which: "A" | "B" }) {
  return (
    <div className="panel" style={{ marginBottom: 0 }}>
      <div className="row" style={{ marginBottom: 6 }}>
        <Badge tone="accent">{which}</Badge>
        <Link to={`/analyses/${s.analysis_id}`}><code>{s.analysis_id.slice(0, 8)}</code></Link>
        <AnalysisStatusChip status={s.status} />
        {s.rerun_of && <Badge title={`re-run of ${s.rerun_of}`}>re-run</Badge>}
      </div>
      <KV items={[
        ["Asked", <When iso={s.analysed_at} />],
        ["As of asked", s.requested_as_of ? <When iso={s.requested_as_of} /> : "now"],
        ["Data as of", <Range min={s.data_as_of_min} max={s.data_as_of_max} />],
        ["Business time to", <When iso={s.business_as_of_max} />],
      ]} />
      <p className="answer-text" style={{ marginTop: 8, fontSize: 13.5 }}>{s.answer_text ?? <span className="muted">no answer text</span>}</p>
    </div>
  );
}

const MATCH_TEXT: Record<string, string> = { both: "in both", only_a: "only in A", only_b: "only in B" };

function RowDiffView({ src }: { src: CompareSource }) {
  const d = src.diff;
  if (!d) return <p className="muted" style={{ fontSize: 13 }}>No row diff (the source is not in both).</p>;
  const { columns, rows } = diffTable(d);
  const c = d.counts;
  return (
    <>
      <div className="row" style={{ fontSize: 13, margin: "6px 0" }}>
        <span>key <code>{d.key.join(", ") || DASH}</code></span>
        <span className="s-ok">+{fmtInt(c.added)} added</span>
        <span className="s-fail">−{fmtInt(c.removed)} removed</span>
        <span className="s-warn">~{fmtInt(c.changed)} changed</span>
        <span className="muted">{fmtInt(c.unchanged)} unchanged</span>
        {d.partial && <Badge tone="warn" title="Each list is capped at 200 rows; the counts are complete">lists capped</Badge>}
      </div>
      {rows.length ? (
        <div className="table-wrap" style={{ maxHeight: 420, overflowY: "auto" }}>
          <table className="compact data-rows">
            <thead>
              <tr>
                <th className="d-sign" aria-label="change" />
                {columns.map((col) => <th key={col}>{d.key.includes(col) ? <strong>{col}</strong> : col}</th>)}
              </tr>
            </thead>
            <tbody>
              {rows.map((r, i) => (
                <tr key={i} className={r.kind === "changed" ? undefined : `d-${r.kind}`}>
                  <td className={`d-sign ${r.kind === "added" ? "s-ok" : r.kind === "removed" ? "s-fail" : "s-warn"}`} title={r.kind}>
                    {r.kind === "added" ? "+" : r.kind === "removed" ? "−" : "~"}
                  </td>
                  {columns.map((col) => {
                    const ch = r.changes[col];
                    if (ch) {
                      return (
                        <td key={col} className="d-cell" title={`${String(ch.old)} → ${String(ch.new)}`}>
                          <span className="old"><CellView v={ch.old as Cell} column={col} /></span>
                          <span className="new"><CellView v={ch.new as Cell} column={col} /></span>
                        </td>
                      );
                    }
                    const v = r.cells[col];
                    return <td key={col}>{v === undefined && r.kind === "changed" ? <span className="muted">·</span> : <CellView v={v} column={col} />}</td>;
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p className="muted" style={{ fontSize: 13, margin: 0 }}>The rows are the same.</p>
      )}
      {rows.some((r) => r.kind === "changed") && <p className="note">Changed rows show their key and only the cells that changed: old struck through, new in bold.</p>}
    </>
  );
}

function SourceDiff({ s }: { s: CompareSource }) {
  const doc = s.kind === "doc";
  return (
    <div className="panel">
      <div className="row" style={{ marginBottom: 6 }}>
        <span className="mono" style={{ fontWeight: 700 }}>{s.label_a ?? DASH} / {s.label_b ?? DASH}</span>
        <Badge tone={s.kind === "mart" ? "accent" : undefined}>{KIND_TEXT[s.kind]}</Badge>
        <code>{s.name}</code>
        <span className={`chip s-${s.match === "both" ? "none" : "warn"}`}>{MATCH_TEXT[s.match]}</span>
        {s.changed ? <span className="chip s-warn">changed</span> : <span className="chip s-ok">same</span>}
      </div>
      <div className="note" style={{ marginBottom: 6 }}>params <ParamsText params={s.params} /></div>
      {doc ? (
        <KV items={[
          ["Doc version", <AB v={s.doc_version} show={(x) => <Sha value={x as string | null} n={10} />} />],
          ["Passage text", s.text_changed ? <span className="s-warn">changed</span> : "same"],
        ]} />
      ) : (
        <>
          <KV items={[
            ["Data as of", <AB v={s.data_as_of} show={(x) => <When iso={x as string | null} />} />],
            ["Business as of", <AB v={s.business_as_of} show={(x) => <When iso={x as string | null} />} />],
            ["Analysed", <AB v={s.analysed_at} show={(x) => <When iso={x as string | null} />} />],
            ["Rows", <AB v={s.row_count} show={(x) => fmtInt(x as number | null)} />],
            ...(s.kind === "mart"
              ? [["Recipe run", <AB v={s.recipe_run_id} show={(x) => (x == null ? DASH : <Link to={`/analytics/${s.name}?run=${x}`}>#{String(x)}</Link>)} />] as [ReactNode, ReactNode]]
              : []),
          ]} />
          {s.match === "both" && <RowDiffView src={s} />}
        </>
      )}
    </div>
  );
}

function View({ c }: { c: Comparison }) {
  const sm = c.summary;
  return (
    <>
      <div className="tiles">
        <Tile label="Sources" value={fmtInt(sm.sources)} sub={`${fmtInt(sm.sources_changed)} changed`} tone={sm.sources_changed ? "warn" : undefined} />
        <Tile label="Rows added" value={fmtInt(sm.rows_added)} tone={sm.rows_added ? "ok" : undefined} />
        <Tile label="Rows removed" value={fmtInt(sm.rows_removed)} tone={sm.rows_removed ? "fail" : undefined} />
        <Tile label="Rows changed" value={fmtInt(sm.rows_changed)} tone={sm.rows_changed ? "warn" : undefined} />
        <Tile label="Answer" value={c.answer_changed ? "changed" : "same"} tone={c.answer_changed ? "warn" : "ok"} sub={c.status_changed ? `status ${c.a.status} → ${c.b.status}` : "status same"} />
      </div>
      <div className="grid2" style={{ marginBottom: 14 }}>
        <SideHead s={c.a} which="A" />
        <SideHead s={c.b} which="B" />
      </div>
      <h3 style={{ fontSize: 15, margin: "0 0 8px" }}>Sources</h3>
      {c.sources.length ? c.sources.map((s, i) => <SourceDiff key={i} s={s} />) : <Empty>Neither analysis has sources.</Empty>}
    </>
  );
}

export default function Compare() {
  const { id = "", other = "" } = useParams();
  const st = useLoad(() => assist.compare(id, other), [id, other]);
  return (
    <>
      <Crumbs trail={[{ label: "Analyses", to: "/analyses" }, { label: <code>{id.slice(0, 8)}</code>, to: `/analyses/${id}` }, { label: <>compare with <code>{other.slice(0, 8)}</code></> }]} />
      <div className="page-head">
        <div>
          <h2>Compare analyses</h2>
          <p className="lede">
            A and B side by side. Sources are matched by kind, name and params (the moving since/until window left out), so a re-run lines up
            with what it re-ran; their rows are diffed on the source's key.
          </p>
        </div>
        <div className="right">
          <Link to={`/analyses/${other}/compare/${id}`}>Swap A and B</Link>
        </div>
      </div>
      <AssistGate>
        {st.error ? <AssistError error={st.error} /> : st.loading || !st.data ? <p className="muted">Loading…</p> : <View c={st.data} />}
      </AssistGate>
    </>
  );
}
