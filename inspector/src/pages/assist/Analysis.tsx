// Assist screen: one analysis (docs/assist/SPEC.md section 11). Numbered sections with the sticky contents list of the
// Run report: the answer, every source, the plan, the checks (each figure and where it was found), the trace by stage
// and the usage. "Re-run" asks the same question again now; "Compare with…" opens the diff with a re-run.
import { useState, type ReactNode } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";

import { useLoad } from "../../api";
import { assist, FREE_SQL, type Analysis as A, type RetrievalSearch, type SqlRun } from "../../api/assist";
import { JsonView } from "../../components/CodeView";
import { HBars } from "../../components/charts";
import { AnalysisStatusChip, AssistError, AssistGate, fmtCost, ParamsText, Sha, When } from "../../components/assist/common";
import { AnswerBlock, LabelChip, SourceList } from "../../components/assist/evidence";
import { SqlBadge, SqlBlock } from "../../components/assist/sql";
import { DataTable } from "../../components/DataTable";
import { DASH, fmtInt, fmtNum } from "../../components/format";
import { Badge, Crumbs, Empty, ErrorBox, KV, Section, Tile, Toc, type SectionState, type TocItem } from "../../components/ui";

// ---------------------------------------------------------------- section states
function answerState(a: A): SectionState {
  return a.status === "answered" ? "ok" : a.status === "error" ? "failed" : "warning";
}
function planState(a: A): SectionState {
  if (!a.plan.length) return "not recorded";
  const c = a.checks;
  if (c?.step_errors?.length) return "failed";
  return c?.plan_problems?.length || c?.skipped_steps?.length ? "warning" : "ok";
}
function checksState(a: A): SectionState {
  if (!a.checks) return "not recorded";
  if (!a.checks.figures?.length) return a.answer?.claims?.some((c) => c.issues?.length) ? "warning" : "ok";
  return a.checks.figures_ok ? "ok" : "warning";
}

const STEP_LINK: Record<string, (name: string) => string> = {
  query: (n) => `/analytics/queries?q=${encodeURIComponent(n)}`,
  recipe: (n) => `/analytics/${encodeURIComponent(n)}`,
};

// ---------------------------------------------------------------- model-written SQL in the trace
function SqlRunView({ r }: { r: SqlRun }) {
  return (
    <div style={{ marginBottom: 10 }}>
      <KV items={[
        ["Question", r.question],
        ["Outcome", r.ran ? <>ran, {fmtInt(r.rows)} rows{r.replayed && " (a re-run: the stored SQL, no model call)"}</> : <span className="s-warn">{r.failure ?? "not run"}{r.error ? `: ${r.error}` : ""}</span>],
        ["Model", <>{r.model ?? DASH} · prompt {r.prompt_version ?? DASH}</>],
        ["Usage", r.usage ? <code>{JSON.stringify(r.usage)}</code> : DASH],
      ]} />
      {r.attempts.map((t, i) => (
        <div key={i} style={{ marginTop: 6 }}>
          <SqlBlock sql={t.sql || "(no SQL)"} title={`Attempt ${i + 1}: ${t.valid ? (t.error ? "valid, failed in the database" : "valid") : "rejected"}`} open={!t.valid || !!t.error} />
          {t.explanation && <p className="note" style={{ margin: "0 0 4px" }}>{t.explanation}</p>}
          {t.problems.map((p, j) => <div key={j} className="s-warn" style={{ fontSize: 12.5 }}>! {p}</div>)}
          {t.error && <div className="s-warn" style={{ fontSize: 12.5 }}>! database: {t.error}</div>}
        </div>
      ))}
    </div>
  );
}

// ---------------------------------------------------------------- 3 Plan
function Plan({ a }: { a: A }) {
  const c = a.checks;
  const evidence = a.sources;
  return (
    <>
      <KV items={[
        ["Planner", <><code>{c?.planner ?? a.trace?.planner?.planner ?? DASH}</code>{a.trace?.planner?.prompt_version && <span className="muted"> · prompt {a.trace.planner.prompt_version} <Sha value={a.trace.planner.prompt_sha256} /></span>}{a.trace?.planner?.ms != null && <span className="muted"> · {fmtNum(a.trace.planner.ms)} ms</span>}</>],
        ["Answer attempts", fmtInt(c?.attempts)],
      ]} />
      <div style={{ marginTop: 10 }}>
        <DataTable
          rows={a.plan.map((s, i) => ({ ...s, i }))}
          rowKey={(s) => s.i}
          columns={[
            { key: "i", label: "#", render: (s) => s.i + 1 },
            { key: "kind", label: "Kind", render: (s) => (s.kind === "sql" ? <SqlBadge /> : <Badge tone={s.kind === "recipe" ? "accent" : undefined}>{s.kind}</Badge>) },
            { key: "name", label: "Step", render: (s) => (STEP_LINK[s.kind] ? <Link to={STEP_LINK[s.kind](s.name)}><code>{s.name}</code></Link> : <span>{s.name}</span>) },
            {
              key: "params", label: "Params", render: (s) =>
                s.kind === "sql" ? (
                  typeof s.params?.sql === "string" ? <span className="muted">the SQL that ran (re-runs replay it): see its source</span> : <span className="muted">none ran</span>
                ) : <ParamsText params={s.params} />,
            },
            { key: "reason", label: "Why", render: (s) => <span className="muted">{s.reason}</span> },
            {
              key: "ev", label: "Evidence", render: (s) => {
                const kind = s.kind === "recipe" ? "mart" : s.kind === "docs" ? "doc" : "query";
                const name = s.kind === "sql" ? FREE_SQL : s.name;
                const got = evidence.filter(
                  (e) => e.kind === kind && (kind === "doc" || (e.name === name && (s.kind !== "sql" || e.params?.question === s.name))),
                );
                return got.length ? <span className="nowrap">{got.map((e) => <LabelChip key={e.label} label={e.label} scope={a.analysis_id} />)}</span> : <span className="muted">none</span>;
              },
            },
          ]}
          empty="The planner chose no step."
        />
      </div>
      {!!c?.plan_problems?.length && (
        <div className="callout" style={{ marginTop: 10 }}>
          <strong>Plan problems</strong> (the planner proposed something the catalog refuses; it was dropped or fixed):
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>{c.plan_problems.map((p, i) => <li key={i}>{p}</li>)}</ul>
        </div>
      )}
      {!!c?.skipped_steps?.length && (
        <div className="callout info" style={{ marginTop: 10 }}>
          <strong>Skipped steps</strong>
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>{c.skipped_steps.map((s, i) => <li key={i}><code>{s.kind} {s.name}</code>: {s.reason}</li>)}</ul>
        </div>
      )}
      {!!c?.step_errors?.length && (
        <div className="callout fail" style={{ marginTop: 10 }}>
          <strong>Step errors</strong>
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>{c.step_errors.map((e, i) => <li key={i}><code>{e.node}{e.step ? ` · ${e.step}` : ""}</code>: {e.error}</li>)}</ul>
        </div>
      )}
    </>
  );
}

// ---------------------------------------------------------------- 4 Checks
function Checks({ a }: { a: A }) {
  const figs = a.checks?.figures ?? [];
  const cit = a.checks?.citations ?? null;
  const claims = a.answer?.claims ?? [];
  return (
    <>
      <p className="note" style={{ marginTop: 0, marginBottom: 8 }}>
        Every figure in the answer is looked up in the rows of the sources its claim cites. A figure that is not there is unsupported and the
        analysis is flagged.
      </p>
      <DataTable
        rows={figs.map((f, i) => ({ ...f, i }))}
        rowKey={(f) => f.i}
        rowClass={(f) => (f.supported ? undefined : "sel")}
        columns={[
          { key: "figure", label: "Figure", render: (f) => (f.supported ? <code>{f.figure}</code> : <mark className="fig-bad">{f.figure}</mark>) },
          { key: "claim", label: "In claim", render: (f) => (f.claim == null ? <span className="muted">answer text, no claim</span> : <span className="clamp3" title={claims[f.claim]?.text}>{f.claim + 1}. {claims[f.claim]?.text ?? DASH}</span>) },
          { key: "supported", label: "Supported", render: (f) => (f.supported ? <span className="chip s-ok">✓ found</span> : <span className="chip s-warn">✕ not found</span>) },
          {
            key: "found_in", label: "Found in", render: (f) => f.found_in ? (
              <span className="nowrap">
                <LabelChip label={f.found_in.label} scope={a.analysis_id} known={a.sources.some((s) => s.label === f.found_in?.label)} />
                {f.found_in.row != null && <> row {f.found_in.row + 1}</>}
                {f.found_in.column && <> · <code>{f.found_in.column}</code></>}
              </span>
            ) : f.found_elsewhere ? (
              <span className="s-warn" title="Found in a source the claim does not cite">elsewhere: {typeof f.found_elsewhere === "object" ? JSON.stringify(f.found_elsewhere) : String(f.found_elsewhere)}</span>
            ) : <span className="muted">{DASH}</span>,
          },
        ]}
        empty="The answer has no figures to check."
      />
      {cit && (
        <details className="trace" style={{ marginTop: 10 }}>
          <summary>Citations check <span className="muted">labels kept, removed and claims dropped</span></summary>
          <KV items={Object.entries(cit).map(([k, v]) => [k.replace(/_/g, " "), typeof v === "object" ? <code>{JSON.stringify(v)}</code> : String(v)])} />
        </details>
      )}
    </>
  );
}

// ---------------------------------------------------------------- 5 Trace
/** <details> whose body is rendered only once opened (the prompt and the whole trace are large). */
function Lazy({ title, sub, children, open: start = false }: { title: ReactNode; sub?: ReactNode; children: () => ReactNode; open?: boolean }) {
  const [open, setOpen] = useState(start);
  return (
    <details className="trace" open={start} onToggle={(e) => setOpen((e.target as HTMLDetailsElement).open)}>
      <summary>{title}{sub && <span className="muted">{sub}</span>}</summary>
      {open && children()}
    </details>
  );
}

const NODES = ["condense", "plan", "gather", "analyse", "answer", "check"];

function Search({ s, labels, scope }: { s: RetrievalSearch; labels: Map<string, string>; scope: string }) {
  const selected = new Set(s.selected ?? []);
  return (
    <div style={{ marginBottom: 10 }}>
      <KV items={[
        ["Question", s.question ?? DASH],
        ["Strategy", <>{s.strategy ?? DASH}{s.configured_strategy && s.configured_strategy !== s.strategy && <span className="muted"> (configured {s.configured_strategy})</span>} · score {s.score_kind ?? DASH} · top {s.top_k ?? DASH} · {s.ms != null ? `${fmtNum(s.ms)} ms` : DASH}</>],
        ["Collection", <code>{s.collection ?? DASH}</code>],
        ["Rerank", s.rerank ? `${s.rerank.applied ? "applied" : "not applied"}${s.rerank.fallback ? ", fell back" : ""}${s.rerank.error ? `: ${s.rerank.error}` : ""}` : DASH],
        ["Identifiers", s.identifiers && Object.keys(s.identifiers).length ? <ParamsText params={s.identifiers} /> : <span className="muted">none</span>],
        ["Dropped", s.dropped?.length ? s.dropped.map((d) => `${d.count} ${d.reason.replace(/_/g, " ")}`).join(", ") : <span className="muted">none</span>],
      ]} />
      {Object.entries(s.stages ?? {}).map(([stage, hits]) => (
        <div key={stage} style={{ marginTop: 8 }}>
          <strong style={{ fontSize: 13 }}>Stage: {stage}</strong> <span className="muted" style={{ fontSize: 12 }}>{hits.length} hits</span>
          <DataTable
            className="compact"
            rows={hits}
            rowKey={(h) => `${stage}-${h.chunk_id}-${h.rank}`}
            rowClass={(h) => (selected.has(h.chunk_id) ? "sel" : undefined)}
            columns={[
              { key: "rank", label: "Rank", align: "right" },
              { key: "score", label: "Score", align: "right", render: (h) => fmtNum(h.score, 4) },
              { key: "doc_key", label: "Document", render: (h) => <code>{h.doc_key}</code> },
              { key: "section", label: "Section", render: (h) => h.section ?? DASH },
              { key: "label", label: "Became", render: (h) => (labels.get(h.chunk_id) ? <LabelChip label={labels.get(h.chunk_id) as string} scope={scope} /> : selected.has(h.chunk_id) ? "selected" : <span className="muted">{DASH}</span>) },
            ]}
          />
        </div>
      ))}
    </div>
  );
}

function TraceView({ a }: { a: A }) {
  const t = a.trace;
  if (!t) return <Empty>No trace was stored with this analysis.</Empty>;
  const timings = NODES.filter((n) => t.timings_ms?.[n] != null).map((n) => ({ key: n, label: n, value: t.timings_ms[n] as number }));
  const total = timings.reduce((s, x) => s + x.value, 0);
  const labels = new Map<string, string>(a.sources.filter((s) => typeof s.params?.chunk_id === "string").map((s) => [s.params.chunk_id as string, s.label]));
  const c = t.contract;
  const cond = t.query?.condense as Record<string, unknown> | undefined;
  return (
    <>
      <Lazy title="Timings" sub={`${fmtNum(total)} ms over ${timings.length} nodes (latency ${fmtInt(a.latency_ms)} ms)`} open>
        {() => (timings.length ? <HBars items={timings} fmt={(v) => `${fmtNum(v)} ms`} /> : <Empty>No timings recorded.</Empty>)}
      </Lazy>
      <Lazy title="Question" sub={cond?.rewritten ? "rewritten from the conversation" : cond?.skipped ? "first question: no rewrite" : undefined}>
        {() => (
          <KV items={[
            ["Asked", t.query?.question],
            ["Read as", t.query?.standalone_question],
            ["As of", t.query?.requested_as_of ? <When iso={t.query.requested_as_of} /> : "now"],
            ["Condense", cond ? <code>{JSON.stringify({ rewritten: cond.rewritten, skipped: cond.skipped, added: cond.added, error: cond.error, prompt_version: cond.prompt_version, ms: cond.ms })}</code> : DASH],
          ]} />
        )}
      </Lazy>
      <Lazy title="Planner" sub={`${t.planner?.planner ?? DASH}${t.planner?.error ? " · error" : ""}`}>
        {() => (
          <>
            <KV items={[
              ["Planner", t.planner?.planner ?? DASH],
              ["Prompt", <>{t.planner?.prompt_version ?? <span className="muted">none (rules)</span>} <Sha value={t.planner?.prompt_sha256} /></>],
              ["Problems", t.planner?.problems?.length ? t.planner.problems.join("; ") : <span className="muted">none</span>],
              ["Error", t.planner?.error ?? <span className="muted">none</span>],
              ["Usage", t.planner?.usage ? <code>{JSON.stringify(t.planner.usage)}</code> : DASH],
            ]} />
            {t.planner?.raw && <><div className="muted" style={{ fontSize: 12, marginTop: 6 }}>raw planner output</div><pre>{t.planner.raw}</pre></>}
          </>
        )}
      </Lazy>
      {!!t.sql?.length && (
        <Lazy title="Model-written SQL" sub={t.sql.map((r) => (r.ran ? `ran${r.replayed ? " (replayed)" : ""} · ${r.attempts.length} attempt(s)` : r.failure ?? "not run")).join("; ")}>
          {() => <>{t.sql?.map((r, i) => <SqlRunView key={i} r={r} />)}</>}
        </Lazy>
      )}
      <Lazy title="Retrieval" sub={t.retrieval?.searches?.length ? `${t.retrieval.searches.length} search${t.retrieval.searches.length === 1 ? "" : "es"}` : "no document search"}>
        {() => (t.retrieval?.searches?.length ? t.retrieval.searches.map((s, i) => <Search key={i} s={s} labels={labels} scope={a.analysis_id} />) : <Empty>No document search in this analysis.</Empty>)}
      </Lazy>
      <Lazy title="Prompt" sub={`${c?.prompt_version ?? DASH} · sha ${c?.prompt_sha256?.slice(0, 10) ?? DASH} · ${c?.attempts ?? DASH} attempt(s)`}>
        {() => (
          <>
            <KV items={[["Prompt version", c?.prompt_version ?? DASH], ["prompt_sha256", <code style={{ overflowWrap: "anywhere" }}>{c?.prompt_sha256 ?? DASH}</code>], ["Attempts", fmtInt(c?.attempts)]]} />
            <div className="muted" style={{ fontSize: 12, marginTop: 8 }}>system</div>
            <pre>{c?.system ?? ""}</pre>
            <div className="muted" style={{ fontSize: 12 }}>user (the evidence blocks and the question)</div>
            <pre>{c?.user ?? ""}</pre>
          </>
        )}
      </Lazy>
      <Lazy title="Raw output" sub={`${c?.raw_outputs?.length ?? 0} model output(s)`}>
        {() => (c?.raw_outputs?.length ? c.raw_outputs.map((o, i) => <pre key={i}>{o}</pre>) : <Empty>No raw output stored.</Empty>)}
      </Lazy>
      <Lazy title="Usage" sub={`${fmtInt(t.usage_total?.tokens_in)} in · ${fmtInt(t.usage_total?.tokens_out)} out · ${fmtCost(t.usage_total?.cost_usd)}`}>
        {() => <KV items={[["Answer", <code>{JSON.stringify(t.usage)}</code>], ["Total", <code>{JSON.stringify(t.usage_total)}</code>]]} />}
      </Lazy>
      <Lazy title="The whole trace" sub={`trace_schema ${t.trace_schema} · recorded ${t.recorded_at ?? DASH}`}>
        {() => <JsonView value={t} />}
      </Lazy>
    </>
  );
}

// ---------------------------------------------------------------- 6 Usage
function UsageView({ a }: { a: A }) {
  return (
    <>
      <div className="tiles" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(140px, 1fr))" }}>
        <Tile label="Tokens in" value={fmtInt(a.tokens_in)} sub={a.checks?.tokens_estimated ? "estimated" : undefined} />
        <Tile label="Tokens out" value={fmtInt(a.tokens_out)} />
        <Tile label="Cost" value={fmtCost(a.cost_usd)} />
        <Tile label="Latency" value={a.latency_ms == null ? DASH : `${fmtInt(a.latency_ms)} ms`} />
        <Tile label="Sources" value={fmtInt(a.sources.length)} />
      </div>
      <KV items={[
        ["Model", <code>{a.model ?? DASH}</code>],
        ["Prompt version", <code>{a.prompt_version ?? DASH}</code>],
        ["Config hash", <Sha value={a.config_hash} n={16} />],
        ["Analysis id", <code>{a.analysis_id}</code>],
        ["Conversation", a.conversation_id ? <Link to={`/ask?c=${a.conversation_id}`}>{a.conversation_id.slice(0, 8)} (open the thread)</Link> : <span className="muted">none (a re-run or a one-off)</span>],
        ["Re-run of", a.rerun_of ? <Link to={`/analyses/${a.rerun_of}`}>{a.rerun_of.slice(0, 8)}</Link> : <span className="muted">none</span>],
        ["Re-runs", a.reruns.length ? <span className="row" style={{ gap: 6 }}>{a.reruns.map((r) => <Link key={r} to={`/analyses/${r}`}>{r.slice(0, 8)}</Link>)}</span> : <span className="muted">none</span>],
      ]} />
    </>
  );
}

// ---------------------------------------------------------------- page
function Actions({ a }: { a: A }) {
  const navigate = useNavigate();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<Error | null>(null);
  const others = [...(a.rerun_of ? [{ id: a.rerun_of, older: true }] : []), ...a.reruns.map((id) => ({ id, older: false }))];
  return (
    <>
      <button
        className="primary"
        disabled={busy}
        title="Ask the same question again now, with the same as-of: a new analysis linked to this one"
        onClick={() => {
          setBusy(true);
          setError(null);
          assist.rerun(a.analysis_id).then((r) => navigate(`/analyses/${r.analysis_id}`), (e: Error) => setError(e)).finally(() => setBusy(false));
        }}
      >
        {busy ? "Re-running…" : "Re-run"}
      </button>
      <select
        aria-label="Compare with"
        value=""
        disabled={!others.length}
        title={others.length ? "Diff this analysis with the one it re-ran, or one of its re-runs" : "No re-runs yet: Re-run first"}
        onChange={(e) => {
          const o = others.find((x) => x.id === e.target.value);
          if (o) navigate(o.older ? `/analyses/${o.id}/compare/${a.analysis_id}` : `/analyses/${a.analysis_id}/compare/${o.id}`);
        }}
      >
        <option value="">Compare with…</option>
        {others.map((o) => <option key={o.id} value={o.id}>{o.older ? "the analysis it re-ran" : "re-run"} {o.id.slice(0, 8)}</option>)}
      </select>
      {error && <div style={{ flexBasis: "100%" }}><ErrorBox error={error} /></div>}
    </>
  );
}

function Body({ a }: { a: A }) {
  const sections: (TocItem & { body: ReactNode; note?: ReactNode })[] = [
    { n: 1, id: "answer", title: "Answer", state: answerState(a), body: <AnswerBlock a={a} scope={a.analysis_id} head={false} /> },
    {
      n: 2, id: "sources", title: "Sources", state: a.sources.length ? "ok" : "not recorded", body: <SourceList a={a} scope={a.analysis_id} />,
      note: "The rows and passages as stored with the analysis (D/M rows up to the store's cap). Each card says when it was read and how fresh its data was.",
    },
    { n: 3, id: "plan", title: "Plan", state: planState(a), body: <Plan a={a} /> },
    { n: 4, id: "checks", title: "Checks", state: checksState(a), body: <Checks a={a} /> },
    { n: 5, id: "trace", title: "Trace", state: a.trace ? "ok" : "not recorded", body: <TraceView a={a} />, note: "What each stage of the workflow did, as recorded." },
    { n: 6, id: "usage", title: "Usage", state: "ok", body: <UsageView a={a} /> },
  ];
  return (
    <div className="report">
      <Toc items={sections} />
      <div>
        {sections.map((s) => (
          <Section key={s.id} n={s.n} id={s.id} title={s.title} state={s.state} note={s.note}>
            {s.body}
          </Section>
        ))}
      </div>
    </div>
  );
}

function Loaded({ id }: { id: string }) {
  const st = useLoad(() => assist.analysis(id), [id]);
  if (st.error) return <AssistError error={st.error} />;
  if (st.loading || !st.data) return <p className="muted">Loading…</p>;
  const a = st.data;
  return (
    <>
      <div className="page-head">
        <div>
          <h2 style={{ overflowWrap: "anywhere" }}>{a.question}</h2>
          <p className="lede">
            Asked <When iso={a.analysed_at} />
            {a.rerun_of && <> · a re-run of <Link to={`/analyses/${a.rerun_of}`}>{a.rerun_of.slice(0, 8)}</Link></>}
            {a.reruns.length > 0 && <> · re-run {a.reruns.length} time{a.reruns.length === 1 ? "" : "s"}</>}
            {a.conversation_id && <> · <Link to={`/ask?c=${a.conversation_id}`}>open the conversation</Link></>}
          </p>
        </div>
        <div className="right">
          <AnalysisStatusChip status={a.status} />
          <Actions a={a} />
        </div>
      </div>
      <Body a={a} />
    </>
  );
}

export default function Analysis() {
  const { id = "" } = useParams();
  return (
    <>
      <Crumbs trail={[{ label: "Analyses", to: "/analyses" }, { label: <code>{id.slice(0, 8)}</code> }]} />
      <AssistGate>
        <Loaded id={id} />
      </AssistGate>
    </>
  );
}
