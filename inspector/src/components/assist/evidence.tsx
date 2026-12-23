// An analysis on screen: the answer with its [D1]/[M1]/[S1] chips (a click scrolls to the source card and marks it),
// figures the check could not find marked in the warning style, the time strip, and one card per source.
// D = raw query rows (the unprocessed numbers), M = a recipe's mart rows (processed; reused or computed), S = a passage.
import { Fragment, useState } from "react";
import { Link } from "react-router-dom";

import { generatedSql, type Analysis, type Source } from "../../api/assist";
import { fmtInt, fmtNum } from "../format";
import { Badge } from "../ui";
import { AnalysisStatusChip, ParamsText, RunLinks, Sha, TimeStrip, When } from "./common";
import { ResultChart, ResultTable } from "./results";
import { answerParts, issueText } from "./rows";
import { SqlBadge, SqlBlock, ValidationNote } from "./sql";

/** The repo the S passages link into: `VITE_REPO_URL` at build time (a fork, a mirror, GitHub Enterprise), else upstream. */
export const DEFAULT_REPO_URL = "https://github.com/Sha-Hifzan-Razzakh/data-engineering";
export const REPO_URL = (import.meta.env.VITE_REPO_URL || DEFAULT_REPO_URL).replace(/\/+$/, "");
/** Where the repo's docs are browsed at the commit they were indexed from. */
const REPO_BLOB = `${REPO_URL}/blob`;

export const KIND_TEXT: Record<string, string> = { query: "raw numbers", mart: "processed", doc: "document" };

export function srcId(scope: string, label: string): string {
  return `src-${scope}-${label}`;
}

/** Scroll to a source card and mark it for a moment. */
export function focusSource(scope: string, label: string): void {
  const el = document.getElementById(srcId(scope, label));
  if (!el) return;
  // the sources of an earlier turn sit in a closed <details>: open it first
  for (let d = el.closest("details"); d; d = d.parentElement?.closest("details") ?? null) d.open = true;
  el.scrollIntoView({ behavior: "smooth", block: "center" });
  el.classList.add("flash");
  window.setTimeout(() => el.classList.remove("flash"), 1800);
}

export function LabelChip({ label, scope, known = true }: { label: string; scope: string; known?: boolean }) {
  return (
    <button
      type="button"
      className={`src-chip k-${label[0]} ${known ? "" : "missing"}`}
      title={known ? `Show source ${label}` : `${label} is not among the sources`}
      onClick={() => known && focusSource(scope, label)}
    >
      {label}
    </button>
  );
}

// ---------------------------------------------------------------- the answer
export function AnswerText({ a, scope }: { a: Analysis; scope: string }) {
  const labels = new Set(a.sources.map((s) => s.label));
  const bad = a.checks?.figures?.filter((f) => !f.supported).map((f) => f.figure) ?? [];
  const parts = answerParts(a.answer?.text ?? "", bad);
  return (
    <p className="answer-text">
      {parts.map((p, i) =>
        "labels" in p ? (
          <Fragment key={i}>{p.labels.map((l) => <LabelChip key={l} label={l} scope={scope} known={labels.has(l)} />)}</Fragment>
        ) : "figure" in p ? (
          <mark key={i} className="fig-bad" title="This figure was not found in the evidence it cites">{p.figure}</mark>
        ) : (
          <Fragment key={i}>{p.text}</Fragment>
        ),
      )}
    </p>
  );
}

/** Claims the checks flagged, and figures not found in the evidence (warning style). Nothing when all is well. */
export function ClaimIssues({ a, scope }: { a: Analysis; scope: string }) {
  const claims = (a.answer?.claims ?? []).map((c, i) => ({ c, i })).filter(({ c }) => c.issues?.length);
  const loose = (a.checks?.figures ?? []).filter((f) => !f.supported && f.claim == null);
  if (!claims.length && !loose.length) return null;
  return (
    <div className="callout" role="note">
      <strong>Checks flagged {claims.length + loose.length === 1 ? "one thing" : `${claims.length + loose.length} things`}:</strong>
      <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
        {claims.map(({ c, i }) => (
          <li key={i}>
            “{c.text}” {c.sources.map((l) => <LabelChip key={l} label={l} scope={scope} known={a.sources.some((s) => s.label === l)} />)}
            <div className="row" style={{ gap: 4, marginTop: 2 }}>
              {c.issues.map((x) => <span key={x} className="chip s-warn">{issueText(x)}</span>)}
            </div>
          </li>
        ))}
        {loose.map((f, i) => (
          <li key={`f${i}`}>figure <mark className="fig-bad">{f.figure}</mark> in the answer text is in no claim and not in the evidence it cites</li>
        ))}
      </ul>
    </div>
  );
}

/** Status, answer, flagged claims, errors and the time strip: the top of an analysis. */
export function AnswerBlock({ a, scope, head = true }: { a: Analysis; scope: string; head?: boolean }) {
  const skipped = a.checks?.skipped_steps ?? [];
  const errors = a.checks?.step_errors ?? [];
  return (
    <>
      {head && (
        <div className="row" style={{ marginBottom: 6 }}>
          <AnalysisStatusChip status={a.status} />
          {a.rerun_of && <Badge tone="accent" title={`a re-run of ${a.rerun_of}`}>re-run</Badge>}
          <span className="muted" style={{ fontSize: 12.5 }}>
            {a.model ?? "no model"} · {a.latency_ms == null ? "–" : `${fmtInt(a.latency_ms)} ms`} · {a.sources.length} source{a.sources.length === 1 ? "" : "s"}
          </span>
          <Link to={`/analyses/${a.analysis_id}`} style={{ marginLeft: "auto", fontSize: 13 }}>Open analysis →</Link>
        </div>
      )}
      {a.error && <div className="callout fail" role="alert"><strong>Error:</strong> {a.error}</div>}
      {a.answer?.text ? <AnswerText a={a} scope={scope} /> : <p className="empty">No answer text{a.checks?.reason === "no_evidence" ? ": no evidence was found for this question." : "."}</p>}
      <ClaimIssues a={a} scope={scope} />
      {(skipped.length > 0 || errors.length > 0) && (
        <p className="note" style={{ marginTop: 0 }}>
          {skipped.length > 0 && <>Skipped: {skipped.map((s) => `${s.kind} ${s.name} (${s.reason})`).join("; ")}. </>}
          {errors.length > 0 && <span className="s-warn">Step errors: {errors.map((e) => `${e.node}${e.step ? ` · ${e.step}` : ""}: ${e.error}`).join("; ")}.</span>}
        </p>
      )}
      <TimeStrip analysedAt={a.analysed_at} dataMin={a.data_as_of_min} dataMax={a.data_as_of_max} business={a.business_as_of_max} requested={a.requested_as_of} />
    </>
  );
}

// ---------------------------------------------------------------- source cards
function Stamps({ s }: { s: Source }) {
  return (
    <div className="stamps">
      <span>analysed <b><When iso={s.analysed_at} /></b></span>
      <span title="the newest change the source had seen when it was read">data as of <b><When iso={s.data_as_of} /></b></span>
      <span title="how far business time reaches in these rows">business as of <b><When iso={s.business_as_of} /></b></span>
      <span>rows <b>{fmtInt(s.row_count)}</b>{s.truncated && <> · <span className="s-warn">truncated</span></>}</span>
      <span>runs <RunLinks ids={s.run_ids} max={6} /></span>
    </div>
  );
}

/** Params of model-written SQL shown elsewhere on its card (the question, the SQL, the checks). */
const SQL_PARAMS = ["sql", "question", "tables", "masked", "limit"];

function DataCard({ s, scope, reused, highlightRow }: { s: Source; scope: string; reused: boolean | null | undefined; highlightRow?: number | null }) {
  const mart = s.kind === "mart";
  const sql = generatedSql(s);
  const question = typeof s.params?.question === "string" ? s.params.question : null;
  return (
    <article className={`src-card${sql ? " generated" : ""}`} id={srcId(scope, s.label)}>
      <header>
        <span className="label">{s.label}</span>
        <Badge tone={mart ? "accent" : undefined}>{KIND_TEXT[s.kind]}</Badge>
        {sql && <SqlBadge />}
        {mart ? (
          <Link to={`/analytics/${s.name}`}><code>{s.name}</code></Link>
        ) : sql ? (
          <Link to="/analytics/queries?tab=sql" title="Write and run SQL with the same checks"><code>{s.name}</code></Link>
        ) : (
          <Link to={`/analytics/queries?q=${s.name}`}><code>{s.name}</code></Link>
        )}
        <span className="right">
          {mart && reused != null && (
            <Badge tone={reused ? undefined : "accent"} title={reused ? "Rows read back from an earlier recipe run with the same inputs (same fingerprint)" : "The recipe ran for this analysis"}>
              {reused ? "reused" : "computed"}
            </Badge>
          )}
          {mart && s.recipe_run_id != null && <Link to={`/analytics/${s.name}?run=${s.recipe_run_id}`}>recipe run #{s.recipe_run_id}</Link>}
        </span>
      </header>
      {sql && question && <div className="sql-question">for “{question}”</div>}
      {(!sql || Object.keys(s.params ?? {}).some((k) => !SQL_PARAMS.includes(k))) && (
        <div className="params">params <ParamsText params={s.params} skip={sql ? SQL_PARAMS : []} /></div>
      )}
      <Stamps s={s} />
      {sql && (
        <>
          <ValidationNote params={s.params} />
          <SqlBlock sql={sql} />
        </>
      )}
      {s.columns && s.rows && (
        <>
          <ResultChart columns={s.columns} rows={s.rows} />
          <ResultTable columns={s.columns} rows={s.rows} total={s.row_count} truncated={s.truncated} highlight={highlightRow} />
        </>
      )}
    </article>
  );
}

function docUrl(s: Source): string | null {
  if (!s.doc_key || !s.commit_sha || /^[a-z]+:\/\//.test(s.doc_key)) return null;
  return `${REPO_BLOB}/${s.commit_sha}/${s.doc_key}`;
}

function DocCard({ s, scope }: { s: Source; scope: string }) {
  const [open, setOpen] = useState(false);
  const url = docUrl(s);
  const kind = typeof s.params?.source_kind === "string" ? (s.params.source_kind as string) : null;
  const score = typeof s.params?.score === "number" ? (s.params.score as number) : null;
  const long = (s.text?.length ?? 0) > 600;
  return (
    <article className="src-card" id={srcId(scope, s.label)}>
      <header>
        <span className="label">{s.label}</span>
        <Badge>document</Badge>
        {kind && <Badge tone="accent">{kind.replace(/_/g, " ")}</Badge>}
        {url ? <a href={url} target="_blank" rel="noreferrer"><code>{s.doc_key ?? s.name}</code></a> : <code>{s.doc_key ?? s.name}</code>}
        <span className="right muted" style={{ fontSize: 12 }}>{score != null && <>score {fmtNum(score)}</>}</span>
      </header>
      {s.section && <div style={{ fontSize: 13, fontWeight: 600 }}>{s.section}</div>}
      <blockquote className={open ? "open" : undefined} style={open || !long ? undefined : { maxHeight: 130, overflow: "hidden" }}>{s.text ?? ""}</blockquote>
      {long && <button className="link" onClick={() => setOpen((v) => !v)}>{open ? "Show less" : "Show the whole passage"}</button>}
      <div className="stamps" style={{ marginTop: 6 }}>
        <span title="when this chunk was indexed">indexed <b><When iso={s.analysed_at} /></b></span>
        <span>commit <Sha value={s.commit_sha} n={8} /></span>
        <span>doc version <Sha value={s.doc_version} n={8} /></span>
      </div>
    </article>
  );
}

export function SourceCard({ s, scope, reused, highlightRow }: { s: Source; scope: string; reused?: boolean | null; highlightRow?: number | null }) {
  return s.kind === "doc" ? <DocCard s={s} scope={scope} /> : <DataCard s={s} scope={scope} reused={reused} highlightRow={highlightRow} />;
}

const GROUPS: { kind: Source["kind"]; title: string; note: string }[] = [
  { kind: "query", title: "Raw numbers (D)", note: "Rows of the named queries (or of model-written SQL, marked so), as read from the warehouse: no processing." },
  { kind: "mart", title: "Processed analytics (M)", note: "Rows of an analytics recipe's mart: computed for this analysis, or reused from a run with the same inputs." },
  { kind: "doc", title: "Documents (S)", note: "Passages of the indexed docs, runbooks and configs." },
];

/** Every source of the analysis, D then M then S, each group with its heading. */
export function SourceList({ a, scope }: { a: Analysis; scope: string }) {
  const reused = new Map((a.checks?.evidence ?? []).map((e) => [e.label, e.reused]));
  if (!a.sources.length) return <p className="empty">No sources: nothing was gathered for this question.</p>;
  return (
    <div className="src-grid">
      {GROUPS.map((g) => {
        const items = a.sources.filter((s) => s.kind === g.kind);
        if (!items.length) return null;
        return (
          <section key={g.kind} className="src-grid">
            <div>
              <strong style={{ fontSize: 13.5 }}>{g.title}</strong> <span className="muted" style={{ fontSize: 12.5 }}>· {g.note}</span>
            </div>
            {items.map((s) => <SourceCard key={s.label} s={s} scope={scope} reused={reused.get(s.label)} />)}
          </section>
        );
      })}
    </div>
  );
}
