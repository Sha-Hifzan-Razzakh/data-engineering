// Assist screen: Ask (docs/assist/SPEC.md section 11). A question box (Enter sends, Shift+Enter is a new line), an
// optional as-of time, the "allow recipe runs" switch and, when the server has it on (health sql.enabled), the
// "allow model-written SQL" switch (section 16); the conversation as a thread of analyses. The conversation
// id lives in the URL (?c=), so a reload or a shared link shows the same thread; follow-ups send it with the question.
import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { assist, type Analysis } from "../../api/assist";
import { assistHealth, AssistError, AssistGate, HealthLine, localToIso } from "../../components/assist/common";
import { AnswerBlock, SourceList } from "../../components/assist/evidence";
import { fmtTime } from "../../components/format";
import { Badge } from "../../components/ui";

interface Turn {
  key: string;
  question: string;
  asOf: string | null;
  analysis?: Analysis;
  error?: Error;
  pending?: boolean;
  startedAt: number;
}

function Elapsed({ since }: { since: number }) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const t = window.setInterval(() => setNow(Date.now()), 500);
    return () => window.clearInterval(t);
  }, []);
  return <span className="muted">{((now - since) / 1000).toFixed(0)} s</span>;
}

function TurnView({ t, last }: { t: Turn; last: boolean }) {
  const a = t.analysis;
  const scope = a?.analysis_id ?? t.key;
  return (
    <div className="panel" id={`turn-${t.key}`}>
      <p className="turn-q">
        <span className="who">You</span>
        <span style={{ flex: 1 }}>{t.question}</span>
        {(a?.requested_as_of ?? t.asOf) && <Badge tone="warn" title="Asked about this past time: later history was hidden">as of {fmtTime(a?.requested_as_of ?? t.asOf, { year: true, seconds: false })}</Badge>}
      </p>
      {a && a.standalone_question && a.standalone_question !== t.question && (
        <p className="note" style={{ marginTop: -4, marginBottom: 8 }}>Read as: “{a.standalone_question}”</p>
      )}
      {t.pending && (
        <p className="muted" role="status" aria-live="polite">
          <span className="pending-dots">Analysing: planning, gathering the evidence, writing and checking the answer</span> <Elapsed since={t.startedAt} />
        </p>
      )}
      {t.error && <AssistError error={t.error} />}
      {a && (
        <>
          <AnswerBlock a={a} scope={scope} />
          <details open={last} style={{ marginTop: 8 }}>
            <summary className="muted" style={{ cursor: "pointer", fontSize: 13 }}>
              Sources ({a.sources.length}): {["D", "M", "S"].map((k) => `${a.sources.filter((s) => s.label.startsWith(k)).length} ${k}`).join(" · ")}
            </summary>
            <div style={{ marginTop: 8 }}>
              <SourceList a={a} scope={scope} />
            </div>
          </details>
        </>
      )}
    </div>
  );
}

function Thread() {
  const [params, setParams] = useSearchParams();
  const conv = params.get("c");
  const [turns, setTurns] = useState<Turn[]>([]);
  const [loadError, setLoadError] = useState<Error | null>(null);
  const [question, setQuestion] = useState(params.get("q") ?? "");
  const [asOf, setAsOf] = useState("");
  const [allowRecipes, setAllowRecipes] = useState(true);
  const [sqlOn, setSqlOn] = useState(false); // the server allows model-written SQL (health)
  const [allowSql, setAllowSql] = useState(true);
  const own = useRef<string | null>(null); // the conversation this page started: no need to reload it
  const bottom = useRef<HTMLDivElement>(null);
  const busy = turns.some((t) => t.pending);

  useEffect(() => {
    let live = true;
    assistHealth().then((h) => live && setSqlOn(!!h.sql?.enabled), () => undefined);
    return () => {
      live = false;
    };
  }, []);

  // a conversation from the URL: its messages, then the analysis of each answer
  useEffect(() => {
    if (!conv) {
      setTurns([]);
      setLoadError(null);
      return;
    }
    if (conv === own.current) return;
    let live = true;
    setLoadError(null);
    assist.conversation(conv).then(
      async (c) => {
        const out: Turn[] = [];
        let q: string | null = null;
        for (const m of c.messages) {
          if (m.role === "user") q = m.text;
          else if (m.analysis_id) {
            out.push({ key: m.analysis_id, question: q ?? "", asOf: null, startedAt: 0, pending: true });
            q = null;
          }
        }
        if (live) setTurns(out);
        const loaded = await Promise.all(
          out.map((t) => assist.analysis(t.key).then((analysis) => ({ ...t, pending: false, analysis }), (error: Error) => ({ ...t, pending: false, error }))),
        );
        if (live) setTurns(loaded);
      },
      (e: Error) => live && setLoadError(e),
    );
    return () => {
      live = false;
    };
  }, [conv]);

  const send = () => {
    const text = question.trim();
    if (!text || busy) return;
    const key = `t${Date.now()}`;
    const iso = asOf ? localToIso(asOf) : null;
    setTurns((ts) => [...ts, { key, question: text, asOf: iso, pending: true, startedAt: Date.now() }]);
    setQuestion("");
    window.setTimeout(() => bottom.current?.scrollIntoView({ behavior: "smooth", block: "end" }), 50);
    assist
      .ask({
        question: text,
        conversation_id: conv ?? undefined,
        as_of: iso ?? undefined,
        allow_recipe_runs: allowRecipes,
        allow_sql: sqlOn ? allowSql : undefined,
      })
      .then(
        (analysis) => {
          setTurns((ts) => ts.map((t) => (t.key === key ? { ...t, pending: false, analysis } : t)));
          if (analysis.conversation_id && analysis.conversation_id !== conv) {
            own.current = analysis.conversation_id;
            const next = new URLSearchParams(params);
            next.set("c", analysis.conversation_id);
            next.delete("q");
            setParams(next, { replace: true });
          }
        },
        (error: Error) => {
          setTurns((ts) => ts.map((t) => (t.key === key ? { ...t, pending: false, error } : t)));
          setQuestion((q) => q || text); // keep the question to retry
        },
      );
  };

  const onKey = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      send();
    }
  };

  const restart = () => {
    own.current = null;
    setTurns([]);
    setParams({});
  };

  return (
    <>
      {loadError && <AssistError error={loadError} />}
      {conv && (
        <p className="muted" style={{ fontSize: 13, marginTop: 0 }}>
          Conversation <code>{conv.slice(0, 8)}</code> · follow-up questions are read with the earlier ones ·{" "}
          <button className="link" onClick={restart}>start a new conversation</button>
        </p>
      )}
      <div className="thread">
        {turns.map((t, i) => <TurnView key={t.key} t={t} last={i === turns.length - 1} />)}
      </div>
      {!turns.length && !conv && (
        <div className="panel">
          <p style={{ margin: "0 0 6px" }}>Ask about the pipelines and their data. For example:</p>
          <div className="row">
            {[
              "How reliable was P1 in the last 30 days?",
              "Which quarantine rules caught the most rows this week?",
              "Show account balances by month",
              "Which banks grew assets fastest last quarter?",
              "How do I backfill a DAG?",
            ].map((q) => (
              <button key={q} onClick={() => setQuestion(q)}>{q}</button>
            ))}
          </div>
          <p className="note">
            Every answer cites its evidence: <strong>D</strong> raw query rows, <strong>M</strong> processed analytics (recipe marts), <strong>S</strong> document
            passages, each stamped with when it was read and how fresh its data was. Past answers are under <Link to="/analyses">Analyses</Link>.
          </p>
        </div>
      )}
      <div ref={bottom} />
      <div className="panel askbox" style={{ marginTop: 14 }}>
        <label htmlFor="ask-q" className="muted" style={{ fontSize: 12.5 }}>
          {conv ? "Follow-up question" : "Question"} · Enter sends, Shift+Enter adds a line
        </label>
        <textarea
          id="ask-q"
          value={question}
          maxLength={2000}
          placeholder={conv ? "Ask a follow-up…" : "e.g. How reliable was P1 in the last 30 days?"}
          onChange={(e) => setQuestion(e.target.value)}
          onKeyDown={onKey}
          disabled={busy}
          autoFocus
        />
        <div className="filters" style={{ marginTop: 6 }}>
          <label title="Answer as the data stood at this time (Dubai time): later runs and rows are hidden">
            as of
            <input type="datetime-local" value={asOf} onChange={(e) => setAsOf(e.target.value)} />
            {asOf ? <button type="button" className="link" onClick={() => setAsOf("")}>now</button> : <span className="muted">now</span>}
          </label>
          <label title="Allow the agent to run an analytics recipe (it reuses a stored run with the same inputs when there is one)">
            <input type="checkbox" checked={allowRecipes} onChange={(e) => setAllowRecipes(e.target.checked)} /> Allow recipe runs
          </label>
          {sqlOn && (
            <label title="When no named query or recipe fits, let the assistant write its own read-only SQL (checked, run read-only, PII masked, marked Model-written SQL)">
              <input type="checkbox" checked={allowSql} onChange={(e) => setAllowSql(e.target.checked)} /> Allow model-written SQL
            </label>
          )}
          <span className="muted" style={{ fontSize: 12 }}>{question.length}/2000</span>
          <span style={{ marginLeft: "auto" }} />
          <button className="primary" onClick={send} disabled={busy || !question.trim()}>{busy ? "Analysing…" : "Ask"}</button>
        </div>
      </div>
    </>
  );
}

export default function Ask() {
  return (
    <>
      <div className="page-head">
        <div>
          <h2>Ask</h2>
          <p className="lede">
            Questions answered from the warehouse and the docs. Each answer is an analysis: its plan, the raw numbers and processed analytics it
            read, the passages it quoted, the checks of every figure, and the times that say how fresh it is.
          </p>
        </div>
        <div className="right"><HealthLine /></div>
      </div>
      <AssistGate>
        <Thread />
      </AssistGate>
    </>
  );
}

