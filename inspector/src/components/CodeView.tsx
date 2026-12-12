// Read-only code views: YAML (the pipeline's own pipeline.yaml) and JSON (raw params), with line numbers.
import { Fragment, type ReactNode } from "react";

function yamlLine(line: string): ReactNode {
  const hash = line.search(/(^|\s)#/);
  const body = hash >= 0 ? line.slice(0, hash) : line;
  const comment = hash >= 0 ? line.slice(hash) : "";
  const m = body.match(/^(\s*(?:-\s+)?)([\w.$-]+)(:)(.*)$/);
  return (
    <>
      {m ? (
        <>
          {m[1]}
          <span className="k">{m[2]}</span>
          {m[3]}
          {m[4]}
        </>
      ) : (
        body
      )}
      {comment && <span className="c">{comment}</span>}
    </>
  );
}

function jsonLine(line: string): ReactNode {
  const m = line.match(/^(\s*)("(?:[^"\\]|\\.)*")(:\s?)(.*)$/);
  if (!m) return line;
  const val = m[4];
  return (
    <>
      {m[1]}
      <span className="k">{m[2]}</span>
      {m[3]}
      {val.startsWith('"') ? <span className="s">{val}</span> : val}
    </>
  );
}

function Lines({ lines, render, highlight }: { lines: string[]; render: (l: string) => ReactNode; highlight?: Set<number> }) {
  return (
    <div className="code" role="region" aria-label="code">
      {lines.map((l, i) => (
        <Fragment key={i}>
          <span className={`ln ${highlight?.has(i + 1) ? "hl" : ""}`}>{i + 1}</span>
          <span className={`tx ${highlight?.has(i + 1) ? "hl" : ""}`}>{l ? render(l) : " "}</span>
        </Fragment>
      ))}
    </div>
  );
}

/** YAML text with line numbers; keys tinted, comments muted. `highlight` marks 1-based line numbers. */
export function YamlView({ text, highlight }: { text: string; highlight?: number[] }) {
  return <Lines lines={text.replace(/\n$/, "").split("\n")} render={yamlLine} highlight={highlight ? new Set(highlight) : undefined} />;
}

/** Any value as pretty JSON with line numbers. */
export function JsonView({ value }: { value: unknown }) {
  return <Lines lines={JSON.stringify(value, null, 2).split("\n")} render={jsonLine} />;
}

/** 1-based line numbers of the lines that mention `needle` as a YAML value or key (e.g. an entity's name). */
export function linesMatching(text: string, re: RegExp): number[] {
  return text.split("\n").flatMap((l, i) => (re.test(l) ? [i + 1] : []));
}
