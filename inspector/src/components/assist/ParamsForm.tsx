// A form generated from a pydantic JSON schema (a query's or a recipe's params_schema): one input per property by type,
// defaults filled in, optional ones (anyOf [X, null]) left empty = not sent. Datetimes are picked in Dubai time.
import { useEffect, useMemo, useState, type FormEvent, type ReactNode } from "react";

import { api, useLoad } from "../../api";
import type { JsonObject, JsonSchema } from "../../api/assist";
import { isoToLocal, localToIso } from "./common";

export interface Field {
  name: string;
  /** string, integer, number, boolean, object, array */
  type: string;
  format?: string;
  enum?: (string | number)[];
  nullable: boolean;
  required: boolean;
  default: unknown;
  description?: string;
  min?: number;
  max?: number;
  pattern?: string;
}

/** The schema's properties as fields; `anyOf [X, {type: null}]` becomes a nullable X. */
export function schemaFields(schema: JsonSchema | null | undefined): Field[] {
  const props = schema?.properties ?? {};
  const required = new Set(schema?.required ?? []);
  return Object.entries(props).map(([name, p]) => {
    const variants = p.anyOf ?? [p];
    const nullable = variants.some((v) => v.type === "null");
    const main = variants.find((v) => v.type !== "null") ?? p;
    const type = Array.isArray(main.type) ? main.type.find((t) => t !== "null") ?? "string" : main.type ?? "string";
    return {
      name,
      type,
      format: main.format,
      enum: main.enum,
      nullable,
      required: required.has(name),
      default: p.default ?? main.default,
      description: p.description ?? main.description,
      min: main.minimum,
      max: main.maximum,
      pattern: main.pattern,
    };
  });
}

type Values = Record<string, string | boolean>;

function initial(f: Field): string | boolean {
  if (f.type === "boolean") return f.default === true;
  if (f.default === null || f.default === undefined) return "";
  if (f.type === "object" || f.type === "array") return JSON.stringify(f.default);
  if (f.format === "date-time") return isoToLocal(String(f.default));
  return String(f.default);
}

/** Form values -> params: empty inputs are left out (the API applies the default); numbers and JSON parsed. */
export function toParams(fields: Field[], values: Values): { params: JsonObject; errors: Record<string, string> } {
  const params: JsonObject = {};
  const errors: Record<string, string> = {};
  for (const f of fields) {
    const v = values[f.name];
    if (f.type === "boolean") {
      if (v !== (f.default === true)) params[f.name] = v === true;
      continue;
    }
    const s = typeof v === "string" ? v.trim() : "";
    if (!s) {
      if (f.required) errors[f.name] = "required";
      continue;
    }
    if (f.type === "integer" || f.type === "number") {
      const n = Number(s);
      if (!Number.isFinite(n) || (f.type === "integer" && !Number.isInteger(n))) errors[f.name] = `not ${f.type === "integer" ? "a whole number" : "a number"}`;
      else params[f.name] = n;
    } else if (f.type === "object" || f.type === "array") {
      try {
        params[f.name] = JSON.parse(s);
      } catch {
        errors[f.name] = "not valid JSON";
      }
    } else if (f.format === "date-time") {
      params[f.name] = localToIso(s);
    } else {
      params[f.name] = s;
    }
  }
  return { params, errors };
}

function FieldInput({ f, value, set, pipelines }: { f: Field; value: string | boolean; set: (v: string | boolean) => void; pipelines: string[] }) {
  const common = { id: `p-${f.name}`, "aria-label": f.name };
  if (f.type === "boolean") return <input type="checkbox" {...common} checked={value === true} onChange={(e) => set(e.target.checked)} />;
  const s = String(value);
  if (f.enum) {
    return (
      <select {...common} value={s} onChange={(e) => set(e.target.value)}>
        {(f.nullable || !f.required) && <option value="">{f.nullable ? "any" : "default"}</option>}
        {f.enum.map((o) => <option key={String(o)} value={String(o)}>{String(o)}</option>)}
      </select>
    );
  }
  if (f.type === "integer" || f.type === "number") {
    return <input type="number" {...common} value={s} min={f.min} max={f.max} step={f.type === "integer" ? 1 : "any"} onChange={(e) => set(e.target.value)} />;
  }
  if (f.type === "object" || f.type === "array") {
    return <textarea {...common} value={s} placeholder={f.type === "object" ? '{"key": value}' : "[...]"} onChange={(e) => set(e.target.value)} />;
  }
  if (f.format === "date-time") return <input type="datetime-local" {...common} value={s} onChange={(e) => set(e.target.value)} />;
  if (f.format === "date") return <input type="date" {...common} value={s} onChange={(e) => set(e.target.value)} />;
  return (
    <input
      type="text"
      {...common}
      value={s}
      pattern={f.pattern?.replace(/^\^|\$$/g, "")}
      placeholder={f.pattern === "^\\d{4}Q[1-4]$" ? "2026Q3" : f.nullable ? "any" : undefined}
      list={f.name === "pipeline_id" && pipelines.length ? "assist-pipelines" : undefined}
      onChange={(e) => set(e.target.value)}
    />
  );
}

/**
 * The params form; `actions(params)` renders the buttons (Run, Force recompute, ...) and is given the parsed params,
 * or null while a field is invalid. Values reset when the schema changes (another query or recipe).
 */
export function ParamsForm({ schema, actions, onSubmit, note }: {
  schema: JsonSchema;
  actions: (params: JsonObject | null) => ReactNode;
  onSubmit?: (params: JsonObject) => void;
  note?: ReactNode;
}) {
  const fields = useMemo(() => schemaFields(schema), [schema]);
  const [values, setValues] = useState<Values>(() => Object.fromEntries(fields.map((f) => [f.name, initial(f)])));
  useEffect(() => setValues(Object.fromEntries(fields.map((f) => [f.name, initial(f)]))), [fields]);
  const needsPipelines = fields.some((f) => f.name === "pipeline_id");
  const pipelines = useLoad(() => (needsPipelines ? api.pipelines() : Promise.resolve({ items: [] })), [needsPipelines]);
  const ids = (pipelines.data?.items ?? []).map((p) => p.pipeline_id);
  const { params, errors } = toParams(fields, values);
  const ok = Object.keys(errors).length === 0;
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (ok) onSubmit?.(params);
  };
  return (
    <form onSubmit={submit}>
      {fields.length ? (
        <div className="pform">
          {fields.map((f) => (
            <label key={f.name} className={f.type === "boolean" ? "check" : undefined} title={f.description}>
              {f.type === "boolean" ? (
                <>
                  <FieldInput f={f} value={values[f.name] ?? ""} set={(v) => setValues((s) => ({ ...s, [f.name]: v }))} pipelines={ids} />
                  <span className="name">{f.name}</span>
                </>
              ) : (
                <>
                  <span>
                    <span className="name">{f.name}</span>
                    {f.required && <span className="req" title="required"> *</span>}
                    <span className="hint"> · {f.format ?? f.type}{f.format === "date-time" ? " (Dubai)" : ""}{f.min != null || f.max != null ? ` ${f.min ?? ""}–${f.max ?? ""}` : ""}</span>
                  </span>
                  <FieldInput f={f} value={values[f.name] ?? ""} set={(v) => setValues((s) => ({ ...s, [f.name]: v }))} pipelines={ids} />
                  {errors[f.name] ? <span className="hint s-fail">{errors[f.name]}</span> : f.description ? <span className="hint">{f.description}</span> : null}
                </>
              )}
            </label>
          ))}
        </div>
      ) : (
        <p className="muted">No params.</p>
      )}
      {needsPipelines && ids.length > 0 && (
        <datalist id="assist-pipelines">{ids.map((p) => <option key={p} value={p} />)}</datalist>
      )}
      <div className="row">
        {actions(ok ? params : null)}
        {note}
      </div>
    </form>
  );
}
