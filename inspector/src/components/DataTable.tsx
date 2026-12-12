// The one shared table: sortable columns, paging (client side, or server side via `server`), an optional column
// picker. With `urlKey`, sort, page and picked columns live in the URL so a view can be linked.
import { useMemo, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";

import { DASH } from "./format";
import { Empty } from "./ui";

export interface Column<T> {
  key: string;
  label: ReactNode;
  render?: (row: T) => ReactNode;
  /** Sort value; columns without one are not sortable. */
  sort?: (row: T) => string | number | null | undefined;
  align?: "left" | "right";
  width?: number | string;
  /** Hidden until picked in the column picker. */
  optional?: boolean;
  title?: string;
  nowrap?: boolean;
}

export interface ServerPaging {
  total: number;
  page: number;
  pageSize: number;
  onPage: (page: number) => void;
}

export function DataTable<T>(props: {
  rows: T[];
  columns: Column<T>[];
  rowKey: (row: T) => string | number;
  onRowClick?: (row: T) => void;
  rowClass?: (row: T) => string | undefined;
  urlKey?: string;
  pageSize?: number;
  server?: ServerPaging;
  picker?: boolean;
  empty?: ReactNode;
  defaultSort?: { key: string; desc?: boolean };
  className?: string;
  footNote?: ReactNode;
}) {
  const { rows, columns, urlKey } = props;
  const [params, setParams] = useSearchParams();
  const [local, setLocal] = useState<{ sort?: string; page: number; cols?: string }>({ page: 1 });
  const read = (k: string): string | undefined => (urlKey ? params.get(`${urlKey}.${k}`) ?? undefined : (local as Record<string, string | number | undefined>)[k]?.toString());
  const write = (patch: Record<string, string | undefined>) => {
    if (urlKey) {
      const next = new URLSearchParams(params);
      for (const [k, v] of Object.entries(patch)) {
        if (v === undefined || v === "") next.delete(`${urlKey}.${k}`);
        else next.set(`${urlKey}.${k}`, v);
      }
      setParams(next, { replace: true });
    } else {
      setLocal((s) => ({ ...s, ...Object.fromEntries(Object.entries(patch).map(([k, v]) => [k, k === "page" ? Number(v ?? 1) : v])) }));
    }
  };

  const sortParam = read("sort") ?? (props.defaultSort ? `${props.defaultSort.desc ? "-" : ""}${props.defaultSort.key}` : undefined);
  const sortKey = sortParam?.replace(/^-/, "");
  const desc = sortParam?.startsWith("-") ?? false;
  const picked = read("cols");
  const visible = columns.filter((c) => (picked ? picked.split(",").includes(c.key) : !c.optional));
  const [menu, setMenu] = useState(false);

  const sorted = useMemo(() => {
    const col = columns.find((c) => c.key === sortKey);
    if (!col?.sort || props.server) return rows;
    const val = col.sort;
    return [...rows].sort((a, b) => {
      const x = val(a), y = val(b);
      if (x == null && y == null) return 0;
      if (x == null) return 1;
      if (y == null) return -1;
      const r = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y));
      return desc ? -r : r;
    });
  }, [rows, columns, sortKey, desc, props.server]);

  const size = props.server?.pageSize ?? props.pageSize ?? 0;
  const page = props.server?.page ?? Math.max(1, Number(read("page") ?? 1));
  const total = props.server?.total ?? rows.length;
  const pages = size ? Math.max(1, Math.ceil(total / size)) : 1;
  const shown = props.server || !size ? sorted : sorted.slice((page - 1) * size, page * size);
  const goto = (p: number) => (props.server ? props.server.onPage(p) : write({ page: p > 1 ? String(p) : undefined }));

  const toggleCol = (key: string) => {
    const cur = new Set(visible.map((c) => c.key));
    if (cur.has(key)) cur.delete(key);
    else cur.add(key);
    const list = columns.filter((c) => cur.has(c.key)).map((c) => c.key);
    const isDefault = list.join(",") === columns.filter((c) => !c.optional).map((c) => c.key).join(",");
    write({ cols: isDefault ? undefined : list.join(",") });
  };

  return (
    <div className={props.className}>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              {visible.map((c) => {
                const on = sortKey === c.key;
                return (
                  <th
                    key={c.key}
                    className={`${c.sort && !props.server ? "sortable" : ""} ${c.align === "right" ? "num" : ""}`}
                    style={c.width ? { width: c.width } : undefined}
                    title={c.title}
                    onClick={() => c.sort && !props.server && write({ sort: on && !desc ? `-${c.key}` : on && desc ? undefined : c.key, page: undefined })}
                    aria-sort={on ? (desc ? "descending" : "ascending") : undefined}
                  >
                    {c.label}
                    {on && <span className="arrow">{desc ? "▼" : "▲"}</span>}
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {shown.map((r) => (
              <tr
                key={props.rowKey(r)}
                className={[props.onRowClick ? "link" : "", props.rowClass?.(r) ?? ""].join(" ").trim() || undefined}
                onClick={props.onRowClick ? () => props.onRowClick?.(r) : undefined}
              >
                {visible.map((c) => {
                  const v = c.render ? c.render(r) : ((r as Record<string, unknown>)[c.key] as ReactNode);
                  return (
                    <td key={c.key} className={`${c.align === "right" ? "num" : ""} ${c.nowrap ? "nowrap" : ""}`.trim() || undefined}>
                      {v ?? <span className="muted">{DASH}</span>}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!rows.length && <Empty>{props.empty ?? "No rows."}</Empty>}
      {(size > 0 && total > size) || props.picker || props.footNote ? (
        <div className="table-foot">
          <span>
            {size && total > size ? `${((page - 1) * size + 1).toLocaleString()}–${Math.min(page * size, total).toLocaleString()} of ${total.toLocaleString()}` : `${total.toLocaleString()} rows`}
            {props.footNote && <> · {props.footNote}</>}
          </span>
          <span className="row">
            {props.picker && (
              <span className="picker">
                <button onClick={() => setMenu((m) => !m)}>Columns ({visible.length}/{columns.length})</button>
                {menu && (
                  <span className="picker-menu" onMouseLeave={() => setMenu(false)}>
                    {columns.map((c) => (
                      <label key={c.key}>
                        <input type="checkbox" checked={visible.some((v) => v.key === c.key)} onChange={() => toggleCol(c.key)} />
                        {typeof c.label === "string" ? c.label : c.key}
                      </label>
                    ))}
                  </span>
                )}
              </span>
            )}
            {size > 0 && total > size && (
              <>
                <button disabled={page <= 1} onClick={() => goto(page - 1)}>Previous</button>
                <span>Page {page} of {pages}</span>
                <button disabled={page >= pages} onClick={() => goto(page + 1)}>Next</button>
              </>
            )}
          </span>
        </div>
      ) : null}
    </div>
  );
}
