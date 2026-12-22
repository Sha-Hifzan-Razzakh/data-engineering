// App shell (spec section 3): a 232 px left nav (Overview; groups "Pipelines" and "Assist"), one route per screen, every
// selection in the URL. Screens a later PR builds show a placeholder that names the PR. The Assist screens
// (docs/assist/SPEC.md section 11) load on first use, so the Inspector's own bundle does not grow with them.
import { lazy, Suspense, useEffect, useState, type ReactElement } from "react";
import { NavLink, Route, Routes, useLocation } from "react-router-dom";

import { api, FIXTURES, getApiKey, setApiKey, useLoad } from "./api";
import { Dot, TONE_COLOR } from "./components/ui";
import { BackfillList, BackfillPage } from "./pages/Backfills";
import Entity from "./pages/Entity";
import Overview from "./pages/Overview";
import Pipeline from "./pages/Pipeline";
import Pipelines from "./pages/Pipelines";
import Placeholder from "./pages/Placeholder";
import RunReport from "./pages/RunReport";
import Quarantine from "./pages/Quarantine";
import Runs from "./pages/Runs";
import Schedules from "./pages/Schedules";

const Ask = lazy(() => import("./pages/assist/Ask"));
const Analyses = lazy(() => import("./pages/assist/Analyses"));
const Analysis = lazy(() => import("./pages/assist/Analysis"));
const Compare = lazy(() => import("./pages/assist/Compare"));
const Analytics = lazy(() => import("./pages/assist/Analytics"));
const Recipe = lazy(() => import("./pages/assist/Recipe"));
const Queries = lazy(() => import("./pages/assist/Queries"));

function Later({ children }: { children: ReactElement }) {
  return <Suspense fallback={<p className="muted">Loading…</p>}>{children}</Suspense>;
}

interface Screen {
  path: string;
  title: string;
  what: string;
  pr: string;
  element?: ReactElement;
  /** nav highlight: also the paths under it, except these (a sibling screen lives there) */
  except?: string[];
  /** detail routes under this screen (not in the nav) */
  children?: { path: string; title: string; element?: ReactElement }[];
}

const SCREENS: [string, Screen[]][] = [
  ["", [{ path: "/", title: "Overview", pr: "E1-INSP-04", element: <Overview />, what: "Runs, rows, failures, stale entities and breaches over 1, 7 or 30 days." }]],
  [
    "Pipelines",
    [
      {
        path: "/pipelines", title: "Pipelines", pr: "E1-INSP-04", element: <Pipelines />, what: "Every pipeline in ctl.pipeline with its last run, 7-day counts and schedule.",
        children: [
          { path: "/pipelines/:id", title: "Pipeline", element: <Pipeline /> },
          { path: "/pipelines/:id/entities/:entity", title: "Entity", element: <Entity /> },
        ],
      },
      {
        path: "/runs", title: "Runs", pr: "E1-INSP-04", element: <Runs />, what: "Every run, filtered by pipeline, status, mode, dates and breaches.",
        children: [{ path: "/runs/:runId", title: "Run report", element: <RunReport /> }],
      },
      { path: "/quarantine", title: "Quarantine", pr: "E1-INSP-06", element: <Quarantine />, what: "Quarantined rows by rule, with filters." },
      {
        path: "/backfills", title: "Backfills", pr: "E1-INSP-06", element: <BackfillList />, what: "Backfills from ctl.backfill and their intervals.",
        children: [{ path: "/backfills/:id", title: "Backfill", element: <BackfillPage /> }],
      },
      { path: "/schedules", title: "Schedules", pr: "E1-INSP-06", element: <Schedules />, what: "The Airflow DAGs, their tasks and the pipelines they run." },
    ],
  ],
  [
    "Assist",
    [
      { path: "/ask", title: "Ask", pr: "ASSIST-07", element: <Later><Ask /></Later>, what: "Ask about the pipelines and their data: answers that cite raw numbers, processed analytics and docs." },
      {
        path: "/analyses", title: "Analyses", pr: "ASSIST-07", element: <Later><Analyses /></Later>, what: "Every stored analysis with its time stamps, filtered by text, status, pipeline, run and dates.",
        children: [
          { path: "/analyses/:id", title: "Analysis", element: <Later><Analysis /></Later> },
          { path: "/analyses/:id/compare/:other", title: "Compare analyses", element: <Later><Compare /></Later> },
        ],
      },
      {
        path: "/analytics", title: "Analytics", pr: "ASSIST-07", element: <Later><Analytics /></Later>, what: "Recipes and their marts: run them, their run history and the rows of each run.",
        except: ["/analytics/queries"],
        children: [{ path: "/analytics/:recipe", title: "Recipe", element: <Later><Recipe /></Later> }],
      },
      { path: "/analytics/queries", title: "Raw numbers", pr: "ASSIST-07", element: <Later><Queries /></Later>, what: "The named queries: run one for the unprocessed rows and their as-of stamps." },
    ],
  ],
];

const DETAIL_PR: Record<string, string> = {
  "/pipelines/:id": "E1-INSP-05",
  "/runs/:runId": "E1-INSP-05",
  "/pipelines/:id/entities/:entity": "E1-INSP-06",
  "/backfills/:id": "E1-INSP-06",
};

type Theme = "auto" | "light" | "dark";
function useTheme(): [Theme, (t: Theme) => void] {
  const [theme, set] = useState<Theme>(() => {
    try {
      return (localStorage.getItem("inspector.theme") as Theme) || "auto";
    } catch {
      return "auto";
    }
  });
  useEffect(() => {
    const root = document.documentElement;
    if (theme === "auto") root.removeAttribute("data-theme");
    else root.setAttribute("data-theme", theme);
    try {
      localStorage.setItem("inspector.theme", theme);
    } catch {
      /* ignore */
    }
  }, [theme]);
  return [theme, set];
}

function NavFoot() {
  const [theme, setTheme] = useTheme();
  const [key, setKey] = useState(getApiKey());
  const health = useLoad(() => api.health(), []);
  const ok = health.data?.status === "ok" && health.data.db === "ok";
  return (
    <div className="nav-foot">
      <span className="row" style={{ gap: 6 }} title={health.error?.message ?? health.data?.version}>
        <Dot color={health.loading ? "var(--line)" : ok ? TONE_COLOR.ok : TONE_COLOR.fail} />
        {FIXTURES ? "Fixture data (VITE_FIXTURES=1)" : health.loading ? "Checking the API…" : ok ? `API ok · ${health.data?.version}` : `API: ${health.error?.message ?? "database unavailable"}`}
      </span>
      <label>
        Theme
        <select value={theme} onChange={(e) => setTheme(e.target.value as Theme)}>
          <option value="auto">Follow the system</option>
          <option value="light">Light</option>
          <option value="dark">Dark</option>
        </select>
      </label>
      {!FIXTURES && (
        <label title="Sent as X-API-Key when the API runs with INSPECT_API_KEY. Kept in this browser only.">
          API key (optional)
          <input
            type="password"
            value={key}
            placeholder="X-API-Key"
            onChange={(e) => setKey(e.target.value)}
            onBlur={() => {
              setApiKey(key);
              health.reload();
            }}
          />
        </label>
      )}
    </div>
  );
}

export default function App() {
  const all = SCREENS.flatMap(([, s]) => s);
  const { pathname } = useLocation();
  return (
    <div className="shell">
      <nav className="nav" aria-label="Inspector screens">
        <h1>Pipeline Inspector</h1>
        <p className="sub">Epic 1 · read only</p>
        {SCREENS.map(([group, items]) => (
          <div key={group || "top"}>
            {group && <h2>{group}</h2>}
            {items.map((s) => (
              <NavLink
                key={s.path}
                to={s.path}
                end={s.path === "/"}
                className={({ isActive }) => (isActive && !s.except?.some((p) => pathname.startsWith(p)) ? "active" : undefined)}
              >
                {s.title}
                {!s.element && <span className="later">{s.pr.replace("E1-INSP-", "I-").replace("ASSIST-", "A-")}</span>}
              </NavLink>
            ))}
          </div>
        ))}
        <NavFoot />
      </nav>
      <main className="main">
        <Routes>
          {all.map((s) => (
            <Route key={s.path} path={s.path} element={s.element ?? <Placeholder title={s.title} pr={s.pr} what={s.what} />} />
          ))}
          {all.flatMap((s) => s.children ?? []).map((c) => (
            <Route key={c.path} path={c.path} element={c.element ?? <Placeholder title={c.title} pr={DETAIL_PR[c.path]} what="A detail screen of the stack." />} />
          ))}
          <Route path="*" element={<Placeholder title="Not found" pr="no PR" what="No screen at this address." />} />
        </Routes>
      </main>
    </div>
  );
}
