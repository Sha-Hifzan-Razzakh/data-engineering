// Unit tests of the Assist API client (src/api/assist.ts) against a mocked global fetch: the URLs and query strings each
// call builds, the bodies and headers of the POSTs (X-Assist-Caller on recipe runs), the error envelope turned into an
// ApiError, and the 404 / 503 tests the pages use to show "not enabled" and "not available". `npm test` (Node 22).
// assist.ts is TypeScript written for Vite, so tests/vite-hooks.mjs bridges the gaps (extensionless imports,
// import.meta.env, import.meta.glob); the module is imported after the hooks are registered.
import assert from "node:assert/strict";
import { register } from "node:module";
import { afterEach, beforeEach, test } from "node:test";

register(new URL("./vite-hooks.mjs", import.meta.url));
globalThis.__VITE_ENV__ = {}; // not fixture mode: every call goes to fetch

const { ApiError } = await import("../src/api.ts");
const { ASSIST_API, CALLER_HEADER, FREE_SQL, assist, generatedSql, isNotMounted, isUnavailable, request } = await import("../src/api/assist.ts");

/** Every fetch call, and the response the next one gets. */
let calls = [];
let reply = () => json(200, {});

function json(status, body, statusText = "") {
  return new Response(body === undefined ? null : JSON.stringify(body), {
    status,
    statusText,
    headers: { "Content-Type": "application/json" },
  });
}

beforeEach(() => {
  calls = [];
  reply = () => json(200, { ok: true });
  globalThis.fetch = async (url, init = {}) => {
    calls.push({ url: String(url), method: init.method, headers: init.headers ?? {}, body: init.body });
    return reply(url, init);
  };
  delete globalThis.localStorage;
});

afterEach(() => {
  delete globalThis.fetch;
});

function last() {
  assert.ok(calls.length > 0, "fetch was called");
  return calls[calls.length - 1];
}

// ---------------------------------------------------------------- URLs and query strings
test("GETs go under /api/v1/assist with their path", async () => {
  await assist.health();
  assert.equal(last().url, `${ASSIST_API}/health`);
  assert.equal(last().method, "GET");
  assert.equal(last().body, undefined);
  assert.equal(last().headers.Accept, "application/json");
  assert.equal(last().headers["Content-Type"], undefined, "no body, no content type");

  await assist.queries();
  assert.equal(last().url, "/api/v1/assist/queries");
  await assist.recipes();
  assert.equal(last().url, "/api/v1/assist/recipes");
});

test("analyses: filters become the query string; empty and null values are left out", async () => {
  await assist.analyses({ q: "P1 reliability", status: "answered", pipeline_id: "", run_id: 2841, from: "2026-12-01", to: undefined, page: 2, page_size: 25 });
  const u = new URL(last().url, "http://x");
  assert.equal(u.pathname, "/api/v1/assist/analyses");
  assert.deepEqual(Object.fromEntries(u.searchParams), { q: "P1 reliability", status: "answered", run_id: "2841", from: "2026-12-01", page: "2", page_size: "25" });
  assert.match(last().url, /q=P1\+reliability/, "URLSearchParams encoding");

  await assist.analyses({});
  assert.equal(last().url, "/api/v1/assist/analyses", "no params, no ?");
});

test("ids and names are path-encoded", async () => {
  await assist.analysis("a b/c");
  assert.equal(last().url, "/api/v1/assist/analyses/a%20b%2Fc");
  await assist.compare("x/1", "y?2");
  assert.equal(last().url, "/api/v1/assist/analyses/x%2F1/compare/y%3F2");
  await assist.conversation("c#1");
  assert.equal(last().url, "/api/v1/assist/conversations/c%231");
  await assist.recipeRuns("run_reliability_daily", { page: 3, page_size: 10 });
  assert.equal(last().url, "/api/v1/assist/recipes/run_reliability_daily/runs?page=3&page_size=10");
  await assist.mart("quarantine_trend", { recipe_run_id: 7 });
  assert.equal(last().url, "/api/v1/assist/marts/quarantine_trend?recipe_run_id=7");
  await assist.mart("quarantine_trend", { recipe_run_id: "" });
  assert.equal(last().url, "/api/v1/assist/marts/quarantine_trend", "an empty run id means the latest");
});

// ---------------------------------------------------------------- POSTs
test("ask, rerun and query runs POST JSON", async () => {
  await assist.ask({ question: "How reliable was P1?", as_of: "2026-12-18", allow_recipe_runs: false });
  let c = last();
  assert.equal(c.url, "/api/v1/assist/ask");
  assert.equal(c.method, "POST");
  assert.equal(c.headers["Content-Type"], "application/json");
  assert.deepEqual(JSON.parse(c.body), { question: "How reliable was P1?", as_of: "2026-12-18", allow_recipe_runs: false });
  assert.equal(c.headers[CALLER_HEADER], undefined, "only recipe runs say who called");

  await assist.rerun("abc");
  c = last();
  assert.equal(c.url, "/api/v1/assist/analyses/abc/rerun");
  assert.equal(c.method, "POST");
  assert.equal(c.body, undefined);

  await assist.runQuery("run_list", { days: 14, pipeline_id: "e1_p1_core_banking" });
  c = last();
  assert.equal(c.url, "/api/v1/assist/queries/run_list/run");
  assert.deepEqual(JSON.parse(c.body), { params: { days: 14, pipeline_id: "e1_p1_core_banking" } });
});

test("model-written SQL: schema GET, generate and run POST JSON, allow_sql on ask", async () => {
  await assist.sqlSchema();
  assert.equal(last().url, "/api/v1/assist/sql/schema");
  assert.equal(last().method, "GET");

  await assist.sqlGenerate({ question: "How many entities per load type?", as_of: "2026-12-18T00:00:00+04:00" });
  let c = last();
  assert.equal(c.url, "/api/v1/assist/sql/generate");
  assert.equal(c.method, "POST");
  assert.deepEqual(JSON.parse(c.body), { question: "How many entities per load type?", as_of: "2026-12-18T00:00:00+04:00" });

  await assist.sqlRun({ sql: "SELECT 1 FROM ctl.run", question: "q" });
  c = last();
  assert.equal(c.url, "/api/v1/assist/sql/run");
  assert.deepEqual(JSON.parse(c.body), { sql: "SELECT 1 FROM ctl.run", question: "q" });

  await assist.ask({ question: "q", allow_sql: true });
  assert.deepEqual(JSON.parse(last().body), { question: "q", allow_sql: true });
});

test("generatedSql: only free_sql sources and results carry model-written SQL", () => {
  assert.equal(FREE_SQL, "free_sql");
  assert.equal(generatedSql({ name: "free_sql", params: { sql: "SELECT 1" } }), "SELECT 1");
  assert.equal(generatedSql({ name: "free_sql", params: {}, generated_sql: "SELECT 2" }), "SELECT 2");
  assert.equal(generatedSql({ name: "run_list", params: { sql: "SELECT 1" } }), null, "a named query is not model-written");
  assert.equal(generatedSql({ name: "free_sql", params: { sql: 3 } }), null);
});

test("recipe runs send X-Assist-Caller: ui (recorded as triggered_by ui) and reuse", async () => {
  assert.equal(CALLER_HEADER, "X-Assist-Caller");
  await assist.runRecipe("run_reliability_daily", { days: 14 });
  let c = last();
  assert.equal(c.url, "/api/v1/assist/recipes/run_reliability_daily/run");
  assert.equal(c.method, "POST");
  assert.equal(c.headers["X-Assist-Caller"], "ui");
  assert.equal(c.headers["Content-Type"], "application/json");
  assert.deepEqual(JSON.parse(c.body), { params: { days: 14 }, reuse: true });

  await assist.runRecipe("run_reliability_daily", {}, false);
  c = last();
  assert.equal(c.headers["X-Assist-Caller"], "ui");
  assert.deepEqual(JSON.parse(c.body), { params: {}, reuse: false }, "Force recompute");
});

test("the API key from this browser goes with every call", async () => {
  globalThis.localStorage = { getItem: (k) => (k === "inspector.apiKey" ? "k-123" : null) };
  await assist.health();
  assert.equal(last().headers["X-API-Key"], "k-123");
  await assist.runRecipe("freshness_sla", {});
  assert.equal(last().headers["X-API-Key"], "k-123");
  assert.equal(last().headers["X-Assist-Caller"], "ui");
  globalThis.localStorage = { getItem: () => null };
  await assist.health();
  assert.equal(last().headers["X-API-Key"], undefined);
});

test("a 2xx body is returned as parsed JSON", async () => {
  const run = { recipe_run_id: 6, last_checked_at: "2026-12-22T15:21:13+00:00", reuse_count: 2 };
  reply = () => json(200, { items: [run], total: 1, page: 1, page_size: 50 });
  const page = await assist.recipeRuns("run_reliability_daily", {});
  assert.deepEqual(page.items, [run]);
});

// ---------------------------------------------------------------- errors
test("the error envelope becomes an ApiError with its code and message", async () => {
  reply = () => json(400, { error: { code: "BAD_REQUEST", message: "days: must be at least 1" } }, "Bad Request");
  await assert.rejects(assist.runQuery("run_list", { days: 0 }), (e) => {
    assert.ok(e instanceof ApiError);
    assert.equal(e.status, 400);
    assert.equal(e.code, "BAD_REQUEST");
    assert.equal(e.message, "days: must be at least 1");
    return true;
  });

  reply = () => json(500, { error: { code: "RECIPE_FAILED", message: "run_reliability_daily: inputs truncated" } });
  await assert.rejects(assist.runRecipe("run_reliability_daily", {}), { status: 500, code: "RECIPE_FAILED", message: "run_reliability_daily: inputs truncated" });
});

test("a body that is not the envelope falls back to HTTP_<status> and the status text", async () => {
  reply = () => new Response("<html>bad gateway</html>", { status: 502, statusText: "Bad Gateway" });
  await assert.rejects(assist.health(), { status: 502, code: "HTTP_502", message: "Bad Gateway" });
  reply = () => json(401, { detail: "no" }, "Unauthorized");
  await assert.rejects(assist.health(), { status: 401, code: "HTTP_401", message: "Unauthorized" });
});

test("a network failure is ApiError 0 NETWORK", async () => {
  globalThis.fetch = async () => {
    throw new TypeError("fetch failed");
  };
  await assert.rejects(request("GET", "/health"), (e) => {
    assert.ok(e instanceof ApiError);
    assert.equal(e.status, 0);
    assert.equal(e.code, "NETWORK");
    assert.match(e.message, /Could not reach the API \(fetch failed\)/);
    return true;
  });
});

test("404 means assist is not mounted, 503 that it is mounted but unavailable", async () => {
  reply = () => json(404, { detail: "Not Found" }, "Not Found"); // the router: ASSIST_ENABLED is off
  const notMounted = await assist.health().catch((e) => e);
  assert.ok(isNotMounted(notMounted) && !isUnavailable(notMounted));

  reply = () => json(503, { error: { code: "UNAVAILABLE", message: "assist could not start: ASSIST_DSN is not set" } });
  const down = await assist.recipes().catch((e) => e);
  assert.ok(isUnavailable(down) && !isNotMounted(down));
  assert.equal(down.code, "UNAVAILABLE");
  assert.match(down.message, /ASSIST_DSN/);

  reply = () => json(503, { error: { code: "DB_UNAVAILABLE", message: "database unreachable" } });
  assert.ok(isUnavailable(await assist.analyses({}).catch((e) => e)));

  // other errors are neither, and nothing that is not an ApiError counts
  reply = () => json(500, { error: { code: "INTERNAL", message: "x" } });
  const other = await assist.health().catch((e) => e);
  assert.ok(!isNotMounted(other) && !isUnavailable(other));
  assert.ok(!isNotMounted(new Error("404")) && !isUnavailable({ status: 503 }));
});
