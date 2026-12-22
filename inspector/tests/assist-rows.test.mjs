// Unit tests of the assist pages' pure helpers (src/components/assist/rows.ts): the compare diff layout, the chart
// detection and the answer-text parsing. No browser, no dependencies: `npm test` (Node 22, built-in test runner and
// type stripping). The React pages themselves are checked by `npm run typecheck` and `npm run build`.
import assert from "node:assert/strict";
import { test } from "node:test";

import { answerParts, cellText, chartData, chartPlan, diffTable, issueText } from "../src/components/assist/rows.ts";

test("diffTable: key columns first, added then changed then removed", () => {
  const diff = {
    key: ["run_id"],
    added: [{ run_id: 15, status: "succeeded", rows_written: 42 }],
    removed: [{ run_id: 8, status: "succeeded", rows_written: 1 }],
    changed: [{ key: { run_id: 10 }, cells: { status: { old: "succeeded", new: "failed" }, return_code: { old: 0, new: 4 } } }],
    counts: { added: 1, removed: 1, changed: 1, unchanged: 8 },
    partial: false,
  };
  const t = diffTable(diff);
  assert.deepEqual(t.columns, ["run_id", "status", "rows_written", "return_code"]);
  assert.deepEqual(t.rows.map((r) => r.kind), ["added", "changed", "removed"]);
  const changed = t.rows[1];
  assert.deepEqual(changed.cells, { run_id: 10, status: "failed", return_code: 4 });
  assert.deepEqual(changed.changes.status, { old: "succeeded", new: "failed" });
  assert.equal(changed.cells.rows_written, undefined, "unchanged cells of a changed row are not invented");
});

test("diffTable: composite key and no changes", () => {
  const t = diffTable({ key: ["pipeline_id", "day"], added: [], removed: [], changed: [], counts: { added: 0, removed: 0, changed: 0, unchanged: 7 }, partial: false });
  assert.deepEqual(t.columns, ["pipeline_id", "day"]);
  assert.equal(t.rows.length, 0);
});

test("chartPlan: one row per day makes one series of the numeric measures", () => {
  const cols = ["pipeline_id", "day", "runs", "success_rate", "last_run_id"];
  const rows = [["p1", "2026-12-17", 1, 100], ["p1", "2026-12-16", 2, 50]].map((r) => [...r, 9]);
  const plan = chartPlan(cols, rows);
  assert.deepEqual(plan, { x: "day", measures: ["runs", "success_rate"], group: null });
  const data = chartData(cols, rows, plan, "runs");
  assert.deepEqual(data.x, ["2026-12-16", "2026-12-17"], "x sorted");
  assert.deepEqual(data.series, [{ label: "runs", values: [2, 1] }]);
});

test("chartPlan: several rows per x split by a small text column", () => {
  const cols = ["product", "month_start", "complaints"];
  const rows = [["card", "2026-09-01", 3], ["loan", "2026-09-01", 5], ["card", "2026-10-01", 4]];
  const plan = chartPlan(cols, rows);
  assert.equal(plan.group, "product");
  const data = chartData(cols, rows, plan, "complaints");
  assert.deepEqual(data.series, [
    { label: "card", values: [3, 4] },
    { label: "loan", values: [5, null] },
  ]);
});

test("chartPlan: no time column, no measure, or no honest grouping gives no chart", () => {
  assert.equal(chartPlan(["run_id", "status"], [[1, "ok"]]), null);
  assert.equal(chartPlan(["day", "status"], [["2026-12-01", "ok"]]), null);
  const many = Array.from({ length: 8 }, (_, i) => [`bank${i}`, "2026Q3", i]);
  assert.equal(chartPlan(["bank_name", "quarter", "assets_aed"], many), null, "8 banks per quarter is too many lines");
  assert.equal(chartPlan(["day", "runs"], []), null);
});

test("answerParts: label chips, grouped labels and unsupported figures", () => {
  const parts = answerParts("Run 12 wrote 120 rows [D1] and 12.5% failed [D1, M2].", ["12", "12.5%"]);
  assert.deepEqual(parts, [
    { text: "Run " },
    { figure: "12" },
    { text: " wrote 120 rows " },
    { labels: ["D1"] },
    { text: " and " },
    { figure: "12.5%" },
    { text: " failed " },
    { labels: ["D1", "M2"] },
    { text: "." },
  ]);
});

test("answerParts: plain text stays whole", () => {
  assert.deepEqual(answerParts("No figures here."), [{ text: "No figures here." }]);
  assert.deepEqual(answerParts(""), []);
});

test("cellText and issueText", () => {
  assert.equal(cellText("2026-12-16T10:17:30.278824+00:00", "started_at"), "2026-12-16 10:17:30 UTC");
  assert.equal(cellText("2026-12-16T10:17:30+04:00", "started_at"), "2026-12-16T10:17:30+04:00", "other offsets as stored");
  assert.equal(cellText(1836250000, "assets_aed"), "1,836,250,000");
  assert.equal(cellText(1001, "cert"), "1001");
  assert.equal(cellText(null, "x"), "null");
  assert.equal(issueText("unsupported_figure:12.5"), "figure 12.5 is not in the evidence");
});
