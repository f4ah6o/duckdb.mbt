#!/usr/bin/env node
// Record and render the per-file SQLLogicTest expectations.
//
// Why per file: the guard used to be four hand-written numbers in
// src/differential/slt_wbtest.mbt. Every feature branch rewrote those same lines, so every
// parallel merge conflicted there. A per-file pin lets a branch move only the lines of the
// files its feature touches, and two branches that touch different files merge cleanly.
//
// The two modes are the safety property, not a convenience split:
//   --record  MEASURES the corpus on js and writes tests/sqllogictest/slt_expectations.json.
//             It refuses a nonzero mismatch and a per-file pass drop, so the recorder cannot
//             turn a wrong answer or a lost pass into an "expectation".
//   --render  (default) RENDERS src/differential/slt_expectations_wbtest.mbt from that
//             committed JSON. It never runs the engine and never invents a number, so a
//             regeneration cannot bless a regression: a count can only move by editing the
//             reviewed JSON.
//
// CI runs --render and `git diff --exit-code` (staleness), while the differential test on js,
// wasm-gc, wasm and native compares every file's four counters exactly (correctness).
//
// Refusals (exit 1, nothing written):
//   * any file with mismatch > 0: a wrong answer is a defect, never an expectation.
//   * a file whose pass count would drop: no PASS has become UNSUPPORTED honestly in this
//     corpus history. --allow-pass-drop=<name> (repeatable) overrides one named file and the
//     override belongs in the commit message.
//   * a file disappearing from the pin, or an ingested file with no row.
//   * a file whose four counters do not sum to its ingested step count (cumulative.json).
//
// Usage, from the repository root:
//   node scripts/slt_expectations.mjs --record   # after an intentional count change
//   node scripts/slt_expectations.mjs --render   # after editing the JSON by hand
//   node scripts/slt_expectations.mjs            # same as --render

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";

const EXPECTATIONS = "tests/sqllogictest/slt_expectations.json";
const GENERATED = "src/differential/slt_expectations_wbtest.mbt";
const CUMULATIVE = "tests/sqllogictest/cumulative.json";
const COUNTERS = ["pass", "mismatch", "unsupported", "skip"];

const fail = (message) => {
  console.error("slt_expectations: " + message);
  process.exit(1);
};

const byName = (a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0);

// The cumulative ledger is the corpus's own statement of how many steps each file contributes.
// Summing the four buckets per file must reproduce it exactly: a step may move between
// buckets, but it may not vanish from the classification.
function loadCumulative() {
  const data = JSON.parse(readFileSync(CUMULATIVE, "utf8"));
  const steps = new Map();
  for (const file of data.files) steps.set(file.name, file.steps);
  return steps;
}

function validate(rows, context) {
  if (!Array.isArray(rows) || rows.length === 0) fail(context + ": no expectation rows");
  const cumulative = loadCumulative();
  const seen = new Map();
  for (const row of rows) {
    if (typeof row.name !== "string" || row.name === "") fail(context + ": a row has no file name");
    if (seen.has(row.name)) fail(context + ": duplicate row for " + row.name);
    seen.set(row.name, row);
    for (const key of COUNTERS) {
      if (!Number.isInteger(row[key]) || row[key] < 0) {
        fail(context + ": " + row.name + " has a non-integer " + key + " count");
      }
    }
    if (row.mismatch !== 0) {
      fail(context + ": " + row.name + " pins mismatch " + row.mismatch +
        "; mismatch must stay 0, so this is a defect to fix, not a number to record");
    }
    const total = row.pass + row.mismatch + row.unsupported + row.skip;
    if (!cumulative.has(row.name)) fail(context + ": " + row.name + " is not an ingested corpus file");
    if (total !== cumulative.get(row.name)) {
      fail(context + ": " + row.name + " has " + total + " classified steps but " +
        cumulative.get(row.name) + " are ingested; a step cannot disappear");
    }
  }
  for (const name of cumulative.keys()) {
    if (!seen.has(name)) {
      fail(context + ": no expectation row for ingested file " + name +
        "; a dropped file cannot improve the ratio");
    }
  }
  return rows.slice().sort(byName);
}

function parseMeasurements() {
  let output;
  try {
    output = execFileSync("moon", ["run", "--target", "js", "src/cmd/conformance"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
  } catch (error) {
    if (error.stdout) output = String(error.stdout);
    else throw error;
  }
  const lines = output.split("\n");
  const rows = [];
  for (const line of lines) {
    if (!line.startsWith("SLTFILE\t")) continue;
    const parts = line.split("\t");
    if (parts.length !== 6) fail("malformed SLTFILE line: " + line);
    rows.push({
      name: parts[1],
      pass: Number(parts[2]),
      mismatch: Number(parts[3]),
      unsupported: Number(parts[4]),
      skip: Number(parts[5]),
    });
  }
  const totalsLine = lines.filter((line) => line.startsWith("SQLLOGICTEST judged=")).pop();
  if (!totalsLine) fail("the conformance command printed no SQLLOGICTEST totals");
  const totals = { pass: 0, mismatch: 0, unsupported: 0, skip: 0 };
  for (const token of totalsLine.split(" ")) {
    const eq = token.indexOf("=");
    if (eq > 0) totals[token.slice(0, eq)] = Number(token.slice(eq + 1));
  }
  for (const key of COUNTERS) {
    if (!Number.isInteger(totals[key])) fail("the SQLLOGICTEST totals are missing " + key);
  }
  const sum = { pass: 0, mismatch: 0, unsupported: 0, skip: 0 };
  for (const row of rows) {
    for (const key of COUNTERS) sum[key] += row[key];
  }
  for (const key of COUNTERS) {
    if (sum[key] !== totals[key]) {
      fail("per-file " + key + " sums to " + sum[key] + " but the corpus reports " + totals[key]);
    }
  }
  return { rows: validate(rows, "measurement"), totals };
}

function writeExpectations(rows) {
  const sorted = rows.slice().sort(byName);
  const body = sorted
    .map(
      (row) =>
        "    {\"name\": " + JSON.stringify(row.name) +
        ", \"pass\": " + row.pass + ", \"mismatch\": " + row.mismatch +
        ", \"unsupported\": " + row.unsupported + ", \"skip\": " + row.skip + "}",
    )
    .join(",\n");
  const text = [
    "{",
    "  \"note\": \"Accepted per-file SQLLogicTest classification. The generated MoonBit module renders this file; CI re-renders it. The recorder refuses a nonzero mismatch or a per-file pass drop.\",",
    "  \"files\": [",
    body,
    "  ]",
    "}",
    "",
  ].join("\n");
  writeFileSync(EXPECTATIONS, text);
}

function render() {
  if (!existsSync(EXPECTATIONS)) fail("missing " + EXPECTATIONS + "; run --record first");
  const data = JSON.parse(readFileSync(EXPECTATIONS, "utf8"));
  const rows = validate(data.files, EXPECTATIONS);
  // A tuple array, one row per line, is deliberate: `moon fmt` keeps these lines exactly,
  // while a struct literal long enough to wrap gets reflowed and would make the drift check
  // fail on nothing but formatting. The shape is (file, pass, mismatch, unsupported, skip).
  const body = rows
    .map(
      (row) =>
        "    (" + JSON.stringify(row.name) + ", " + row.pass + ", " + row.mismatch +
        ", " + row.unsupported + ", " + row.skip + "),",
    )
    .join("\n");
  const text = [
    "// Generated by scripts/slt_expectations.mjs from tests/sqllogictest/slt_expectations.json.",
    "// Do not edit by hand: edit the JSON (or run the recorder) and re-render. The differential",
    "// test compares every value here exactly, and CI re-renders this file to catch a stale copy.",
    "",
    "///|",
    "/// One row per ingested file: (file, pass, mismatch, unsupported, skip). Every count is",
    "/// pinned and compared exactly by the differential test.",
    "fn slt_expected_files() -> Array[(String, Int32, Int32, Int32, Int32)] {",
    "  [",
    body,
    "  ]",
    "}",
    "",
  ].join("\n");
  writeFileSync(GENERATED, text);
  console.log("rendered " + GENERATED + " from " + rows.length + " per-file expectations");
}

function record() {
  const measured = parseMeasurements();
  const allow = new Set(
    process.argv
      .filter((arg) => arg.startsWith("--allow-pass-drop="))
      .map((arg) => arg.slice("--allow-pass-drop=".length)),
  );
  let before = new Map();
  if (existsSync(EXPECTATIONS)) {
    const previous = JSON.parse(readFileSync(EXPECTATIONS, "utf8"));
    before = new Map((previous.files || []).map((row) => [row.name, row]));
    const dropped = [];
    for (const row of measured.rows) {
      const old = before.get(row.name);
      if (old && row.pass < old.pass && !allow.has(row.name)) dropped.push(row);
    }
    if (dropped.length > 0) {
      console.error("slt_expectations: refusing to record a pass-count drop in " + dropped.length + " file(s):");
      for (const row of dropped) {
        console.error("  " + row.name + ": " + before.get(row.name).pass + " -> " + row.pass);
      }
      fail("a PASS becoming UNSUPPORTED is a regression, not an expectation; fix it, or " +
        "re-run with --allow-pass-drop=<name> for the exact file and say why in the commit");
    }
    for (const name of before.keys()) {
      if (!measured.rows.some((row) => row.name === name)) {
        fail("refusing to drop " + name + " from the pin; remove it from the corpus first");
      }
    }
  }
  writeExpectations(measured.rows);
  const after = COUNTERS.map((key) => key + " " + measured.totals[key]).join(", ");
  const previous = before.size === 0
    ? "no previous pin"
    : "was " + COUNTERS.map((key) => {
        let sum = 0;
        for (const row of before.values()) sum += row[key];
        return key + " " + sum;
      }).join(", ");
  console.log("recorded " + measured.rows.length + " files: " + after + " (" + previous + ")");
  render();
}

const args = process.argv.slice(2);
if (args.includes("--record")) {
  record();
} else {
  for (const arg of args) {
    if (arg !== "--render") fail("unknown argument " + arg);
  }
  render();
}
