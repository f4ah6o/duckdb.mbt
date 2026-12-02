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
//   * a file whose PASS count dropped into UNSUPPORTED. A pass that becomes unsupported means a
//     refusal was scored as a pass, so it is a regression unless the classification itself was
//     fixed. It is never recorded silently: --allow-pass-drop=<name> (repeatable) overrides
//     one named file, and every override belongs in the commit message with the evidence that
//     the pass it removes was a refusal.
//   * a file whose PASS count dropped into SKIP for any reason except the corpus's own
//     `require <gate>` platform gate. A skip is not evidence in either direction, so only that
//     gate may absorb a pass, and the recorder names the gate it accepted. This one has no
//     override: a skip that is not a gate would hide a lost pass behind a bucket nobody judges.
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
// The vendored SQLLogicTest sources the corpus was ingested from. Only read to name the
// `require <gate>` argument: the ingest records the directive name, not its argument.
const CORPUS_SOURCE = "tests/sqllogictest";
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
  // Which skip reason absorbed a step, per file. A pass becoming a skip is only allowed for
  // the `require` gate, so the reason has to be data, not something inferred from the totals.
  const skipReasons = new Map();
  for (const line of lines) {
    if (!line.startsWith("SLTFILESKIP\t")) continue;
    const parts = line.split("\t");
    if (parts.length !== 4) fail("malformed SLTFILESKIP line: " + line);
    const count = Number(parts[2]);
    if (!Number.isInteger(count) || count <= 0) {
      fail("SLTFILESKIP has a non-positive count: " + line);
    }
    const perFile = skipReasons.get(parts[1]) || [];
    perFile.push({ reason: parts[3], count });
    skipReasons.set(parts[1], perFile);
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
  return { rows: validate(rows, "measurement"), totals, skipReasons };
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
    "  \"note\": \"Accepted per-file SQLLogicTest classification. The generated MoonBit module renders this file; CI re-renders it. The recorder refuses a nonzero mismatch, a pass that became UNSUPPORTED, and a pass absorbed by any skip reason other than the require gate.\",",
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

// The `require <gate>` directive is the corpus's own platform/extension gate. The ingest
// records only the directive name ("require"), so the argument is read from the vendored
// source: the recorder has to name the gate it accepted, and "require" alone would not say
// which platform the file assumed.
function requireGates(name) {
  const source = CORPUS_SOURCE + "/" + name;
  if (!existsSync(source)) return [];
  const gates = [];
  for (const line of readFileSync(source, "utf8").split("\n")) {
    const directive = line.trim();
    if (directive.startsWith("require ")) gates.push(directive);
  }
  return gates;
}

function gateSummary(name) {
  const gates = requireGates(name);
  return gates.length > 0 ? gates.join(" + ") : "require";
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
    // Where did each lost pass go? The two destinations are judged differently on purpose:
    //   * UNSUPPORTED -- a refusal was being scored as a pass. Still a regression, still
    //     refused, and only a deliberate --allow-pass-drop may record it.
    //   * SKIP -- not evidence in either direction, so acceptable ONLY when the corpus's own
    //     `require <gate>` says the steps were never runnable here, and the gate is named.
    // A pass can only leave for one of those two: mismatch is pinned at 0 on both sides, so a
    // file's four counters always sum to the same constant step count.
    const regressions = [];
    const hidden = [];
    const allowed = [];
    const gated = [];
    for (const row of measured.rows) {
      const old = before.get(row.name);
      if (!old || row.pass >= old.pass) continue;
      const entry = {
        name: row.name,
        pass: old.pass + " -> " + row.pass,
        lost: old.pass - row.pass,
        unsupported: row.unsupported - old.unsupported,
        skip: row.skip - old.skip,
        nonGate: (measured.skipReasons.get(row.name) || []).filter(
          (reason) => reason.reason !== "require",
        ),
      };
      if (entry.skip > 0 && entry.nonGate.length > 0) hidden.push(entry);
      else if (entry.unsupported > 0) (allow.has(row.name) ? allowed : regressions).push(entry);
      else if (entry.skip > 0) gated.push(entry);
      else hidden.push(entry);
    }
    if (hidden.length > 0) {
      console.error("slt_expectations: refusing a pass drop that no judged bucket explains, in " +
        hidden.length + " file(s):");
      for (const entry of hidden) {
        const why = entry.nonGate.length > 0
          ? "absorbed by skip reason(s) " + entry.nonGate
              .map((reason) => JSON.stringify(reason.reason) + " x" + reason.count).join(", ")
          : "no bucket grew (unsupported " + (entry.unsupported >= 0 ? "+" : "") + entry.unsupported +
            ", skip " + (entry.skip >= 0 ? "+" : "") + entry.skip + ")";
        console.error("  " + entry.name + ": pass " + entry.pass + ", " + why);
      }
      fail("a skip is not evidence, so only the corpus's `require <gate>` may absorb a pass; " +
        "this drop has no such gate and --allow-pass-drop does not cover it");
    }
    if (regressions.length > 0) {
      console.error("slt_expectations: refusing to record a pass drop into UNSUPPORTED in " +
        regressions.length + " file(s):");
      for (const entry of regressions) {
        console.error("  " + entry.name + ": pass " + entry.pass + ", unsupported +" +
          entry.unsupported);
      }
      fail("a PASS that became UNSUPPORTED is a refusal that used to be scored as a pass; that " +
        "is a regression unless the classification itself was fixed. Verify each file, then " +
        "re-run with --allow-pass-drop=<name> for that exact file and name the evidence in the " +
        "commit");
    }
    for (const entry of gated) {
      console.log("require gate absorbed a pass drop: " + entry.name + " pass " + entry.pass +
        ", skip +" + entry.skip + " (" + gateSummary(entry.name) + ")");
    }
    for (const entry of allowed) {
      console.log("allowed pass drop (--allow-pass-drop): " + entry.name + " pass " +
        entry.pass + ", unsupported +" + entry.unsupported);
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
