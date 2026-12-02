#!/usr/bin/env node
// Verify every handoff twice: the `.expected` file must still match the pinned DuckDB 2.0.1
// oracle, and the same SQL must produce that text through this engine.
//
// Why both halves: an expected output copied by hand is a memory, not an oracle, so it is
// re-run through @duckdb/node-api. And an oracle-only check never notices that the engine is
// wrong; the engine half is what makes a handoff flip from failing to passing and what keeps a
// fixed handoff as executable regression evidence.
//
// Files under docs/handoffs/ are open defects: an engine failure is reported but does not fail
// the check, because the backlog is visible on purpose. Files under docs/handoffs/fixed/ are
// closed: an engine failure there is a regression and exits non-zero.

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { DuckDBInstance } = require("@duckdb/node-api");

const dir = "docs/handoffs";
const fixedDir = dir + "/fixed";
const roots = [dir, fixedDir].filter((root) => existsSync(root));
if (roots.length === 0) throw new Error("no handoff directory in " + dir);

const files = [];
for (const root of roots) {
  for (const name of readdirSync(root)) {
    if (name.endsWith(".sql")) files.push(root + "/" + name);
  }
}
files.sort();
if (files.length === 0) throw new Error("no handoff scripts in " + dir);

const strip = (path) =>
  readFileSync(path, "utf8")
    .split("\n")
    .filter((line) => !line.trimStart().startsWith("--"))
    .join("\n")
    .trim()
    .replace(/;\s*$/, "");

// A handoff whose upstream case is "this query must be rejected" carries
// `-- expect: error` in its script and the literal text ERROR in its .expected file. It is
// verified differently from a value handoff: the pinned oracle must reject the query, and the
// engine must reject it with a semantic error -- not by refusing to implement the construct
// (NOT_SUPPORTED) and not with an internal failure. Treating a refusal as the expected error
// would let the handoff flip to passing while the defect is still there.
const expectError = (path) =>
  readFileSync(path, "utf8")
    .split("\n")
    .some((line) => line.trim() === "-- expect: error");

const engineSemanticError = /^ERROR \[(conversion|invalid_input|binder|catalog)\]/;

const instance = await DuckDBInstance.create(":memory:");
const oracleFailures = [];
const engineFailures = [];
const openFailures = [];

for (const file of files) {
  const sql = strip(file);
  if (!sql) continue;
  const expectedPath = file.replace(/\.sql$/, ".expected");
  const expected = readFileSync(expectedPath, "utf8").trimEnd();
  const connection = await instance.connect();
  const wantsError = expectError(file);
  if (wantsError) {
    if (expected !== "ERROR") {
      oracleFailures.push(file + ": an error handoff must record ERROR as its expectation");
      connection.closeSync();
      continue;
    }
    let oracleRejected = false;
    try {
      const result = await connection.run(
        `SELECT COLUMNS(*)::VARCHAR FROM (${sql}) t`,
      );
      await result.getRows();
    } catch {
      oracleRejected = true;
    } finally {
      connection.closeSync();
    }
    if (!oracleRejected) {
      oracleFailures.push(file + ": DuckDB 2.0.1 accepted a query the handoff says it rejects");
      continue;
    }
    console.log(`oracle ok ${file}`);
    let engine;
    try {
      engine = execFileSync(
        "moon",
        ["run", "--target", "native", "src/cmd/handoff", "--", sql],
        { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
      ).trimEnd();
    } catch (error) {
      engine = "ERROR [runner] " + String(error.stderr || error.message).trim();
    }
    if (engineSemanticError.test(engine)) {
      console.log(`engine ok ${file}`);
    } else {
      const report = `${file}: expected a semantic error, engine got\n${engine}`;
      if (file.startsWith(fixedDir + "/")) {
        engineFailures.push(report);
      } else {
        openFailures.push(report);
      }
    }
    continue;
  }
  try {
    const result = await connection.run(`SELECT COLUMNS(*)::VARCHAR FROM (${sql}) t`);
    const rows = await result.getRows();
    const actual = rows
      .map((row) => row.map((cell) => (cell === null ? "NULL" : String(cell))).join("|"))
      .join("\n");
    if (actual !== expected) {
      oracleFailures.push(`${file}: expected\n${expected}\n--- oracle got\n${actual}`);
      continue;
    }
    console.log(`oracle ok ${file}`);
  } finally {
    connection.closeSync();
  }

  let engine;
  try {
    engine = execFileSync(
      "moon",
      ["run", "--target", "native", "src/cmd/handoff", "--", sql],
      { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
    ).trimEnd();
  } catch (error) {
    engine = "ERROR [runner] " + String(error.stderr || error.message).trim();
  }
  if (engine === expected) {
    console.log(`engine ok ${file}`);
  } else {
    const report = `${file}: expected\n${expected}\n--- engine got\n${engine}`;
    if (file.startsWith(fixedDir + "/")) {
      engineFailures.push(report);
    } else {
      openFailures.push(report);
    }
  }
}

for (const report of openFailures) console.error("OPEN " + report);
for (const report of engineFailures) console.error("REGRESSION " + report);
for (const report of oracleFailures) console.error(report);

if (oracleFailures.length > 0) {
  console.error(`${oracleFailures.length} handoff expectations no longer match DuckDB 2.0.1`);
  process.exit(1);
}
if (engineFailures.length > 0) {
  console.error(`${engineFailures.length} fixed handoffs regressed in the engine`);
  process.exit(1);
}
console.log(
  `${files.length} handoff expectations match DuckDB 2.0.1; ` +
    `${files.length - openFailures.length} also pass through the engine` +
    (openFailures.length > 0 ? ` (${openFailures.length} open)` : ""),
);
