#!/usr/bin/env node
// Verify that every handoff .expected file is still what the pinned DuckDB answers.
//
// Why: an expected output copied by hand is a memory, not an oracle. This check runs the .sql
// through @duckdb/node-api (2.0.1) and compares the text row for row, so the contract cannot rot
// while the engine changes.

import { readFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { DuckDBInstance } = require("@duckdb/node-api");

const dir = "docs/handoffs";
const files = readdirSync(dir).filter((name) => name.endsWith(".sql")).sort();
if (files.length === 0) throw new Error("no handoff scripts in " + dir);

const instance = await DuckDBInstance.create(":memory:");
const failures = [];
for (const file of files) {
  const sql = readFileSync(`${dir}/${file}`, "utf8")
    .split("\n")
    .filter((line) => !line.trimStart().startsWith("--"))
    .join("\n")
    .trim()
    .replace(/;\s*$/, "");
  if (!sql) continue;
  const expected = readFileSync(`${dir}/${file.replace(/\.sql$/, ".expected")}`, "utf8").trimEnd();
  const connection = await instance.connect();
  try {
    const result = await connection.run(`SELECT COLUMNS(*)::VARCHAR FROM (${sql}) t`);
    const rows = await result.getRows();
    const actual = rows
      .map((row) => row.map((cell) => (cell === null ? "NULL" : String(cell))).join("|"))
      .join("\n");
    if (actual !== expected) {
      failures.push(`${file}: expected\n${expected}\n--- got\n${actual}`);
    } else {
      console.log(`ok ${file}`);
    }
  } finally {
    connection.closeSync();
  }
}
if (failures.length > 0) {
  console.error(failures.join("\n\n"));
  process.exit(1);
}
console.log(`${files.length} handoff expectations match DuckDB 2.0.1`);
