#!/usr/bin/env node
// Dependency-isolation gate for the Pure engine's browser bundle.
//
// Why: the mission requires a Pure JavaScript distribution that needs no .wasm asset, no
// DuckDB, no Node built-in, and no network. Those are properties of the *artifact*, not of
// the source tree, so they are asserted on the built file and then proved by running it.
//
// A green `moon build` proves nothing about this: an accidental import of the DuckDB
// binding would still compile on the js target, because that target has a JS backend.

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { resolve } from "node:path";

const root = process.cwd();
const bundle = resolve(
  root,
  "_build/js/release/build/cmd/engine_demo/engine_demo.js",
);

if (!existsSync(bundle)) {
  console.error("missing bundle; run: moon build --target js --release src/cmd/engine_demo");
  process.exit(2);
}

const source = readFileSync(bundle, "utf8");
const violations = [];

const forbidden = [
  [/\.wasm/, "references a .wasm asset"],
  [/@duckdb\//, "imports a DuckDB JavaScript package"],
  [/duckdb-wasm/, "references duckdb-wasm"],
  [/require\(\s*['\"]node:/, "requires a node: built-in"],
  [/from\s+['\"]node:/, "imports a node: built-in"],
  [/\bfetch\s*\(/, "calls fetch"],
  [/XMLHttpRequest/, "uses XMLHttpRequest"],
  [/process\.env/, "reads process.env"],
];

for (const [pattern, description] of forbidden) {
  if (pattern.test(source)) violations.push(description);
}

if (violations.length > 0) {
  console.error("engine bundle is not isolated:");
  for (const violation of violations) console.error("  - " + violation);
  process.exit(1);
}

// Running it is the only real proof that the artifact works standalone. The golden below
// mirrors the workload in src/cmd/engine_demo/main.mbt line for line: when a demo statement
// changes there, its expected lines must change here in the same commit or this gate goes red.
const expected = [
  "pure engine demo (no duckdb, no wasm, no network)",
  "sql: select 1 as a, 2 + 3 * 4 as b, 10 / 4 as c",
  "  schema: a, b, c",
  "  a=1 | b=14 | c=2.5",
  "sql: select id, label from (values (1, 'a'), (2, NULL), (3, 'c')) as t(id, label) where id >= 2",
  "  schema: id, label",
  "  id=2 | label=NULL",
  "  id=3 | label=c",
  "sql: select null and false as a, null and true as b, null = null as c",
  "  schema: a, b, c",
  "  a=false | b=NULL | c=NULL",
  "sql: create table t (id integer, name varchar)",
  "  ok (no rows)",
  "sql: insert into t values (1, 'one'), (2, 'two')",
  "  ok (no rows)",
  "sql: select id, name from t where id > 1",
  "  schema: id, name",
  "  id=2 | name=two",
  "sql: select cast(2.9 as integer) as rounded",
  "  schema: rounded",
  "  rounded=3",
  "sql: select s.x from (select 1 as x) as s",
  "  schema: x",
  "  x=1",
  "sql: select distinct id from t",
  "  schema: id",
  "  id=1",
  "  id=2",
  "sql: select 'abc' ~ 'b' as a",
  "  error [not_supported] operator: regex match is not supported: DuckDB's ~, ~*, !~ and !~* operators need a regular-expression engine; this engine has none",
  "sql: select * from lateral (select 1) as s",
  "  error [not_supported] LATERAL is not supported: correlated FROM sources are not supported; a derived table cannot reference another source",
  "sql: select 1 % 0 as a",
  "  error [invalid_input] division by zero",
].join("\n");

const output = execFileSync(process.execPath, [bundle], { encoding: "utf8" }).trimEnd();

if (output !== expected) {
  console.error("engine bundle produced unexpected output");
  console.error("--- expected ---");
  console.error(expected);
  console.error("--- actual ---");
  console.error(output);
  process.exit(1);
}

console.log("engine bundle isolation: PASS (" + source.length + " bytes, no wasm/duckdb/node/network)");
