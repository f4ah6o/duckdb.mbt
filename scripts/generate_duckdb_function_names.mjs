#!/usr/bin/env node
// Generate src/engine/duckdb_function_names.mbt from the pinned DuckDB oracle.
//
// Why a generated table: the engine has to tell "a DuckDB function this engine does not
// implement" (a named refusal) from "a name DuckDB does not know at all" (a Catalog error,
// which is what select replacezxcv(...) answers). The engine's own refusal maps list only the
// gaps it has already measured; a name outside them is not evidence that DuckDB lacks the
// function. duckdb_functions() IS that evidence: it is DuckDB's own catalog of the functions
// the pinned build ships, so membership in it is the measurement.
//
// The table is DATA, not a list of implemented functions: nothing here claims support, and a
// name in it may still be refused by name elsewhere. Only the absence of a name is used, and
// absence means DuckDB 2.0.1 itself answers Catalog.
//
// Provenance: the pinned snapshot oracle is DuckDB 2.0.1 (manifests/oracle.json), and this
// script refuses to write a table from any other version -- an unpinned "duckdb" on PATH would
// silently move the boundary between "not implemented" and "does not exist".
//
// Usage:
//   node scripts/generate_duckdb_function_names.mjs
//   DUCKDB_BIN=/path/to/duckdb-2.0.1 node scripts/generate_duckdb_function_names.mjs

import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";

const EXPECTED_VERSION = "v2.0.1";
const OUTPUT = "src/engine/duckdb_function_names.mbt";
const BIN = process.env.DUCKDB_BIN || "duckdb";

const fail = (message) => {
  console.error("generate_duckdb_function_names: " + message);
  process.exit(1);
};

// Names DuckDB resolves without a row in duckdb_functions(): they are syntax-level forms, not
// catalog entries, so their absence from the query above is not evidence that they do not
// exist. Each one is measured here rather than assumed:
//   * grouping / grouping_id: `SELECT grouping(1)` is the Binder error "GROUPING statement
//     cannot be used without groups" on 2.0.1, so the name exists.
//   * try: `SELECT try(1)` answers 1 on 2.0.1.
//   * any / all / some: the quantified comparison `1 = ANY([1, 2])` answers true on 2.0.1
//     (a bare `SELECT any([1, 2])` is a Parser error, so the form is the syntax).
//   * cube / rollup: `GROUP BY CUBE(g)` and `GROUP BY ROLLUP(g)` are grouping clauses. This
//     engine's parser records the clause as a call node, so the name reaches the scalar
//     registry; calling it a Catalog error would blame the writer for a missing GROUPING SETS
//     implementation.
const BINDER_ONLY_NAMES = [
  "all",
  "any",
  "cube",
  "grouping",
  "grouping_id",
  "rollup",
  "some",
  "try",
];

function run(args) {
  return execFileSync(BIN, args, { encoding: "utf8" }).trim();
}

const version = run(["-csv", "-noheader", "-c", "SELECT version();"]).split("\n")[0];
if (!version.startsWith(EXPECTED_VERSION)) {
  fail(
    `duckdb at ${BIN} is "${version}", not the pinned ${EXPECTED_VERSION}; ` +
      "refusing to write a table from an unpinned oracle",
  );
}

const csv = run([
  "-csv",
  "-noheader",
  "-c",
  "SELECT DISTINCT lower(function_name) FROM duckdb_functions() " +
    "WHERE regexp_matches(lower(function_name), '^[a-z_][a-z0-9_]*$') ORDER BY 1;",
]);
const names = csv.split("\n").map((line) => line.trim()).filter((line) => line !== "");
if (names.length < 1000) {
  fail(`duckdb_functions() returned only ${names.length} identifier names; refusing to write`);
}
// A duplicate would mean the ORDER BY/DISTINCT disagree with the table, and the binary search
// in the engine requires a strictly sorted array.
for (let i = 1; i < names.length; i += 1) {
  if (names[i] <= names[i - 1]) fail(`names are not strictly sorted: ${names[i - 1]} / ${names[i]}`);
}

const rows = [];
for (let i = 0; i < names.length; i += 4) {
  rows.push("  " + names.slice(i, i + 4).map((name) => `"${name}"`).join(", ") + ",");
}

const source = `///|
/// The function NAMES the pinned DuckDB 2.0.1 build ships (scalar, aggregate, window, macro,
/// table and pragma entries), measured from its own catalog with
/// \`SELECT DISTINCT lower(function_name) FROM duckdb_functions()\`.
///
/// This table answers exactly one question: does the name exist in DuckDB at all? A name in it
/// may still be unimplemented here (a named refusal); a name ABSENT from it is not a DuckDB
/// function, so the binder answers DuckDB's Catalog error
/// ("Scalar Function with name <name> does not exist"). Membership claims no support: the
/// implemented set is elsewhere, and a name here that this engine cannot execute stays refused
/// with its measured feature name.
///
/// The distinction is measured, not assumed: \`duckdb_functions()\` is DuckDB's own catalog, so a
/// function this engine has not implemented yet (array_distance, uuid, variance, ...) is still
/// EVIDENCE OF EXISTENCE, and turning it into a Catalog error would make a missing
/// implementation look like a mistyped name. Only names DuckDB itself does not know
/// (replacezxcv) may take that path.
///
/// Names that DuckDB resolves without a catalog row are listed beside the table because their
/// absence from the query above is not evidence: \`grouping\`/\`grouping_id\` are binder forms,
/// \`try\` is answered by the expression binder, \`any\`/\`all\`/\`some\` spell the quantified
/// comparison, and \`cube\`/\`rollup\` open a GROUP BY clause (this engine's parser records those
/// clauses as call nodes). Every one was measured on 2.0.1 directly.
///
/// Generated by \`node scripts/generate_duckdb_function_names.mjs\` against the pinned oracle;
/// do not edit the names by hand. Measured: ${names.length} names on 2.0.1.
let duckdb_function_names : Array[String] = [
${rows.join("\n")}
]

///|
/// Names DuckDB accepts that \`duckdb_functions()\` does not list. Kept apart from the generated
/// array so a regeneration cannot drop them, and small enough to be reviewed by hand.
let duckdb_binder_only_function_names : Array[String] = [
${BINDER_ONLY_NAMES.map((name) => `  "${name}",`).join("\n")}
]

///|
/// Whether \`name\` (case-insensitive) is a function name the pinned DuckDB 2.0.1 build knows.
///
/// Used only to choose between DuckDB's Catalog error for an unknown name and this engine's
/// named refusal for a function it has not implemented. Binary search over the generated,
/// strictly sorted table; the binder-only names are checked first because they are outside it.
pub fn is_known_duckdb_function_name(name : String) -> Bool {
  let lower = name.to_lower()
  for candidate in duckdb_binder_only_function_names {
    if candidate == lower {
      return true
    }
  }
  let mut low = 0
  let mut high = duckdb_function_names.length() - 1
  while low <= high {
    let middle = (low + high) / 2
    let probe = duckdb_function_names[middle]
    // String::compare is SHORTLEX (length first, then code units), which is not the order the
    // table is in; lexical_compare is the code-unit order ORDER BY produced.
    let order = probe.lexical_compare(lower)
    if order == 0 {
      return true
    } else if order < 0 {
      low = middle + 1
    } else {
      high = middle - 1
    }
  }
  false
}
`;

writeFileSync(OUTPUT, source);
// Format the file with the project's own formatter so a regeneration reproduces the COMMITTED
// file byte for byte (the array is wrapped to the formatter's line width). Formatting only this
// file, never the whole tree: the corpus and other generated files have their own layout.
try {
  execFileSync("moon", ["fmt", OUTPUT], { encoding: "utf8" });
} catch {
  console.warn("generate_duckdb_function_names: `moon fmt` unavailable; committed layout may differ");
}
console.log(`wrote ${OUTPUT}: ${names.length} measured names + ${BINDER_ONLY_NAMES.length} binder-only`);
