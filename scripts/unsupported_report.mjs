#!/usr/bin/env node
// Generate docs/UNSUPPORTED.md and docs/unsupported.json from the engine's own refusals.
//
// Why: an UNSUPPORTED count is a number, not a plan. The engine now emits every refusal as a
// structured row (feature, file, statement), so this report groups the cases by root cause and
// ranks the root causes by how many cases implementing each one would unlock. The ranking is
// recomputed from the corpus on every run; nothing here is hand-written.

import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";

const output = execFileSync("moon", ["run", "--target", "js", "src/cmd/conformance"], {
  encoding: "utf8",
  stdio: ["ignore", "pipe", "pipe"],
});

const lines = output.split("\n");
const totals = lines.find((line) => line.startsWith("SQLLOGICTEST "));
const corpusLine = lines.find((line) => line.startsWith("SLTCORPUS "));
const manifest = JSON.parse(readFileSync("tests/sqllogictest/manifest.json", "utf8"));

const casesByFeature = new Map();
for (const line of lines) {
  if (!line.startsWith("SLTREFUSAL\t")) continue;
  const parts = line.split("\t");
  if (parts.length < 4) continue;
  const feature = parts[1];
  const file = parts[2];
  const sql = parts.slice(3).join("\t");
  if (!casesByFeature.has(feature)) casesByFeature.set(feature, []);
  casesByFeature.get(feature).push({ file, sql });
}

const rootCauses = [...casesByFeature.entries()]
  .map(([feature, cases]) => {
    const files = [...new Set(cases.map((entry) => entry.file))].sort();
    return { feature, casesUnlocked: cases.length, files, cases };
  })
  .sort((a, b) => b.casesUnlocked - a.casesUnlocked || a.feature.localeCompare(b.feature));

const field = (line, name) => {
  const match = (line || "").match(new RegExp(name + "=(\\d+)"));
  return match ? Number(match[1]) : null;
};

const corpus = {
  files: field(corpusLine, "files"),
  judged: field(totals, "judged"),
  pass: field(totals, "pass"),
  mismatch: field(totals, "mismatch"),
  unsupported: field(totals, "unsupported"),
  skip: field(totals, "skip"),
};

const pin = {
  source: manifest.source,
  tag: manifest.tag,
  commit: manifest.commit,
};

const escapeCell = (value) => value.replace(/\|/g, "\\|");


//
// Classify every refused case by root cause. The classification is derived from the cases of this
// run rather than hand-written, so a class whose cases are implemented disappears from the report
// instead of leaving a stale claim behind. The one root cause that bundles two classes is
// `scalar function`: it holds the random functions and the JSON ones, so those are split by the
// statement text.
const classOf = (feature, sql) => {
  if (feature.startsWith("statement: EXPLAIN")) return "engine-artifact";
  if (feature.startsWith("table function in FROM: pragma_storage_info()")) return "engine-artifact";
  if (feature.startsWith("table function in FROM: test_vector_types()")) return "engine-artifact";
  if (feature.startsWith("arg_max/arg_min")) return "engine-artifact";
  if (feature.startsWith("USING SAMPLE")) return "randomness";
  if (feature.startsWith("table function in FROM: histogram_values()")) return "randomness";
  if (feature.startsWith("statement: COPY")) return "file-io";
  if (feature.startsWith("statement: ATTACH/DETACH")) return "file-io";
  if (feature.startsWith("table function in FROM: read_json()")) return "file-io";
  if (feature.startsWith("scalar function")) {
    if (/json_/.test(sql)) return "json";
    if (/uuid\(|random\(/.test(sql)) return "randomness";
    return "engine-artifact";
  }
  return "other";
};
const byClass = {};
for (const entry of rootCauses) {
  // Per CASE, not per root cause: `scalar function` bundles the random functions and the JSON
  // one, and the two belong to different classes.
  for (const item of entry.cases) {
    const key = classOf(entry.feature, item.sql);
    if (!byClass[key]) byClass[key] = { cases: 0, features: new Map() };
    byClass[key].cases += 1;
    const seen = byClass[key].features.get(entry.feature) || 0;
    byClass[key].features.set(entry.feature, seen + 1);
  }
}

//
// The prose for each class. A class present in the run but missing here renders as "Not yet
// classified" so it cannot silently read as a decision.
const classLabels = {
  "engine-artifact": {
    title: "Engine artifacts",
    why: "the values describe DuckDB's own execution internals -- its plan text, its storage segments, its vector layouts, its heap tie order -- so reproducing them would copy an implementation this engine does not share",
  },
  randomness: {
    title: "Randomness",
    why: "the corpus pins DuckDB's PRNG output by seed, so answering would mean reproducing its generator stream",
  },
  "file-io": {
    title: "File I/O",
    why: "the engine is a pure in-memory SQL engine; storage, file formats and CSV/JSON readers belong to the bindings",
  },
  json: {
    title: "JSON value type",
    why: "the step's expected row holds a JSON array inside a STRUCT, so a JSON value type is a feature of its own",
  },
  other: {
    title: "Not yet classified",
    why: "a root cause this table does not know yet; it needs a measurement and a decision",
  },
};

const classRows = Object.entries(byClass).map(([key, info]) => {
  const label = classLabels[key] || classLabels.other;
  const features = [...info.features.entries()]
    .map(
      ([feature, count]) =>
        "`" +
        escapeCell(feature) +
        "`" +
        (count > 1 ? " (" + count + " cases)" : ""),
    )
    .join(", ");
  return `| ${label.title} | ${info.cases} | ${features} | ${label.why} |`;
});

const markdown = [
  "# Unsupported features",
  "",
  "Generated by `node scripts/unsupported_report.mjs` from the engine's own refusals over the",
  `ingested DuckDB SQLLogicTest files (${pin.tag}, commit \`${pin.commit.slice(0, 12)}\`; ` +
    `${corpus.files} files). Do not edit by hand.`,
  "",
  "One row is one thing to implement, not one failing statement: the row key is the feature the",
  "engine refused, and **cases unlocked** is how many judged steps implementing it would move out",
  "of UNSUPPORTED. The ranking is recomputed from the corpus on every run; every case is in",
  "`docs/unsupported.json`. A `SKIP` step is not evidence in either direction: the harness does",
  "not implement its directive, so it is excluded from the ratio rather than hidden inside it. A",
  "case carries the *first* feature the engine refused, so each count is a lower bound.",
  "",
  "```",
  totals || "SQLLOGICTEST unavailable",
  corpusLine || `SLTCORPUS files=${corpus.files}`,
  "```",
  "",
  "| Root cause | Cases unlocked | Files affected | Representative statement |",
  "|---|---|---|---|",
  ...rootCauses.map((entry) => {
    const sql = escapeCell(entry.cases[0].sql.slice(0, 160));
    return `| \`${escapeCell(entry.feature)}\` | ${entry.casesUnlocked} | ${entry.files.length} | \`${sql}\` |`;
  }),
  "",
  "",
  "## Why these remain",
  "",
  "Every row above is a construct the engine REFUSES BY NAME rather than answering a plausible",
  "wrong value. Each case is classified from this run, so a class whose cases get implemented",
  "disappears from the table instead of leaving a stale claim behind:",
  "",
  "| Class | Cases | Root causes | Why it is not implemented |",
  "|---|---|---|---|",
  ...classRows,
  "",
  "The upstream corpus is additive and version-pinned (`tests/sqllogictest/provenance.json`,",
  "`tests/sqllogictest/cumulative.json`); it is measured separately from the fixed 71-case",
  "regression corpus in `CONFORMANCE.md`.",
].join("\n") + "\n";

writeFileSync("docs/UNSUPPORTED.md", markdown);
writeFileSync(
  "docs/unsupported.json",
  JSON.stringify({ oracle: pin, corpus, rootCauses }, null, 2) + "\n",
);
console.log("wrote docs/UNSUPPORTED.md and docs/unsupported.json (" + rootCauses.length + " root causes)");
for (const entry of rootCauses) {
  console.log(`  ${entry.casesUnlocked}\t${entry.feature}`);
}
