#!/usr/bin/env node
// Static gates for repository rules that used to exist only as prose.
//
// These checks are cheap, offline and deterministic, so .github/workflows/agent-text.yml can
// run them on every pull request. Rules that need MoonBit, libduckdb, a browser or the GitHub
// API stay in ci.yml or are listed as deferred in docs/audit/ENFORCEMENT.md.
//
// Node standard library only. Usage: node scripts/check_repo_rules.mjs

import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { basename, join, relative, sep } from "node:path";
import { parseImports, stripComments } from "./lib/moon_pkg.mjs";

const root = process.cwd();
const errors = [];
const warnings = [];
const passes = [];

function toPosix(path) {
  return path.split(sep).join("/");
}

function relOf(full) {
  return toPosix(relative(root, full));
}

function fail(message) {
  errors.push(message);
}

function warning(message) {
  warnings.push(message);
}

function pass(message) {
  passes.push(message);
}

function walk(full) {
  const out = [];
  for (const entry of readdirSync(full, { withFileTypes: true })) {
    // Symlinked files are not walked twice; the target is checked where it really lives.
    if (entry.isSymbolicLink()) continue;
    const child = join(full, entry.name);
    if (entry.isDirectory()) out.push(...walk(child));
    else if (entry.isFile()) out.push(child);
  }
  return out;
}

function tokenHits(files, token) {
  const hits = [];
  for (const file of files) {
    const text = stripComments(readFileSync(file, "utf8"));
    if (text.indexOf(token) < 0) continue;
    const lines = text.split("\n");
    for (let i = 0; i < lines.length; i += 1) {
      if (lines[i].indexOf(token) >= 0) {
        hits.push({ file: relOf(file), line: i + 1, text: lines[i].trim() });
      }
    }
  }
  return hits;
}

const srcFiles = walk(join(root, "src"));

// 1. The DuckDB version probe is __has_include("duckdb_v2.h"); the classic API version stays
//    1.5.6 even in the 2.0 headers, so DUCKDB_API_VERSION_AT_LEAST silently answers 1.5.6.
const apiHits = tokenHits(srcFiles, "DUCKDB_API_VERSION_AT_LEAST");
if (apiHits.length > 0) {
  for (const hit of apiHits) {
    fail(hit.file + ":" + hit.line + " uses DUCKDB_API_VERSION_AT_LEAST. The classic API version stays" +
      " 1.5.6 in the 2.0 headers; detect 2.0 with __has_include of duckdb_v2.h (DUCKDB_MB_HAS_DUCKDB2).");
  }
} else {
  pass("DUCKDB_API_VERSION_AT_LEAST: absent from " + srcFiles.length + " files under src/");
}

// 2. Deprecated declarations stay in one place per package. The rule is about location, which
//    is checkable; whether a declaration should be deprecated is review judgement.
const mbtFiles = srcFiles.filter((file) => file.endsWith(".mbt"));
// An attribute is a line that starts with `#deprecated`; a comment or string that mentions the
// spelling is not a declaration and must not fail the gate.
const deprecatedHits = [];
for (const file of mbtFiles) {
  const lines = stripComments(readFileSync(file, "utf8")).split("\n");
  for (let i = 0; i < lines.length; i += 1) {
    if (/^\s*#deprecated\b/.test(lines[i])) {
      deprecatedHits.push({ file: relOf(file), line: i + 1, text: lines[i].trim() });
    }
  }
}
const misplaced = deprecatedHits.filter((hit) => basename(hit.file) !== "deprecated.mbt");
if (misplaced.length > 0) {
  for (const hit of misplaced) {
    fail(hit.file + ":" + hit.line + " uses #deprecated outside deprecated.mbt. Keep deprecated" +
      " declarations in one deprecated.mbt block per package; the check keeps a future" +
      " deprecation from scattering across files.");
  }
} else {
  const detail = deprecatedHits.length === 0
    ? "none in any .mbt file"
    : deprecatedHits.length + " occurrence(s), all in deprecated.mbt";
  pass("#deprecated: " + detail + ".");
}

// 3. Every engine package imports moonbitlang/core only.
const enginePkgs = walk(join(root, "src/engine")).filter((file) => basename(file) === "moon.pkg");
if (enginePkgs.length === 0) {
  fail("src/engine/*/moon.pkg is missing; the engine packages must declare their imports.");
} else {
  let totalImports = 0;
  let violations = 0;
  for (const enginePkg of enginePkgs) {
    const imports = parseImports(readFileSync(enginePkg, "utf8"));
    if (imports.length === 0) {
      fail(relOf(enginePkg) + ": parsed no imports; the parser or the file shape changed." +
        " Imports must stay visible to this check, or the dependency-direction rule cannot be gated.");
      violations += 1;
      continue;
    }
    totalImports += imports.length;
    for (const entry of imports) {
      if (entry.path === "moonbitlang/core" || entry.path.startsWith("moonbitlang/core/")) continue;
      violations += 1;
      fail(relOf(enginePkg) + ":" + entry.line + " imports " + JSON.stringify(entry.path) +
        ". The engine may import only moonbitlang/core: the dependency direction is" +
        " f4ah6o/duckdb -> f4ah6o/duckdb/engine, and a platform or DuckDB import would drag" +
        " libduckdb into a package that must build without it (see the engine-isolation job).");
    }
  }
  if (violations === 0) {
    pass("engine imports: " + enginePkgs.length + " engine package(s) import only moonbitlang/core (" +
      totalImports + " imports)");
  }
}

// 4. Handoffs are pairs, and a moved pair carries the fix marker.
const handoffsRoot = join(root, "docs/handoffs");
if (!existsSync(handoffsRoot)) {
  fail("docs/handoffs/ is missing; the handoff contract is part of the repository.");
} else {
  const handoffFiles = walk(handoffsRoot).map(relOf);
  const sqls = handoffFiles.filter((file) => file.endsWith(".sql")).sort();
  const expecteds = handoffFiles.filter((file) => file.endsWith(".expected")).sort();
  const sqlSet = new Set(sqls);
  const expectedSet = new Set(expecteds);
  if (sqls.length === 0) fail("docs/handoffs/ contains no .sql files; the handoff contract disappeared.");
  let paired = 0;
  for (const sql of sqls) {
    const expected = sql.slice(0, -".sql".length) + ".expected";
    if (expectedSet.has(expected)) {
      paired += 1;
    } else {
      fail(sql + ": missing " + expected + ". Every handoff script needs the recorded oracle output next to it.");
    }
  }
  for (const expected of expecteds) {
    const sql = expected.slice(0, -".expected".length) + ".sql";
    if (!sqlSet.has(sql)) {
      fail(expected + ": missing " + sql + ". An expected file is half of a pair; delete both or restore the script.");
    }
  }

  const FIXED_PREFIX = "docs/handoffs/fixed/";
  // Grandfathered while the enforcement layer landed: these five moved before the marker was
  // required and are not edited by this change. Adding the line and deleting the entry is a
  // one-line cleanup; a new fixed handoff without the line fails immediately.
  const LEGACY_MISSING_STATUS = [
    "docs/handoffs/fixed/14-string-comparison.sql",
    "docs/handoffs/fixed/18-aggregate-min-varchar.sql",
    "docs/handoffs/fixed/46-path-family.sql",
    "docs/handoffs/fixed/47-path-join-incompatible.sql",
    "docs/handoffs/fixed/48-path-join-absolute.sql",
  ];
  const legacy = new Set(LEGACY_MISSING_STATUS);
  const hasStatus = (file) => readFileSync(join(root, file), "utf8")
    .split("\n")
    .some((line) => line.startsWith("-- Status: fixed"));
  const fixedSqls = sqls.filter((file) => file.startsWith(FIXED_PREFIX));
  for (const sql of fixedSqls) {
    if (hasStatus(sql)) continue;
    if (legacy.has(sql)) {
      warning(sql + ": fixed handoff has no -- Status: fixed line; grandfathered pending a" +
        " one-line cleanup. Remove it from LEGACY_MISSING_STATUS in scripts/check_repo_rules.mjs when fixed.");
    } else {
      fail(sql + ": fixed handoff has no -- Status: fixed line. Add one that says what was fixed;" +
        " docs/handoffs/README.md requires the marker when a pair moves into fixed/.");
    }
  }
  for (const sql of LEGACY_MISSING_STATUS) {
    if (!existsSync(join(root, sql))) {
      warning(sql + ": stale LEGACY_MISSING_STATUS entry; remove it from scripts/check_repo_rules.mjs.");
    } else if (hasStatus(sql)) {
      warning(sql + ": now has a Status line; remove it from LEGACY_MISSING_STATUS in scripts/check_repo_rules.mjs.");
    }
  }
  const missingStatus = fixedSqls.filter((sql) => !hasStatus(sql)).length;
  pass("fixed handoffs: " + (fixedSqls.length - missingStatus) + " of " + fixedSqls.length + " carry -- Status: fixed");
  pass("handoffs: " + paired + " of " + sqls.length + " .sql files have their .expected pair" +
    " (" + fixedSqls.length + " fixed, " + (sqls.length - fixedSqls.length) + " open)");
}

// 5. Every file named in src/moon.pkg's targets block exists.
// A stale entry names a file nobody has: it gates nothing, and it is exactly the kind of dead
// configuration that survived four deleted PBT files before this check existed.
const srcPkgPath = join(root, "src/moon.pkg");
if (!existsSync(srcPkgPath)) {
  fail("src/moon.pkg is missing; the binding package must declare its per-target files.");
} else {
  const lines = readFileSync(srcPkgPath, "utf8").split("\n");
  let inTargets = false;
  let checked = 0;
  const missingTargets = [];
  for (const line of lines) {
    if (!inTargets && /^\s*targets:\s*\{/.test(line)) {
      inTargets = true;
      continue;
    }
    if (!inTargets) continue;
    const match = line.match(/"([^"]+\.mbt)"/);
    if (match) {
      checked += 1;
      if (!existsSync(join(root, "src", match[1]))) missingTargets.push(match[1]);
    }
    if (/^\s*\},?\s*$/.test(line)) inTargets = false;
  }
  for (const file of missingTargets) {
    fail("src/moon.pkg targets: \"" + file + "\" does not exist. A stale target entry gates nothing; delete it.");
  }
  if (checked === 0) {
    fail("src/moon.pkg: parsed no targets entries; the parser or the file shape changed.");
  } else if (missingTargets.length === 0) {
    pass("moon.pkg targets: all " + checked + " entries name existing files");
  }
}

for (const message of passes) console.log("ok " + message);
for (const message of warnings) console.log("warning: " + message);

if (errors.length > 0) {
  console.error("");
  console.error(errors.length + " repository rule violation(s):");
  for (const message of errors) console.error("  - " + message);
  console.error("The rule and the fix are documented in docs/audit/ENFORCEMENT.md.");
  process.exit(1);
}
console.log("repository rules: PASS (" + passes.length + " checks)");
