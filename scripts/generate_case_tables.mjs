#!/usr/bin/env node
// Regenerate src/engine/case_tables.mbt and src/engine/case_oracle_wbtest.mbt.
//
// Why the tables are probed out of the oracle instead of copied from a Unicode data file: this
// engine is pinned to @duckdb/node-api 2.0.1, so the oracle's case mapping IS the
// specification. A table taken from a newer Unicode version disagrees with the pin on code
// points assigned after it; one from an older version leaves a character unmapped. Either is a
// wrong answer under a function name that promises DuckDB's, and probing the pin cannot drift
// from it by construction.
//
// What the probe establishes, all asserted here so a future oracle cannot change silently:
//
//   * upper() and lower() are Unicode SIMPLE case mappings: every one of the 1,112,064 code
//     points (minus the surrogate block, which no string can hold) maps to exactly ONE code
//     point. The FULL mappings are NOT used: upper(U+00DF LATIN SMALL LETTER SHARP S) is
//     U+1E9E, not two S characters; upper(U+0149) and upper(U+FB00) are unchanged;
//     lower(U+0130) is U+0069, not U+0069 followed by U+0307. Nothing is context-dependent:
//     lower(A-SIGMA) is alpha-sigma, not final sigma, and Turkish casing is not applied
//     (upper("i") is "I").
//   * ILIKE folds with the same SIMPLE LOWERCASE mapping applied to both operands and to the
//     ESCAPE character (DuckDB lowercases the pattern before matching). It is NOT case folding:
//     sharp-s does not match two S characters. upper() as the fold would make dotless-i match
//     "I" and final sigma match SIGMA; the oracle says both are FALSE, while dotted capital I
//     and "i" DO match (lower(U+0130)==lower(U+0069)=="i"). The whole probe of
//     chr(c) ILIKE lower(chr(c)) over every code point, and the pairwise agreement check over
//     every case-relevant code point, are what pin this down.
//   * ESCAPE strings longer than one BYTE are rejected by both LIKE and ILIKE ("Invalid escape
//     string. Escape string must be empty or one character."), so an escape character is always
//     ASCII and its fold cannot collide with a non-ASCII pattern character.
//   * the single-character wildcard matches one CODE POINT, not one byte (oracle: the two-byte
//     e-acute matches "_" but not "__").
//
// Refusals: every classification and every recorded case is validated before anything is
// written; the script exits non-zero rather than emit a table it could not verify.
//
// Usage, from the repository root:
//   node scripts/generate_case_tables.mjs
//   moon fmt src/engine/case_tables.mbt src/engine/case_oracle_wbtest.mbt
//
// The second step is part of regeneration: the formatter normalizes the layout of the emitted
// arrays, and a regeneration followed by it must leave git diff --exit-code empty.

import { DuckDBInstance } from "@duckdb/node-api";
import { writeFileSync } from "node:fs";

const TABLES = "src/engine/case_tables.mbt";
const CASES = "src/engine/case_oracle_wbtest.mbt";
const MAX_CODE_POINT = 0x10ffff;
const SURROGATE_FIRST = 0xd800;
const SURROGATE_LAST = 0xdfff;
const NL = String.fromCharCode(10);

function fail(message) {
  console.error("generate_case_tables: " + message);
  process.exit(1);
}

const db = await DuckDBInstance.create(":memory:");
const connection = await db.connect();
async function query(sql) {
  try {
    const result = await connection.runAndReadAll(sql);
    return result.getRows().map((row) => row.map((v) => (typeof v === "bigint" ? Number(v) : v)));
  } catch (error) {
    return { error: String(error.message) };
  }
}
async function rows(sql) {
  const result = await query(sql);
  if (!Array.isArray(result)) fail("query failed: " + result.error + " | " + sql);
  return result;
}

// ---- probe every code point -------------------------------------------------------------

// One row per code point a MoonBit string can hold. length() is DuckDB's CODE POINT count, so
// a full (expanding) mapping would show up as a length above 1 instead of being silently
// truncated by unicode().
const points = await rows(
  "SELECT i, unicode(upper(chr(i::INT))) AS u, length(upper(chr(i::INT))) AS ul," +
    " unicode(lower(chr(i::INT))) AS l, length(lower(chr(i::INT))) AS ll" +
    " FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST,
);
const expectedPoints = MAX_CODE_POINT + 1 - (SURROGATE_LAST - SURROGATE_FIRST + 1);
if (points.length !== expectedPoints) fail("probe returned " + points.length + " rows, expected " + expectedPoints);

const upperOf = new Map();
const lowerOf = new Map();
for (const [code, upper, upperLength, lower, lowerLength] of points) {
  if (upperLength !== 1 || lowerLength !== 1) {
    fail("U+" + code.toString(16) + " maps to " + upperLength + "/" + lowerLength + " code points: the pin uses a full, not a simple, mapping; this engine cannot reproduce it");
  }
  upperOf.set(code, upper);
  lowerOf.set(code, lower);
}
const upperPairs = points.filter(([code, upper]) => upper !== code).map(([code, upper]) => [code, upper]);
const lowerPairs = points.filter(([code, , , lower]) => lower !== code).map(([code, , , lower]) => [code, lower]);
if (upperPairs.length === 0 || lowerPairs.length === 0) fail("the probe found no case mappings at all");

function upper(code) { return upperOf.get(code); }
function lower(code) { return lowerOf.get(code); }

if (upper(0xdf) !== 0x1e9e) fail("upper(U+00DF) is U+" + upper(0xdf).toString(16) + ", not U+1E9E (simple mapping)");
if (lower(0xdf) !== 0xdf) fail("lower(U+00DF) changed");
if (upper(0x130) !== 0x130) fail("upper(U+0130) changed, so the pin no longer uses simple mappings");
if (lower(0x130) !== 0x69) fail("lower(U+0130) is U+" + lower(0x130).toString(16) + ", not U+0069 (simple mapping)");
if (upper(0x131) !== 0x49 || lower(0x131) !== 0x131) fail("dotless i is not mapped as simple Turkish-insensitive casing");
if (upper(0x3c2) !== 0x3a3 || lower(0x3c2) !== 0x3c2) fail("final sigma is not mapped as simple casing");
if (lower(0x3a3) !== 0x3c3) fail("lower(U+03A3) is not U+03C3: final-sigma context rule appeared");
if (upper(0xfb00) !== 0xfb00 || upper(0x149) !== 0x149) fail("a ligature expanded: the pin uses full uppercase for some code points");
if (upper(0x212a) !== 0x212a || lower(0x212a) !== 0x6b) fail("the Kelvin sign is not mapped as simple casing");

// Idempotence is structural for a simple mapping and is what makes one table usable by both
// upper and ILIKE's fold; assert it from the measurement rather than trusting it.
for (const [from, to] of upperPairs) if (upper(to) !== to) fail("upper is not idempotent at U+" + from.toString(16));
for (const [from, to] of lowerPairs) if (lower(to) !== to) fail("lower is not idempotent at U+" + from.toString(16));

// Context probes: the same code point must map the same way regardless of its neighbours.
const context = await rows(
  "SELECT upper(chr(223)||chr(223)) AS a, lower(chr(913)||chr(931)) AS b," +
    " upper(chr(329)) AS c, lower(chr(304)) AS d, upper(chr(305)) AS e",
);
const [contextSharpS, contextSigma, contextNapostrophe, contextIdot, contextDotless] = context[0];
if (contextSharpS !== String.fromCharCode(0x1e9e) + String.fromCharCode(0x1e9e)) fail("upper of two sharp-s characters is " + JSON.stringify(contextSharpS) + ", not the simple mapping");
if (contextSigma !== String.fromCharCode(0x3b1) + String.fromCharCode(0x3c3)) fail("lower of alpha plus SIGMA is " + JSON.stringify(contextSigma) + ": a final-sigma context rule appeared");
if (contextNapostrophe !== String.fromCharCode(0x149) || contextIdot !== "i" || contextDotless !== "I") fail("a context-dependent case rule appeared");

// ---- prove ILIKE folds with the same simple lowercase mapping ---------------------------

// Necessary condition, over EVERY code point: folding a character must land it in its own
// class. A single counterexample (a code point the oracle folds to something else) fails here.
const foldExhaustive = await rows(
  "SELECT count(*) AS n FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST +
    " AND NOT (chr(i::INT) ILIKE lower(chr(i::INT)))",
);
if (foldExhaustive[0][0] !== 0) fail(foldExhaustive[0][0] + " code points do not ILIKE their own lowercase: the ILIKE fold is not lower()");

// Sufficient direction, over every case-relevant code point: two characters match under ILIKE
// exactly when their lowercases agree. The set is every code point that upper or lower can
// reach (plus all ASCII), so a fold that merged two classes instead of lowercase would show
// up as a counterexample pair here. The percent and underscore characters are excluded as
// PATTERNS (they are wildcards), so each pair is also probed in the other direction, where
// neither side is a wildcard.
const relevant = new Set();
for (const [from, to] of upperPairs) { relevant.add(from); relevant.add(to); }
for (const [from, to] of lowerPairs) { relevant.add(from); relevant.add(to); }
for (let code = 0; code < 128; code = code + 1) relevant.add(code);
const relevantList = [...relevant].sort((a, b) => a - b);
const WILDCARD = new Set([0x25, 0x5f]);
const patternSet = relevantList.filter((code) => !WILDCARD.has(code));
const listSql = (values) => "[" + values.join(", ") + "]::INT[]";
const foldPairs = await rows(
  "WITH s(cp) AS (SELECT unnest(" + listSql(relevantList) + "))," +
    " p(cp) AS (SELECT unnest(" + listSql(patternSet) + "))" +
    " SELECT count(*) AS n FROM s, p" +
    " WHERE (chr(s.cp) ILIKE chr(p.cp)) != (lower(chr(s.cp)) = lower(chr(p.cp)))",
);
if (foldPairs[0][0] !== 0) fail(foldPairs[0][0] + " of " + (relevantList.length * patternSet.length) + " case-relevant pairs disagree with lower(): ILIKE does not fold with the simple lowercase mapping");

// The escape character is folded with the pattern (DuckDB lowercases both before matching),
// which moves a trailing-escape error. Recorded as cases below; asserted here so a future
// oracle that changes it fails loudly.
const escapeFold = await rows("SELECT 'ab' ILIKE 'aA' ESCAPE 'A' AS a");
if (escapeFold[0][0] !== false) fail("ILIKE no longer lowercases the pattern before escape detection; revisit pattern_match.mbt");
const trailingFold = await query("SELECT 'aab' ILIKE 'aaA' ESCAPE 'A'");
if (Array.isArray(trailingFold)) fail("the folded trailing escape stopped being an error");
const rawTrailing = await query("SELECT 'ab' LIKE 'aA' ESCAPE 'A'");
if (Array.isArray(rawTrailing)) fail("LIKE no longer detects the escape on the raw pattern");
for (const [label, sql] of [
  ["LIKE", "SELECT 'abc' LIKE 'abc' ESCAPE " + "'" + String.fromCharCode(0x3a3) + "'"],
  ["ILIKE", "SELECT 'abc' ILIKE 'abc' ESCAPE " + "'" + String.fromCharCode(0x3a3) + "'"],
]) {
  const refused = await query(sql);
  if (Array.isArray(refused)) fail(label + " accepts a multi-byte escape string; the engine rejects it");
}
const wildcardProbe = await rows("SELECT " + "'" + String.fromCharCode(0xe9) + "' LIKE '_' AS a, " + "'" + String.fromCharCode(0xe9) + "' LIKE '__' AS b, " + "'" + String.fromCharCode(0xe9) + "' ILIKE '_' AS c");
if (wildcardProbe[0][0] !== true || wildcardProbe[0][1] !== false || wildcardProbe[0][2] !== true) {
  fail("the single-character wildcard no longer matches one code point; revisit pattern_match.mbt");
}

console.log("case: upper " + upperPairs.length + " mappings, lower " + lowerPairs.length +
  " mappings, " + relevantList.length + " case-relevant code points, " +
  (relevantList.length * patternSet.length) + " ILIKE fold pairs");

// ---- recorded oracle cases -------------------------------------------------------------

// A seeded PRNG keeps the recorded sample reproducible: regeneration must reproduce the same
// evidence, not a different random sample.
let randomSeed = 0x9e3779b9;
function randomUnit() {
  randomSeed = (randomSeed + 0x6d2b79f5) >>> 0;
  let value = randomSeed;
  value = Math.imul(value ^ (value >>> 15), value | 1);
  value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
  return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
}
function randomChoice(list) { return list[Math.floor(randomUnit() * list.length)]; }

function sqlText(codes) {
  if (codes.length === 0) return "''";
  return codes.map((code) => "chr(" + code + ")").join(" || ");
}

// (code point, UPPER, LOWER) for every code point whose simple mapping is not the identity,
// plus a systematic sample of identity code points so "leaves everything else alone" is
// recorded too.
const mappedCodes = new Set();
for (const [from] of upperPairs) mappedCodes.add(from);
for (const [from] of lowerPairs) mappedCodes.add(from);
const pointRecords = [];
for (const code of [...mappedCodes].sort((a, b) => a - b)) pointRecords.push([code, upper(code), lower(code)]);
const mappedCount = pointRecords.length;
const identitySample = [];
for (let code = 0; code <= MAX_CODE_POINT && identitySample.length < 128; code = code + 7919) {
  if (code >= SURROGATE_FIRST && code <= SURROGATE_LAST) continue;
  if (mappedCodes.has(code)) continue;
  identitySample.push(code);
}
if (identitySample.length < 64) fail("too few identity code points to sample");
for (const code of identitySample) pointRecords.push([code, upper(code), lower(code)]);

// Multi-code-point strings: the corpus's own operands, the context probes, strings built from
// case-relevant characters, and random strings from that pool.
const pool = [0x61, 0x41, 0x7a, 0x5a, 0x30, 0xdf, 0x1e9e, 0x130, 0x131, 0x3a3, 0x3c2, 0x3c3,
  0x212a, 0xfb00, 0x149, 0x1c5, 0x1c4, 0x1c6, 0xe9, 0xc9, 0xf6, 0xd6, 0xe4, 0xc4,
  0x2c65, 0x23a, 0x212b, 0xc5, 0xe5, 0x3a9, 0x3c9, 0x410, 0x430, 0x4e2d, 0x1f600, 0x20,
  0x301];
const stringCases = [
  [0x4d, 0x6f, 0x74, 0xf6, 0x72, 0x48, 0x65, 0x61, 0x64],
  [0x52, 0xc4, 0x63, 0x6b, 0x73],
  [0x48, 0x65, 0x6c, 0x6c, 0x6f],
  [0x48, 0x75, 0x4c, 0x6c, 0x44],
  [0xe1, 0x61, 0x61, 0xe1],
  [0xf6],
  [0x53, 0x308],
  [0x3c9],
  [0x391, 0x3b1, 0x20, 0x392, 0x3b2, 0x20, 0x393, 0x3b3, 0x20, 0x394, 0x3b4, 0x20, 0x395,
    0x3b5, 0x20, 0x396, 0x3b6, 0x20, 0x20, 0x397, 0x3b7, 0x20, 0x398, 0x3b8, 0x20, 0x399,
    0x3b9, 0x20, 0x39a, 0x3ba, 0x20, 0x39b, 0x3bb, 0x20, 0x39c, 0x3bc, 0x20, 0x39d, 0x3bd,
    0x20, 0x39e, 0x3be, 0x20, 0x39f, 0x3bf, 0x20, 0x3a0, 0x3c0, 0x20, 0x3a1, 0x3c1, 0x20,
    0x3a3, 0x3c3, 0x3c2, 0x20, 0x3a4, 0x3c4, 0x20, 0x3a5, 0x3c5, 0x20, 0x3a6, 0x3c6, 0x20,
    0x3a7, 0x3c7, 0x20, 0x3a8, 0x3c8, 0x20, 0x3a9, 0x3c9],
  [0x1e9e],
  [0xdf],
  [0x130, 0x73, 0x74, 0x61, 0x6e, 0x62, 0x75, 0x6c],
  [0x131, 0x49],
  [0xfb01],
  [0x149],
  [0x1c5, 0x1c4],
  [0x212a],
  [0xc5],
  [0xe5],
  [],
];
for (let i = 0; i < 96; i = i + 1) {
  const length = 1 + Math.floor(randomUnit() * 6);
  const codes = [];
  for (let j = 0; j < length; j = j + 1) codes.push(randomChoice(pool));
  stringCases.push(codes);
}
const stringRecords = [];
for (const codes of stringCases) {
  const text = sqlText(codes);
  const upperRow = await rows("SELECT upper(" + text + ") AS u, lower(" + text + ") AS l");
  const upperCodes = [...String(upperRow[0][0])].map((ch) => ch.codePointAt(0));
  const lowerCodes = [...String(upperRow[0][1])].map((ch) => ch.codePointAt(0));
  // The engine composes one simple mapping per code point; the oracle must agree with that
  // composition, which is what makes a per-code-point table sufficient.
  const expectedUpper = codes.map((code) => upper(code));
  const expectedLower = codes.map((code) => lower(code));
  if (upperCodes.join(",") !== expectedUpper.join(",")) fail("upper of " + JSON.stringify(codes) + " is not the per-code-point composition");
  if (lowerCodes.join(",") !== expectedLower.join(",")) fail("lower of " + JSON.stringify(codes) + " is not the per-code-point composition");
  stringRecords.push([codes, upperCodes, lowerCodes]);
}

// ILIKE cases: the corpus operands, the wildcard/escape edge cases, and random pairs from the
// pool. The escape is recorded as [] = ESCAPE empty string, [-1] = no ESCAPE clause, and
// [cp] = ESCAPE chr(cp).
const ilikeCases = [];
const ilikeErrors = [];
async function ilike(text, pattern, escape) {
  const escapeSql = escape.length === 0 || escape[0] < 0 ? "" : " ESCAPE " + sqlText(escape);
  const sql = "SELECT (" + sqlText(text) + ") ILIKE (" + sqlText(pattern) + ")" + escapeSql;
  const result = await query(sql);
  if (!Array.isArray(result)) return { error: result.error };
  return { value: result[0][0] };
}
const addIlike = async (text, pattern, escape) => {
  const result = await ilike(text, pattern, escape);
  if (result.error) { ilikeErrors.push([text, pattern, escape]); return; }
  ilikeCases.push([text, pattern, escape, result.value]);
};
const codes = (text) => [...text].map((ch) => ch.codePointAt(0));
for (const [text, pattern, escape] of [
  [codes("MÜHLEISEN"), codes("mühleisen"), [-1]],
  [codes("ß"), codes("SS"), [-1]],
  [codes("ß"), codes("ẞ"), [-1]],
  [codes("ı"), codes("I"), [-1]],
  [codes("İ"), codes("i"), [-1]],
  [codes("ς"), codes("Σ"), [-1]],
  [codes("σ"), codes("Σ"), [-1]],
  [codes("öäb"), codes("Ö%B"), [-1]],
  [codes("aaÄ"), codes("A_ä"), [-1]],
  [codes("A%"), [0x61, 0x00, 0x25], [0]],
  [codes("A%"), [0x61, 0x00, 0x25], []],
  [codes("🦆"), [0x61, 0x00, 0x25], [0]],
  [codes("ab"), codes("aA"), [0x41]],
  [codes("ab"), codes("aAb"), [0x41]],
  [codes("é"), codes("_"), [-1]],
  [codes("🦆"), codes("__"), [-1]],
  [codes("a%c"), codes("a$%C"), [0x24]],
]) {
  await addIlike(text, pattern, escape);
}
const ilikePool = [0x61, 0x41, 0x62, 0x42, 0x25, 0x5f, 0x20, 0xe9, 0xc9, 0xf6, 0xd6, 0xdf,
  0x1e9e, 0x130, 0x131, 0x3a3, 0x3c3, 0x3c2, 0x212a, 0x4b, 0x6b, 0x1f600, 0x2c65, 0x23a,
  0x1c5, 0x1c4, 0x1c6, 0xfb00, 0x149];
for (let i = 0; i < 240; i = i + 1) {
  const length = 1 + Math.floor(randomUnit() * 5);
  const text = [];
  const pattern = [];
  for (let j = 0; j < length; j = j + 1) text.push(randomChoice(ilikePool));
  for (let j = 0; j < length; j = j + 1) pattern.push(randomChoice(ilikePool));
  if (randomUnit() < 0.5) {
    // Half the cases derive the pattern from the text, so the case-insensitive match has to
    // be exercised on the pairs the fold actually creates.
    pattern.length = 0;
    for (const code of text) pattern.push(randomUnit() < 0.6 ? code : randomChoice([upper(code), lower(code)]));
  }
  await addIlike(text, pattern, [-1]);
}
for (const [text, pattern, escape] of [
  [codes("aab"), codes("aaA"), [0x41]],
  [codes("a%c"), codes("a$%C"), [0x2f, 0x2f, 0x2f]],
  [codes("abc"), codes("abc"), [0x3a3]],
]) {
  const result = await ilike(text, pattern, escape);
  if (!result.error) fail("expected the oracle to refuse " + JSON.stringify([text, pattern, escape]));
  ilikeErrors.push([text, pattern, escape]);
}

if (ilikeCases.length < 200) fail("too few ILIKE cases recorded");

// ---- emit ------------------------------------------------------------------------------

function chunked(values, perLine, indent) {
  const lines = [];
  for (let i = 0; i < values.length; i = i + perLine) {
    lines.push(indent + values.slice(i, i + perLine).join(", ") + ",");
  }
  return lines;
}

const hex = (code) => "0x" + code.toString(16);

const upperNumbers = upperPairs.flatMap(([from, to]) => [hex(from), hex(to)]);
const lowerNumbers = lowerPairs.flatMap(([from, to]) => [hex(from), hex(to)]);

const tablesFile = [
  "///|",
  "/// Unicode simple case-mapping tables, probed from the pinned DuckDB 2.0.1 oracle.",
  "///",
  "/// Each table is a flat, sorted array of (from, to) code-point pairs: the pairs where the",
  "/// oracle's mapping is not the identity. They are generated by",
  "/// node scripts/generate_case_tables.mjs, which derives every pair by asking the oracle's own",
  "/// upper and lower about every code point a string can hold and refuses to write a table it",
  "/// could not classify. Do not edit this file by hand: the numbers are a measurement of the pin,",
  "/// not a copy of a Unicode data file, and the script is the only place that can reproduce them.",
  "/// moon fmt normalizes the layout, so a regeneration followed by a format run is the way to",
  "/// refresh it.",
  "///",
  "/// Measured on 2.0.1: " + upperPairs.length + " uppercase mappings and " + lowerPairs.length +
    " lowercase mappings, out of " + expectedPoints + " code points a string can hold. Every mapping",
  "/// is simple (one code point to one code point) and context-free; see the generator header.",
  "",
  "///|",
  "/// Simple UPPERCASE mapping: " + upperPairs.length + " code points that change, sorted by from.",
  "/// Probed from the 2.0.1 oracle by scripts/generate_case_tables.mjs; do not edit by hand.",
  "let case_upper_pairs : Array[Int32] = [",
  ...chunked(upperNumbers, 8, "  "),
  "]",
  "",
  "///|",
  "/// Simple LOWERCASE mapping: " + lowerPairs.length + " code points that change, sorted by from.",
  "/// Probed from the 2.0.1 oracle by scripts/generate_case_tables.mjs; do not edit by hand.",
  "/// This is also ILIKE's fold: the oracle lowercases both operands with this mapping.",
  "let case_lower_pairs : Array[Int32] = [",
  ...chunked(lowerNumbers, 8, "  "),
  "]",
  "",
].join(NL);
writeFileSync(TABLES, tablesFile);

const pointNumbers = pointRecords.flatMap(([code, u, l]) => [hex(code), hex(u), hex(l)]);

const codesLine = (list) => "[" + list.map((code) => (code < 0 ? "-1" : hex(code))).join(", ") + "]";
const ilikeCaseLines = ilikeCases.map(([text, pattern, escape, expected]) =>
  "  (" + codesLine(text) + ", " + codesLine(pattern) + ", " + codesLine(escape) + ", " + (expected ? "true" : "false") + "),");
const ilikeErrorLines = ilikeErrors.map(([text, pattern, escape]) =>
  "  (" + codesLine(text) + ", " + codesLine(pattern) + ", " + codesLine(escape) + "),");
const stringLines = stringRecords.map(([input, u, l]) =>
  "  (" + codesLine(input) + ", " + codesLine(u) + ", " + codesLine(l) + "),");

const casesFile = [
  "///|",
  "/// Recorded oracle output for Unicode case mapping and ILIKE.",
  "///",
  "/// Every value below was produced by the pinned DuckDB 2.0.1 oracle and is re-derived by",
  "/// node scripts/generate_case_tables.mjs; case_wbtest.mbt holds the engine's mapping and",
  "/// matching to these records. The point records cover every code point whose simple mapping",
  "/// is not the identity plus a systematic sample of the ones it leaves alone; the string",
  "/// records cover the SQLLogicTest corpus operands and random strings from the case-relevant",
  "/// pool; the ILIKE records cover the corpus operands, the escape and wildcard edge cases and",
  "/// random pairs, including the ones the oracle REFUSES (trailing escape, multi-byte escape).",
  "///",
  "/// Generated by node scripts/generate_case_tables.mjs; do not edit by hand. moon fmt",
  "/// normalizes the layout, so regeneration is followed by a format run.",
  "",
  "///|",
  "/// (code point, UPPER, LOWER) as a flat array: " + pointRecords.length + " records, " +
    mappedCount + " of them code points the simple mapping changes and " + identitySample.length +
    " identity samples.",
  "fn case_oracle_point_data() -> Array[Int32] {",
  "  [",
  ...chunked(pointNumbers, 6, "    "),
  "  ]",
  "}",
  "",
  "///|",
  "/// (input, UPPER, LOWER) as code-point arrays, " + stringRecords.length + " strings.",
  "fn case_oracle_strings() -> Array[(Array[Int32], Array[Int32], Array[Int32])] {",
  "  [",
  ...stringLines,
  "  ]",
  "}",
  "",
  "///|",
  "/// (text, pattern, escape, result): escape is [-1] for no ESCAPE clause, [] for an empty",
  "/// escape string, and [cp] for ESCAPE chr(cp). " + ilikeCases.length + " cases.",
  "fn case_oracle_ilike() -> Array[(Array[Int32], Array[Int32], Array[Int32], Bool)] {",
  "  [",
  ...ilikeCaseLines,
  "  ]",
  "}",
  "",
  "///|",
  "/// (text, pattern, escape) the oracle REFUSES; the engine must refuse them too. The escape",
  "/// encoding is the same as case_oracle_ilike. " + ilikeErrors.length + " cases.",
  "fn case_oracle_ilike_errors() -> Array[(Array[Int32], Array[Int32], Array[Int32])] {",
  "  [",
  ...ilikeErrorLines,
  "  ]",
  "}",
  "",
  "///|",
  "/// Build a MoonBit string from code points. The recorded inputs can hold characters that",
  "/// would be unreadable as source literals, so they are recorded as code points.",
  "fn cp_text(codes : Array[Int32]) -> String {",
  "  let builder = StringBuilder()",
  "  for code in codes {",
  "    builder.write_char(code.to_int().unsafe_to_char())",
  "  }",
  "  builder.to_string()",
  "}",
  "",
].join(NL);
writeFileSync(CASES, casesFile);

console.log("wrote " + TABLES + " and " + CASES + " (" + pointRecords.length + " point records, " +
  stringRecords.length + " string records, " + ilikeCases.length + " ILIKE cases, " +
  ilikeErrors.length + " ILIKE refusals)");
console.log("run moon fmt on the two generated files, then git diff --exit-code");
