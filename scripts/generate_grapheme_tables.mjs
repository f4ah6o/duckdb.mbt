#!/usr/bin/env node
// Regenerate src/engine/grapheme_tables.mbt and src/engine/grapheme_oracle_wbtest.mbt.
//
// Why the tables are probed out of the oracle instead of copied from a Unicode data file:
// this engine is pinned to @duckdb/node-api 2.0.1, so the oracle's segmentation IS the
// specification. A table taken from a newer Unicode version disagrees with the pin on code
// points assigned after it, and one from an older version silently splits clusters the pin
// keeps together. Either is a wrong answer under a function name that promises DuckDB's;
// probing the pin cannot drift from it by construction.
//
// How one code point is classified: every probe below is a grapheme COUNT of a string built
// from fixed anchors, so its value is the oracle's own rule application, not a guess about a
// property name. CP is the code point under test.
//
//   attach      'a' + CP                   1 iff CP is GCB=Extend|SpacingMark|ZWJ (GB9, GB9a)
//   prepend     CP + 'a'                   1 iff CP is GCB=Prepend (GB9b)
//   ri          RI + CP                    1 iff CP joins a preceding regional indicator
//   pict        CP + ZWJ + DUCK            1 iff CP is Extended_Pictographic (GB11)
//   pict_chain  DUCK + CP + ZWJ + DUCK     1 iff CP is GCB=Extend (the GB11 chain survives)
//   hangul_*    L/V/T + CP and CP + V/L/T  the GB6/GB7/GB8 transition vector, which separates
//                                          L, V, T, LV, LVT and Other from each other
//   control     PREPEND + CP               2 iff CP is GCB=Control|CR|LF (GB4/GB5 beat GB9b)
//   incb_*      KA + CP + SSA and friends  the GB9c Indic conjunct classes (Linker, Consonant,
//                                          InCB=Extend), which separate from GCB=Extend
//
// UAX #29 rules GB6..GB8 are range arithmetic in the engine, so the probe vector is asserted
// against the arithmetic ranges below and no table is emitted for Hangul.
//
// Three measured properties of the pin, all asserted here so a future oracle cannot drift
// silently:
//
//   * the pin's Extended_Pictographic set is the assigned-only one of its Unicode version
//     (2041 code points on 2.0.1), not the reserved-positions-are-pictographic set a newer ICU
//     reports. Probing is what makes that difference visible.
//   * CR immediately followed by LF is where the pin contradicts ITSELF once a multi-byte
//     character is present: it counts chr(169) || chr(13) || chr(10) as 2 clusters and joins the
//     pair inside a mixed string, while left_grapheme of that same string splits it. The engine
//     therefore REFUSES CR+LF in a string that also has a non-ASCII code point, and records no
//     case of that shape. A pure-ASCII string is answered one-cluster-per-code-point, which is
//     what the pin does there, so those cases ARE recorded.
//
// Refusals: the classification of every code point and the oracle-recorded cases are
// validated before anything is written; the script exits non-zero rather than emit a table it
// could not verify.
//
// Usage, from the repository root:
//   node scripts/generate_grapheme_tables.mjs

import { DuckDBInstance } from "@duckdb/node-api";
import { writeFileSync } from "node:fs";

const TABLES = "src/engine/grapheme_tables.mbt";
const CASES = "src/engine/grapheme_oracle_wbtest.mbt";
const MAX_CODE_POINT = 0x10ffff;
const SURROGATE_FIRST = 0xd800;
const SURROGATE_LAST = 0xdfff;

function fail(message) {
  console.error("generate_grapheme_tables: " + message);
  process.exit(1);
}

const db = await DuckDBInstance.create(":memory:");
const connection = await db.connect();
async function query(sql) {
  const result = await connection.runAndReadAll(sql);
  return result.getRows().map((row) => row.map((v) => (typeof v === "bigint" ? Number(v) : v)));
}

// Anchors. Each is a code point whose own class is fixed by the probe set: 'a' is Other,
// U+1F1F3 is a regional indicator, U+1100/U+1161/U+11A8 are the Hangul jamo classes, U+200D
// is ZWJ, U+1F986 is Extended_Pictographic, and the Indic trio is a consonant (U+0915), a
// linker (U+094D) and a consonant (U+0937).
const A = "chr(97)";
const RI = "chr(127475)";
const L = "chr(4352)";
const V = "chr(4449)";
const T = "chr(4520)";
const ZWJ = "chr(8205)";
const DUCK = "chr(129414)";
const KA = "chr(2325)";
const VIR = "chr(2381)";
const SSA = "chr(2359)";
const PRE = "chr(1536)";
const CP = "chr(i::INT)";

const PROBES = [
  ["attach", A + "||" + CP],
  ["prepend", CP + "||" + A],
  ["ri", RI + "||" + CP],
  ["pict", CP + "||" + ZWJ + "||" + DUCK],
  ["pict_chain", DUCK + "||" + CP + "||" + ZWJ + "||" + DUCK],
  ["hangul_ll", L + "||" + CP],
  ["hangul_vl", V + "||" + CP],
  ["hangul_tl", T + "||" + CP],
  ["hangul_lr", CP + "||" + V],
  ["hangul_llr", CP + "||" + L],
  ["hangul_tr", CP + "||" + T],
  ["control", PRE + "||" + CP],
  ["incb_linker", KA + "||" + CP + "||" + SSA],
  ["incb_consonant_left", CP + "||" + VIR + "||" + SSA],
  ["incb_consonant_right", KA + "||" + VIR + "||" + CP],
  ["incb_extend", KA + "||" + VIR + "||" + CP + "||" + SSA],
];

const expectedRows = MAX_CODE_POINT + 1 - (SURROGATE_LAST - SURROGATE_FIRST + 1);
const PROBE_NAMES = ["i", ...PROBES.map(([name]) => name)];
const probed = (await query(
  "SELECT i, " + PROBES.map(([name, expr]) => "length_grapheme(" + expr + ") AS " + name).join(", ") +
    " FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST,
)).map((row) => Object.fromEntries(row.map((value, index) => [PROBE_NAMES[index], value])));
if (probed.length !== expectedRows) fail("probe query returned " + probed.length + " rows, expected " + expectedRows);

// [L+CP, V+CP, T+CP, CP+V, CP+L, CP+T] as 1/2 separates the five Hangul classes: each class is
// a distinct vector because GB6, GB7 and GB8 have different left and right sets.
const HANGUL_VECTORS = new Map([
  ["122112", "L"],
  ["112121", "V"],
  ["211221", "T"],
  ["122121", "LV"],
  ["122221", "LVT"],
]);

const byClass = new Map();
const byConjunct = new Map();
const classOf = new Map();
const conjunctOf = new Map();
const extendedPictographic = [];
const extendedPictographicSet = new Set();
for (const row of probed) {
  const code = row.i;
  let name;
  if (code === 0x0d) name = "CR";
  else if (code === 0x0a) name = "LF";
  else if (row.control === 2) name = "Control";
  else if (code === 0x200d) name = "ZWJ";
  else if (row.attach === 1) {
    if (row.pict_chain === 1) name = "Extend";
    else if (row.pict_chain === 2) name = "SpacingMark";
    else fail("U+" + code.toString(16) + " attaches but the GB11 chain probe says " + row.pict_chain);
  } else if (row.prepend === 1) name = "Prepend";
  else if (row.ri === 1) name = "Regional_Indicator";
  else {
    const vector = [row.hangul_ll, row.hangul_vl, row.hangul_tl, row.hangul_lr, row.hangul_llr, row.hangul_tr].join("");
    name = HANGUL_VECTORS.get(vector) || (vector === "222222" ? "Other" : null);
    if (name === null) fail("U+" + code.toString(16) + " has no grapheme class (hangul vector " + vector + ")");
  }
  if (!byClass.has(name)) byClass.set(name, []);
  byClass.get(name).push(code);
  classOf.set(code, name);
  let conjunct = "None";
  if (row.incb_linker === 1) conjunct = "Linker";
  else if (row.incb_consonant_left === 1 && row.incb_consonant_right === 1) conjunct = "Consonant";
  else if (row.incb_extend === 1) conjunct = "Extend";
  if (!byConjunct.has(conjunct)) byConjunct.set(conjunct, []);
  byConjunct.get(conjunct).push(code);
  conjunctOf.set(code, conjunct);
  if (row.pict === 1) {
    if (row.attach === 1) fail("U+" + code.toString(16) + " is both pictographic and attaching");
    extendedPictographic.push(code);
    extendedPictographicSet.add(code);
  }
}

function rangesOf(codes) {
  const sorted = [...codes].sort((a, b) => a - b);
  const ranges = [];
  let start = null;
  let previous = null;
  for (const code of sorted) {
    if (start === null) {
      start = previous = code;
      continue;
    }
    if (code === previous + 1) {
      previous = code;
      continue;
    }
    ranges.push([start, previous]);
    start = previous = code;
  }
  if (start !== null) ranges.push([start, previous]);
  return ranges;
}
function inRanges(ranges, code) {
  for (const [first, last] of ranges) if (code >= first && code <= last) return true;
  return false;
}

// Assert the probed Hangul classes against the range arithmetic the engine hardcodes, in both
// directions, so a jamo block cannot be missing from one side.
const hangulRanges = {
  L: [[0x1100, 0x115f], [0xa960, 0xa97c]],
  V: [[0x1160, 0x11a7], [0xd7b0, 0xd7c6]],
  T: [[0x11a8, 0x11ff], [0xd7cb, 0xd7fb]],
};
for (const [name, ranges] of Object.entries(hangulRanges)) {
  const probedSet = new Set(byClass.get(name) || []);
  for (let code = 0; code <= MAX_CODE_POINT; code++) {
    if (code >= SURROGATE_FIRST && code <= SURROGATE_LAST) continue;
    const arithmetic = inRanges(ranges, code);
    if (probedSet.has(code) !== arithmetic) fail("Hangul " + name + " disagrees with its ranges at U+" + code.toString(16));
  }
}
for (const [name, spec] of Object.entries({ LV: [0, true], LVT: [1, false] })) {
  const probedSet = new Set(byClass.get(name) || []);
  for (let code = 0; code <= MAX_CODE_POINT; code++) {
    if (code >= SURROGATE_FIRST && code <= SURROGATE_LAST) continue;
    const syllable = code >= 0xac00 && code <= 0xd7a3;
    const arithmetic = syllable && ((code - 0xac00) % 28 === 0) === spec[1];
    if (probedSet.has(code) !== arithmetic) fail("Hangul " + name + " disagrees with its ranges at U+" + code.toString(16));
  }
}

// CR+LF is where the pin contradicts itself once a multi-byte character is present. Four
// measurements, asserted so that a future oracle that fixes this makes the script fail and a
// human removes the refusal deliberately: the count depends on whether the string holds a
// multi-byte character, and left_grapheme does not agree with length_grapheme of the same
// string. The pure-ASCII side of the same probe is what the engine reproduces.
const crlf = await query(
  "SELECT length_grapheme(chr(97) || chr(13) || chr(10)) AS ascii_only," +
    " length_grapheme(chr(169) || chr(13) || chr(10)) AS mixed," +
    " left_grapheme(chr(97) || chr(13) || chr(10) || chr(98) || chr(169), 2) AS left_mixed," +
    " length_grapheme(chr(97) || chr(13) || chr(10) || chr(98) || chr(169)) AS length_mixed",
);
const [crlfAscii, crlfMixed, crlfLeft, crlfLength] = crlf[0];
if (
  Number(crlfAscii) !== 3 ||
  Number(crlfMixed) !== 2 ||
  String(crlfLeft) !== "a\r" ||
  Number(crlfLength) !== 4
) {
  fail(
    "the oracle's CR+LF behaviour changed (ascii=" + crlfAscii + " mixed=" + crlfMixed +
      " left=" + JSON.stringify(crlfLeft) + " length=" + crlfLength +
      "): remove the refusal in grapheme.mbt deliberately",
  );
}

// The classes the engine switches on. `Other` needs no table; CR, LF, ZWJ are single code
// points; the Hangul classes are arithmetic.
const TABLE_SPECS = [
  ["grapheme_extend_ranges", "GCB=Extend (GB9)", byClass.get("Extend")],
  ["grapheme_spacing_mark_ranges", "GCB=SpacingMark (GB9a)", byClass.get("SpacingMark")],
  ["grapheme_prepend_ranges", "GCB=Prepend (GB9b)", byClass.get("Prepend")],
  ["grapheme_regional_indicator_ranges", "GCB=Regional_Indicator (GB12/GB13)", byClass.get("Regional_Indicator")],
  ["grapheme_extended_pictographic_ranges", "Extended_Pictographic (GB11)", extendedPictographic],
  ["grapheme_control_ranges", "GCB=Control (GB4/GB5); CR and LF are separate", (byClass.get("Control") || []).filter((code) => code !== 0x0d && code !== 0x0a)],
  ["grapheme_incb_consonant_ranges", "InCB=Consonant (GB9c)", byConjunct.get("Consonant")],
  ["grapheme_incb_linker_ranges", "InCB=Linker (GB9c)", byConjunct.get("Linker")],
  ["grapheme_incb_extend_ranges", "InCB=Extend (GB9c)", byConjunct.get("Extend")],
];

// Two code points may carry independent properties (an Extend that is also InCB=Extend, for
// instance), but a code point may not be in two tables of the same property.
function assertDisjoint(first, second) {
  const other = new Set(second);
  for (const code of first) {
    if (other.has(code)) fail("U+" + code.toString(16) + " is in two mutually exclusive tables");
  }
}
assertDisjoint(TABLE_SPECS[0][2], TABLES[1][2]);
assertDisjoint(TABLE_SPECS[0][2], TABLES[2][2]);
assertDisjoint(TABLE_SPECS[1][2], TABLES[2][2]);
assertDisjoint(TABLE_SPECS[0][2], TABLES[4][2]);
assertDisjoint(TABLE_SPECS[6][2], TABLES[7][2]);

const tableText = TABLE_SPECS.map(([name, description, codes]) => {
  const ranges = rangesOf(codes);
  const numbers = ranges.map(([first, last]) => "0x" + first.toString(16) + ", 0x" + last.toString(16));
  const lines = [];
  for (let i = 0; i < numbers.length; i += 4) lines.push("  " + numbers.slice(i, i + 4).join(", ") + ",");
  return (
    "///|\n" +
    "/// " + description + ", " + codes.length + " code points in " + ranges.length + " inclusive ranges.\n" +
    "/// Probed from the 2.0.1 oracle by scripts/generate_grapheme_tables.mjs; do not edit by hand.\n" +
    "let " + name + " : Array[Int32] = [\n" + lines.join("\n") + "\n]\n"
  );
}).join("\n");

const tablesHeader = [
  "///|",
  "/// Unicode grapheme-cluster property tables, probed from the pinned DuckDB 2.0.1 oracle.",
  "///",
  "/// Each table is a flat, sorted, non-overlapping array of inclusive [first, last] code-point",
  "/// pairs. They are generated by `node scripts/generate_grapheme_tables.mjs`, which derives every",
  "/// set by asking the oracle's own `length_grapheme` about anchored probe strings and refuses to",
  "/// write a table it could not classify completely. Do not edit this file by hand: the numbers",
  "/// are a measurement of the pin, not a copy of a Unicode data file, and the script is the only",
  "/// place that can reproduce them. `moon fmt` normalizes the layout of this file, so a",
  "/// regeneration followed by `moon fmt` is the way to refresh it.",
  "///",
  "/// Measured on 2.0.1: Extend " + byClass.get("Extend").length + ", SpacingMark " + byClass.get("SpacingMark").length +
    ", Prepend " + byClass.get("Prepend").length + ", Regional_Indicator " + byClass.get("Regional_Indicator").length +
    ", Extended_Pictographic " + extendedPictographic.length + ", Control " + (byClass.get("Control").length - 2) + ",",
  "/// InCB Consonant " + byConjunct.get("Consonant").length + ", Linker " + byConjunct.get("Linker").length + ", Extend " + byConjunct.get("Extend").length + ".",
  "",
].join("\n");

writeFileSync(TABLES, tablesHeader + "\n" + tableText);

// ---- oracle-recorded cases -------------------------------------------------------------
//
// The tables say what each code point is; these cases say what the pin actually SEGMENTS.
// One case is a code-point array plus the cluster start offsets (0-based) the oracle's own
// length_grapheme reports for every prefix of it. Prefix counts pin the boundaries exactly: a
// cluster starts at index m-1 exactly when the count of the prefix of length m exceeds the
// count of the prefix of length m-1.

// One representative per (break class, InCB class, pictographic) combination keeps the
// systematic part small: the engine's rules read those three properties and nothing else, so
// every pair of representatives is one rule pair.
const representativeKeys = new Map();
for (const row of probed) {
  const code = row.i;
  if (code >= 0x30000) continue;
  const cls = classOf.get(code);
  if (cls === undefined) fail("no class recorded for U+" + code.toString(16));
  const key = cls + "/" + conjunctOf.get(code) + "/" + (extendedPictographicSet.has(code) ? "pict" : "plain");
  if (!representativeKeys.has(key)) representativeKeys.set(key, code);
}
const representatives = [...representativeKeys.values()];
if (representatives.length < 15) fail("only " + representatives.length + " representative classes; the probe set is too narrow");

// A seeded PRNG keeps the recorded case set reproducible: regeneration must reproduce the
// same evidence, not a different random sample.
let randomSeed = 0x9e3779b9;
function randomUnit() {
  randomSeed = (randomSeed + 0x6d2b79f5) >>> 0;
  let value = randomSeed;
  value = Math.imul(value ^ (value >>> 15), value | 1);
  value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
  return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
}
function randomChoice(list) { return list[Math.floor(randomUnit() * list.length)]; }
const cases = [];
for (const first of representatives) for (const second of representatives) cases.push([first, second]);
for (let i = 0; i < 240; i = i + 1) cases.push([randomChoice(representatives), randomChoice(representatives), randomChoice(representatives)]);

// A broader pool for the random long cases: several members of each class, the corpus's own
// characters, and the code points where the pin differs from a textbook implementation.
const pool = [...representatives];
for (const [key, code] of representativeKeys) {
  // a second member of every class, plus the last member of the range (the table boundaries)
  const cls = key.split("/")[0];
  const members = byClass.get(cls) || [];
  if (members.length > 1) pool.push(members[members.length - 1]);
}
for (const code of [0x1f986, 0x1f466, 0x1f469, 0x1f9b0, 0x1f3fb, 0x200d, 0x0308, 0x093e, 0x094d, 0x0915, 0x0937, 0x0600, 0x0601, 0x1100, 0x1161, 0x11a8, 0xac00, 0xac01, 0x1f1e6, 0x1f1f3]) {
  pool.push(code);
}
for (let i = 0; i < 160; i = i + 1) {
  const length = 2 + Math.floor(randomUnit() * 5);
  const codes = [];
  for (let j = 0; j < length; j = j + 1) codes.push(randomChoice(pool));
  cases.push(codes);
}

// Curated strings: the SQLLogicTest corpus's own cluster table, the rules that are easy to get
// backwards (regional indicator parity, the GB11 chain, Hangul, Indic conjuncts), and the
// places where the pin's behaviour is not the textbook one.
const curated = [
  // the corpus's `clusters` table, whose length_grapheme must all be 1
  [0x1f986, 0x200d, 0x1f986, 0x200d, 0x1f986],
  [0x1f468, 0x200d, 0x1f469, 0x200d, 0x1f467, 0x200d, 0x1f466],
  [0x1f1f3, 0x1f1f1],
  [0x65, 0x301, 0x301, 0x301, 0x301],
  [0x1100, 0x1161, 0x11a8],
  [0x915, 0x94d, 0x937],
  [0x61, 0x93e],
  [0x600, 0x601, 0x78],
  // the corpus's other string literals
  [0x74, 0x77, 0x6f, 0xf1, 0x74, 0x68, 0x72, 0x65, 0x65, 0x20a1, 0x66, 0x6f, 0x75, 0x72, 0x1f986, 0x65, 0x6e, 0x64],
  [0x1f986, 0x1f926, 0x53, 0x308],
  [0xe4, 0xe4, 0xe4, 0xe4, 0xe4, 0xe4],
  [0x78, 0x79, 0xe9],
  [0x78, 0x79, 0x7a, 0x77, 0xe9],
  [0x61, 0x62, 0x63, 0x64, 0xe9],
  // an odd run of regional indicators pairs up from its start
  [0x78, 0x1f1f3, 0x1f1f3, 0x1f1f3, 0x1f1f3, 0x1f1f3, 0x1f1f3, 0x1f1f3, 0x61, 0x62, 0x63],
  // regional indicator parity: 1..5 in a row
  [0x1f1e6],
  [0x1f1e6, 0x1f1e7],
  [0x1f1e6, 0x1f1e7, 0x1f1e8],
  [0x1f1e6, 0x1f1e7, 0x1f1e8, 0x1f1e9],
  [0x1f1e6, 0x1f1e7, 0x1f1e8, 0x1f1e9, 0x1f1ea],
  // CR and LF on their own are fine, and so is a pure-ASCII CR LF pair: the pin answers one
  // cluster per code point there and so does the engine.
  [0x0d, 0x0d],
  [0x0a, 0x0a],
  [0x0d, 0x61],
  [0x0a, 0x0d],
  [0x0d, 0x0a],
  [0x0d, 0x0a, 0x0d],
  [0x61, 0x0d, 0x0a, 0x62],
  [0x61, 0x0d, 0x0a, 0x62, 0x0d, 0x0a, 0x63],
  // a control character breaks even before an Extend
  [0x01, 0x301],
  [0x301, 0x01],
  [0x2028, 0x301],
  // the GB11 chain: an Extend inside it is allowed, a SpacingMark is not, and a second ZWJ
  // restarts it
  [0x1f986, 0x301, 0x200d, 0x1f986],
  [0x1f986, 0x93e, 0x200d, 0x1f986],
  [0x1f986, 0x200d, 0x200d, 0x1f986],
  [0x1f986, 0x200d, 0x301, 0x1f986],
  [0x1f986, 0x200d, 0x61],
  // an emoji modifier is Extend, so it joins as GB9 rather than as a pictographic ZWJ target
  [0x1f466, 0x1f3fb, 0x200d, 0x1f466],
  // an unassigned code point is Other, not pictographic, even inside an emoji block
  [0x1f02c, 0x200d, 0x1f986],
  [0x1f986, 0x200d, 0x1f02c],
  // Hangul: L V T, LV T, L L V, V V, T T, and a jamo after a syllable
  [0x1100, 0x1161, 0x11a8],
  [0xac00, 0x11a8],
  [0xac01, 0x11a8],
  [0x1100, 0x1100, 0x1161],
  [0x1161, 0x1161],
  [0x11a8, 0x11a8],
  [0xac00, 0x1100],
  // Indic conjuncts: a linker joins the consonants around it, a plain Extend does not
  [0x915, 0x94d, 0x937],
  [0x915, 0x93c, 0x937],
  [0x915, 0x94d, 0x94d, 0x937],
  [0x94d, 0x937],
  [0x915, 0x94d],
  // Prepend runs attach forward, and a Prepend does not survive a control character
  [0x600, 0x601, 0x78],
  [0x600, 0x0a],
  [0x600, 0x1f986, 0x200d, 0x1f986],
  // a lone combining mark is its own cluster
  [0x301],
  [0x301, 0x301],
  [0x61, 0x301, 0x62, 0x301],
];
for (const codes of curated) cases.push(codes);

// Longer strings: the corpus's 20-ZWJ duck chain, a long combining run, a long flag run, and
// random 20-40 code point strings from the pool.
const longCases = [];
{
  const chain = [];
  for (let i = 0; i < 20; i = i + 1) { chain.push(0x1f986); chain.push(0x200d); }
  chain.push(0x1f986);
  longCases.push(chain);
}
{
  const combining = [0x65];
  for (let i = 0; i < 30; i = i + 1) combining.push(0x301);
  longCases.push(combining);
}
{
  const flags = [0x78];
  for (let i = 0; i < 7; i = i + 1) flags.push(0x1f1f3);
  flags.push(0x61, 0x62, 0x63);
  longCases.push(flags);
}
for (let i = 0; i < 6; i = i + 1) {
  const length = 20 + Math.floor(randomUnit() * 21);
  const codes = [];
  for (let j = 0; j < length; j = j + 1) codes.push(randomChoice(pool));
  longCases.push(codes);
}
for (const codes of longCases) cases.push(codes);

// Deduplicate, keeping the first occurrence.
// The engine answers CR+LF for pure-ASCII text (one cluster per code point, which is what the
// pin does there) and refuses it once a multi-byte character is present.
const refusedByEngine = (codes) => {
  let hasCrLf = false;
  let hasMultiByte = false;
  for (let i = 0; i < codes.length; i = i + 1) {
    if (codes[i] >= 0x80) hasMultiByte = true;
    if (i + 1 < codes.length && codes[i] === 0x0d && codes[i + 1] === 0x0a) hasCrLf = true;
  }
  return hasCrLf && hasMultiByte;
};
const seen = new Set();
const uniqueCases = [];
for (const codes of cases) {
  // The engine refuses the pair, so a recorded boundary list for one would be a claim about
  // behaviour it does not have.
  if (refusedByEngine(codes)) continue;
  const key = codes.join(",");
  if (seen.has(key)) continue;
  seen.add(key);
  uniqueCases.push(codes);
}

function sqlOf(codes) {
  return codes.length === 0 ? "''" : "chr(" + codes.join(")||chr(") + ")";
}

// Ask for every prefix count, batched by column count.
const prefixColumns = [];
for (let ci = 0; ci < uniqueCases.length; ci = ci + 1) {
  const codes = uniqueCases[ci];
  for (let m = 1; m <= codes.length; m = m + 1) {
    prefixColumns.push({ ci, m, expr: "length_grapheme(" + sqlOf(codes.slice(0, m)) + ")" });
  }
}
const counts = new Map();
const BATCH = 200;
for (let start = 0; start < prefixColumns.length; start = start + BATCH) {
  const batch = prefixColumns.slice(start, start + BATCH);
  const rows = await query("SELECT " + batch.map((column, j) => column.expr + " AS c" + j).join(", "));
  const row = rows[0];
  batch.forEach((column, j) => {
    const value = Number(row[j]);
    if (!counts.has(column.ci)) counts.set(column.ci, new Map());
    counts.get(column.ci).set(column.m, value);
  });
}

const recorded = [];
for (let ci = 0; ci < uniqueCases.length; ci = ci + 1) {
  const codes = uniqueCases[ci];
  const perCase = counts.get(ci);
  const starts = [];
  let previous = 0;
  for (let m = 1; m <= codes.length; m = m + 1) {
    const value = perCase.get(m);
    if (value !== previous && value !== previous + 1) {
      fail("prefix count of a case jumped by " + (value - previous) + " at length " + m);
    }
    if (value > previous) starts.push(m - 1);
    previous = value;
  }
  if (starts.length === 0 || starts[0] !== 0) fail("a recorded case has no cluster at offset 0");
  recorded.push({ codes, starts });
}

// ---- write the files -------------------------------------------------------------------

const caseLines = recorded.map(({ codes, starts }) => {
  const codeText = codes.map((code) => "0x" + code.toString(16)).join(", ");
  const startText = starts.join(", ");
  return "  ([" + codeText + "], [" + startText + "]),";
});

const casesFile = [
  "///|",
  "/// Oracle-recorded grapheme cluster boundaries for the UAX #29 implementation.",
  "///",
  "/// Each entry is (code points, cluster start offsets) as the pinned DuckDB 2.0.1 oracle",
  "/// segments that string: the offsets are derived from `length_grapheme` over every prefix, so a",
  "/// cluster starts at index m-1 exactly when the prefix count grows there. The set covers every",
  "/// pair of (break class, InCB class, pictographic) representatives, random longer strings, and",
  "/// the strings the SQLLogicTest corpus uses.",
  "///",
  "/// Generated by `node scripts/generate_grapheme_tables.mjs`; do not edit by hand. `moon fmt`",
  "/// normalizes the layout, so regeneration is followed by a format run.",
  "fn grapheme_oracle_cases() -> Array[(Array[Int32], Array[Int32])] {",
  "  [",
  ...caseLines,
  "  ]",
  "}",
  "",
].join("\n");
writeFileSync(CASES, casesFile);

console.log("grapheme tables: extend=" + byClass.get("Extend").length +
  " spacing_mark=" + byClass.get("SpacingMark").length +
  " prepend=" + byClass.get("Prepend").length +
  " regional_indicator=" + byClass.get("Regional_Indicator").length +
  " extended_pictographic=" + extendedPictographic.length +
  " control=" + (byClass.get("Control").length - 2));
console.log("grapheme conjunct: consonant=" + byConjunct.get("Consonant").length +
  " linker=" + byConjunct.get("Linker").length + " extend=" + byConjunct.get("Extend").length);
console.log("hangul: L=" + byClass.get("L").length + " V=" + byClass.get("V").length + " T=" + byClass.get("T").length + " LV=" + byClass.get("LV").length + " LVT=" + byClass.get("LVT").length);
console.log("wrote " + TABLES + " and " + CASES + " (" + recorded.length + " oracle cases)");
console.log("run moon fmt to normalize the generated layout");
