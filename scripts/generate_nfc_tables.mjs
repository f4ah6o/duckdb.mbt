#!/usr/bin/env node
// Regenerate src/engine/nfc_tables.mbt and src/engine/nfc_oracle_wbtest.mbt.
//
// Why the tables are probed out of the oracle instead of copied from a Unicode data file: this
// engine is pinned to @duckdb/node-api 2.0.1, so the oracle's nfc_normalize IS the
// specification. That is not a formality here. The pin's Unicode version is older than the one
// CPython ships, and two measured disagreements prove it: the pin does NOT compose
// U+105D2 + U+0307 (the UCD does), and it does NOT put U+1AEB (ccc 234 in the UCD) after
// U+0300 (ccc 230). Both tables are therefore built from the PIN's answers:
//
//   * the CANDIDATE composition pairs come from the UCD; each is kept only when the oracle
//     actually composes it, so a newer-Unicode pair and a canonical composition EXCLUSION are
//     dropped by the same rule rather than by a hand-written list;
//   * the DECOMPOSITION of a code point is the inverse of the kept pairs, plus the code points
//     the oracle itself reports as not NFC-stable (`nfc_normalize(chr(c))` differing from c:
//     singletons and exclusions);
//   * the combining-class ORDER is derived from the oracle too. The UCD supplies only the
//     CANDIDATE set of non-starters; every PAIR of candidates is probed and the output order
//     gives a strict order (`[a, b]` answering `[b, a]` means class(a) > class(b)`). The engine
//     only ever compares classes, so the emitted numbers are ORDINALS in that measured order,
//     not the UCD's class values. A candidate that never reorders against anything is a STARTER
//     in the pin and gets class 0.
//
// What the probe establishes, all asserted here so a future oracle cannot change silently:
//
//   * NFC of a SINGLE code point: all 1,112,064 code points a MoonBit string can hold (minus the
//     surrogate block) are compared against the engine's algorithm, byte for byte.
//   * every non-starter pair: the ordering and blocking rules are re-checked from the same
//     measurement that produced the classes.
//   * 600 seeded random multi-code-point strings over ASCII, Latin-1, combining marks, Hangul
//     jamo and Hangul syllables.
//   * the Hangul arithmetic (L+V, LV+T, and the TBase U+11A7 that must NOT compose).
//
// Refusals: the script exits non-zero instead of writing a table it could not verify.
//
// Usage, from the repository root:
//   node scripts/generate_nfc_tables.mjs
//   moon fmt src/engine/nfc_tables.mbt src/engine/nfc_oracle_wbtest.mbt
//
// The format run is part of regeneration: it normalizes the emitted array layout, and a
// regeneration followed by it must leave `git diff --exit-code` empty.

import { DuckDBInstance } from "@duckdb/node-api";
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";

const TABLES = "src/engine/nfc_tables.mbt";
const CASES = "src/engine/nfc_oracle_wbtest.mbt";
const MAX_CODE_POINT = 0x10ffff;
const HANGUL_S_BASE = 0xac00;
const HANGUL_S_COUNT = 11172;
const HANGUL_L_BASE = 0x1100;
const HANGUL_V_BASE = 0x1161;
const HANGUL_T_BASE = 0x11a7;
const HANGUL_V_COUNT = 21;
const HANGUL_T_COUNT = 28;
const SURROGATE_FIRST = 0xd800;
const SURROGATE_LAST = 0xdfff;

function fail(message) {
  console.error("generate_nfc_tables: " + message);
  process.exit(1);
}

// ---- the reference UCD, from CPython: candidates only ------------------------------------

const PYTHON = [
  "import json, unicodedata as u",
  "ccc, dec = [], []",
  "for cp in range(0x110000):",
  "    if 0xd800 <= cp <= 0xdfff:",
  "        continue",
  "    ch = chr(cp)",
  "    c = u.combining(ch)",
  "    if c:",
  "        ccc.append(cp)",
  "    d = u.decomposition(ch)",
  "    if d and not d.startswith('<'):",
  "        dec.append([cp, [int(x, 16) for x in d.split()]])",
  "print(json.dumps({'version': u.unidata_version, 'ccc': ccc, 'dec': dec}))",
].join("\n");
const ucd = JSON.parse(
  execFileSync("python3", ["-c", PYTHON], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }),
);
const ucdVersion = ucd.version;
const candidateMarks = new Set(ucd.ccc);
const candidates = [];
for (const [cp, parts] of ucd.dec) {
  if (cp >= HANGUL_S_BASE && cp < HANGUL_S_BASE + HANGUL_S_COUNT) continue;
  if (parts.length !== 2) continue;
  candidates.push([parts[0], parts[1], cp]);
  candidateMarks.add(parts[1]);
}

// ---- the algorithm under test ------------------------------------------------------------

function isHangulL(code) {
  return code >= HANGUL_L_BASE && code < HANGUL_L_BASE + 19;
}
function isHangulV(code) {
  return code >= HANGUL_V_BASE && code < HANGUL_V_BASE + HANGUL_V_COUNT;
}
function isHangulT(code) {
  return code > HANGUL_T_BASE && code < HANGUL_T_BASE + HANGUL_T_COUNT;
}
function isHangulLV(code) {
  return (
    code >= HANGUL_S_BASE &&
    code < HANGUL_S_BASE + HANGUL_S_COUNT &&
    (code - HANGUL_S_BASE) % HANGUL_T_COUNT === 0
  );
}
function isHangulSyllable(code) {
  return code >= HANGUL_S_BASE && code < HANGUL_S_BASE + HANGUL_S_COUNT;
}

let classOf = new Map(); // code point -> measured ordinal combining class (0 = starter)
const singleStep = new Map();
const compositionPairs = new Map();
const decompositionCache = new Map();

function decomposeCodePoint(code) {
  const cached = decompositionCache.get(code);
  if (cached !== undefined) return cached;
  let result;
  if (isHangulSyllable(code)) {
    const index = code - HANGUL_S_BASE;
    const l = HANGUL_L_BASE + Math.floor(index / (HANGUL_V_COUNT * HANGUL_T_COUNT));
    const v = HANGUL_V_BASE + Math.floor(index / HANGUL_T_COUNT) % HANGUL_V_COUNT;
    const t = HANGUL_T_BASE + (index % HANGUL_T_COUNT);
    result = index % HANGUL_T_COUNT === 0 ? [l, v] : [l, v, t];
  } else {
    const parts = singleStep.get(code);
    if (parts === undefined) {
      result = [code];
    } else {
      result = [];
      for (const part of parts) result.push(...decomposeCodePoint(part));
    }
  }
  decompositionCache.set(code, result);
  return result;
}

function composePair(first, second) {
  if (isHangulL(first) && isHangulV(second)) {
    return HANGUL_S_BASE + ((first - HANGUL_L_BASE) * HANGUL_V_COUNT + (second - HANGUL_V_BASE)) * HANGUL_T_COUNT;
  }
  if (isHangulLV(first) && isHangulT(second)) {
    return first + (second - HANGUL_T_BASE);
  }
  return compositionPairs.get(first * 0x110000 + second);
}

function nfcNormalize(codes) {
  const decomposed = [];
  for (const code of codes) decomposed.push(...decomposeCodePoint(code));
  for (let i = 0; i < decomposed.length; ) {
    if ((classOf.get(decomposed[i]) ?? 0) === 0) {
      i = i + 1;
      continue;
    }
    let end = i;
    while (end < decomposed.length && (classOf.get(decomposed[end]) ?? 0) !== 0) end = end + 1;
    const run = decomposed.slice(i, end);
    run.sort((a, b) => (classOf.get(a) ?? 0) - (classOf.get(b) ?? 0));
    for (let k = 0; k < run.length; k = k + 1) decomposed[i + k] = run[k];
    i = end;
  }
  if (decomposed.length === 0) return [];
  const out = [decomposed[0]];
  let starterPosition = 0;
  let starter = decomposed[0];
  let lastClass = classOf.get(decomposed[0]) ?? 0;
  if (lastClass !== 0) lastClass = 256;
  for (let i = 1; i < decomposed.length; i = i + 1) {
    const code = decomposed[i];
    const codeClass = classOf.get(code) ?? 0;
    const composite = composePair(starter, code);
    if (composite !== undefined && (lastClass === 0 || lastClass < codeClass)) {
      out[starterPosition] = composite;
      starter = composite;
    } else {
      if (codeClass === 0) {
        starterPosition = out.length;
        starter = code;
      }
      lastClass = codeClass;
      out.push(code);
    }
  }
  return out;
}

function codesToHex(codes) {
  return Buffer.from(String.fromCodePoint(...codes), "utf8").toString("hex").toUpperCase();
}
function sqlLiteral(text) {
  return "'" + text.replace(/'/g, "''") + "'";
}
function hexToCodes(hex) {
  return [...Buffer.from(hex, "hex").toString("utf8")].map((c) => c.codePointAt(0));
}

// ---- probe the pinned oracle -------------------------------------------------------------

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
  if (!Array.isArray(result)) fail("query failed: " + result.error + " | " + sql.slice(0, 200));
  return result;
}
async function oracleHex(codes) {
  const literal = sqlLiteral(String.fromCodePoint(...codes));
  const result = await rows("SELECT hex(nfc_normalize(" + literal + "))");
  return result[0][0];
}

// ---- 1: which candidate pairs does the PIN compose? -------------------------------------

const candidateValues = candidates.map(([a, b]) => "(" + a + "," + b + ")").join(",");
const candidateRows = await rows(
  "SELECT i, j, hex(nfc_normalize(chr(i::INT) || chr(j::INT))) AS h FROM (VALUES " + candidateValues + ") t(i, j)",
);
if (candidateRows.length !== candidates.length) fail("candidate probe returned " + candidateRows.length + " rows");
const pairAnswer = new Map();
for (const [first, second, hex] of candidateRows) pairAnswer.set(first + ":" + second, hex);
let keptPairs = 0;
for (const [a, b, composite] of candidates) {
  if (pairAnswer.get(a + ":" + b) === codesToHex([composite])) {
    compositionPairs.set(a * 0x110000 + b, composite);
    keptPairs = keptPairs + 1;
  }
}
if (keptPairs < 900) fail("only " + keptPairs + " composition pairs survived the pin");

// ---- 2: the decomposition table, from the kept pairs and the pin's own exclusions ---------

for (const [a, b, composite] of candidates) {
  if (compositionPairs.get(a * 0x110000 + b) === composite) singleStep.set(composite, [a, b]);
}
const unstable = await rows(
  "SELECT i, hex(nfc_normalize(chr(i::INT))) AS h FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST +
    " AND nfc_normalize(chr(i::INT)) <> chr(i::INT)",
);
for (const [cp, hex] of unstable) {
  const point = Number(cp);
  const codes = hexToCodes(hex);
  if (codes.length === 1 && codes[0] === point) continue;
  singleStep.set(point, codes);
}
if (unstable.length < 50 || unstable.length > 2000) fail("the pin reports " + unstable.length + " non-NFC-stable code points");

// ---- 3: the combining classes, DERIVED from the pin's own ordering -----------------------

const markList = [...candidateMarks].sort((a, b) => a - b);
const markArray = "[" + markList.join(",") + "]::INT[]";
const markPairRows = await rows(
  "SELECT i, j, hex(nfc_normalize(chr(i::INT) || chr(j::INT))) AS h" +
    " FROM (SELECT unnest(" + markArray + ") AS i) a CROSS JOIN (SELECT unnest(" + markArray + ") AS j) b",
);
if (markPairRows.length !== markList.length * markList.length) {
  fail("mark pair probe returned " + markPairRows.length + " rows, expected " + markList.length * markList.length);
}
// greater(a) holds every b the pin orders BEFORE a (the pair [a, b] came back as [b, a]).
const greater = new Map();
const participates = new Set();
for (const [first, second, hex] of markPairRows) {
  const a = Number(first);
  const b = Number(second);
  if (a === b) continue;
  if (hex === codesToHex([b, a])) {
    if (!greater.has(a)) greater.set(a, new Set());
    greater.get(a).add(b);
    participates.add(a);
    participates.add(b);
  }
}
if (participates.size < 500) fail("only " + participates.size + " code points participate in canonical ordering");
for (const mark of markList) {
  if (!participates.has(mark)) continue; // a STARTER in the pin: class 0
  let rank = 0;
  for (const other of markList) {
    if (other === mark) continue;
    const set = greater.get(mark);
    if (set !== undefined && set.has(other)) rank = rank + 1;
  }
  classOf.set(mark, rank + 1);
}
const classValues = new Set([...classOf.values()]);
if (classValues.size < 20) fail("the measured ordering has only " + classValues.size + " distinct classes");

// ---- 4: validation against the oracle ----------------------------------------------------

const points = await rows(
  "SELECT i, hex(nfc_normalize(chr(i::INT))) AS h FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST,
);
const expectedPoints = MAX_CODE_POINT + 1 - (SURROGATE_LAST - SURROGATE_FIRST + 1);
if (points.length !== expectedPoints) fail("code point probe returned " + points.length + " rows");
for (const [code, hex] of points) {
  const point = Number(code);
  const expected = codesToHex(nfcNormalize([point]));
  if (hex !== expected) fail("U+" + point.toString(16) + " is " + hex + ", the table says " + expected);
}
for (const [first, second, hex] of markPairRows) {
  const expected = codesToHex(nfcNormalize([Number(first), Number(second)]));
  if (hex !== expected) {
    fail("mark pair U+" + Number(first).toString(16) + " + U+" + Number(second).toString(16) + " is " + hex + ", the table says " + expected);
  }
}

let seed = 0x5eed1234;
function random() {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = seed;
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t = t ^ (t + Math.imul(t ^ (t >>> 7), t | 61));
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}
const pool = [0x61, 0x65, 0x6f, 0x41, 0x20, 0x31];
for (let code = 0xc0; code <= 0xff; code = code + 1) pool.push(code);
for (const mark of markList) pool.push(mark);
for (let code = HANGUL_L_BASE; code < HANGUL_L_BASE + 19; code = code + 1) pool.push(code);
for (let code = HANGUL_V_BASE; code < HANGUL_V_BASE + HANGUL_V_COUNT; code = code + 1) pool.push(code);
for (let code = HANGUL_T_BASE; code < HANGUL_T_BASE + HANGUL_T_COUNT; code = code + 1) pool.push(code);
for (let code = HANGUL_S_BASE; code < HANGUL_S_BASE + HANGUL_S_COUNT; code = code + 137) pool.push(code);
for (const [, , composite] of candidates) pool.push(composite);
const randomCases = [];
for (let n = 0; n < 600; n = n + 1) {
  const length = 1 + Math.floor(random() * 8);
  const codes = [];
  for (let k = 0; k < length; k = k + 1) codes.push(pool[Math.floor(random() * pool.length)]);
  randomCases.push(codes);
}
const randomSql = randomCases
  .map((codes) => "(" + sqlLiteral(String.fromCodePoint(...codes)) + ")")
  .join(",");
const randomRows = await rows("SELECT s, hex(nfc_normalize(s)) AS h FROM (VALUES " + randomSql + ") t(s)");
if (randomRows.length !== randomCases.length) fail("random probe returned " + randomRows.length + " rows");
for (const [text, hex] of randomRows) {
  const codes = [...text].map((c) => c.codePointAt(0));
  const expected = codesToHex(nfcNormalize(codes));
  if (hex !== expected) fail("random string " + JSON.stringify(text) + " is " + hex + ", the table says " + expected);
}

const anchors = [
  [[0x1100, 0x1175, 0x11a7], "EAB8B0E186A7"],
  [[0x1100, 0x1175], "EAB8B0"],
  [[0x1100, 0x1161], "EAB080"],
  [[0xac00, 0x11a8], "EAB081"],
  [[0xac00, 0x11c2], "EAB09B"],
  [[0xac00, 0x11a7], "EAB080E186A7"],
  [[0x61, 0x301], "C3A1"],
  [[0x65, 0x301, 0x11a7], "C3A9E186A7"],
  [[0x11a7], "E186A7"],
];
for (const [codes, want] of anchors) {
  const got = await oracleHex(codes);
  if (got !== want) fail("anchor " + JSON.stringify(codes) + " is " + got + ", expected " + want);
  if (codesToHex(nfcNormalize(codes)) !== want) fail("anchor " + JSON.stringify(codes) + " disagrees with the table");
}

process.stdout.write(
  "pin: " + keptPairs + " pairs, " + singleStep.size + " decompositions, " + classOf.size + " non-starters in " + classValues.size + " classes (UCD " + ucdVersion + ")\n" +
    "validated: " + points.length + " code points, " + markPairRows.length + " mark pairs, " + randomCases.length + " random strings\n",
);
// ---- emit the tables and the recorded oracle cases ---------------------------------------

const compositionEntries = [...compositionPairs.entries()]
  .map(([key, composite]) => [Math.floor(key / 0x110000), key % 0x110000, composite])
  .sort((a, b) => a[0] - b[0] || a[1] - b[1]);
const classEntries = [...classOf.entries()].sort((a, b) => a[0] - b[0]);
const decompositionKeys = [...singleStep.keys()].sort((a, b) => a - b);
const decompositionValues = [];
const decompositionOffsets = [0];
for (const key of decompositionKeys) {
  for (const part of decomposeCodePoint(key)) decompositionValues.push(part);
  decompositionOffsets.push(decompositionValues.length);
}

function hexList(values, perLine) {
  const lines = [];
  for (let i = 0; i < values.length; i = i + perLine) {
    lines.push("  " + values.slice(i, i + perLine).map((v) => "0x" + v.toString(16)).join(", ") + ",");
  }
  return "[\n" + lines.join("\n") + "\n]";
}

const tableText = [
  "///|",
  "/// NFC tables measured from the pinned DuckDB 2.0.1 oracle.",
  "///",
  "/// `nfc_combining_class_codes` with `nfc_combining_classes` is a sorted map from a code point",
  "/// to the ORDINAL combining class the pin's ordering implies. The values are not the UCD's",
  "/// class numbers: NFC only ever compares classes, so the pin's own pairwise ordering is what",
  "/// they encode, and 0 is any code point that behaves as a starter.",
  "///",
  "/// `nfc_decomposition_keys` with `nfc_decomposition_offsets` and `nfc_decomposition_values` is",
  "/// the FULL canonical decomposition of each key (Hangul is arithmetic and has no entry).",
  "///",
  "/// `nfc_composition_pairs` is a flat, sorted array of (first, second, composite) triples; the",
  "/// Hangul compositions are arithmetic and have no entry.",
  "///",
  "/// Generated by `node scripts/generate_nfc_tables.mjs`, which derives every entry from the pin",
  "/// and refuses to write a table it could not verify (every code point, the pin's whole",
  "/// non-starter ordering, and 600 seeded random strings). Do not edit these numbers by hand.",
  "///",
  "/// Measured on 2.0.1: " + classEntries.length + " non-starters in " + new Set(classOf.values()).size + " classes,",
  "/// " + decompositionKeys.length + " decompositions in " + decompositionValues.length + " code points, " + compositionEntries.length + " composition pairs.",
  "",
  "///|",
  "/// Sorted code points that are non-starters in the pin, with their ordinal class beside them.",
  "let nfc_combining_class_codes : Array[Int32] = " + hexList(classEntries.map(([code]) => code), 12),
  "",
  "///|",
  "/// The ordinal combining class of the code point at the same index above.",
  "let nfc_combining_classes : Array[Int32] = " + hexList(classEntries.map(([, value]) => value), 16),
  "",
  "///|",
  "/// Sorted code points with a canonical decomposition.",
  "let nfc_decomposition_keys : Array[Int32] = " + hexList(decompositionKeys, 12),
  "",
  "///|",
  "/// Where each key's decomposition starts in `nfc_decomposition_values`; one longer than the key array.",
  "let nfc_decomposition_offsets : Array[Int32] = " + hexList(decompositionOffsets, 16),
  "",
  "///|",
  "/// The concatenated decompositions, in `nfc_decomposition_keys` order.",
  "let nfc_decomposition_values : Array[Int32] = " + hexList(decompositionValues, 12),
  "",
  "///|",
  "/// Sorted (first, second, composite) triples; the Hangul compositions are arithmetic.",
  "let nfc_composition_pairs : Array[Int32] = " + hexList(compositionEntries.flat(), 9),
  "",
].join("\n");

// ---- recorded oracle cases ---------------------------------------------------------------

const recorded = [];
function record(inputCodes, hex) {
  const expected = hexToCodes(hex);
  recorded.push([inputCodes, expected]);
}
for (const [codes] of anchors) record(codes, await oracleHex(codes));
for (let i = 0; i < candidates.length; i = i + 8) {
  const [a, b] = candidates[i];
  const hex = pairAnswer.get(a + ":" + b);
  if (hex !== undefined) record([a, b], hex);
}
for (let i = 0; i < unstable.length; i = i + 16) {
  const [cp, hex] = unstable[i];
  record([Number(cp)], hex);
}
for (let i = 0; i < markPairRows.length; i = i + 5000) {
  const [first, second, hex] = markPairRows[i];
  record([Number(first), Number(second)], hex);
}
for (const [text, hex] of randomRows.slice(0, 120)) {
  record([...text].map((c) => c.codePointAt(0)), hex);
}

const caseText = [
  "///|",
  "/// Recorded oracle output for `nfc_normalize`.",
  "///",
  "/// Every input and expected output below was produced by the pinned DuckDB 2.0.1 oracle and is",
  "/// re-derived by `node scripts/generate_nfc_tables.mjs`; nfc.mbt applies the generated tables to",
  "/// these records. Inputs and outputs are code points because a combining mark or a jamo would",
  "/// be unreadable as a source literal.",
  "///",
  "/// Generated by `node scripts/generate_nfc_tables.mjs`; do not edit by hand. `moon fmt`",
  "/// normalizes the layout, so regeneration is followed by a format run.",
  "",
  "///|",
  "/// Render code points as a string, the form both sides of a recorded case are compared in.",
  "fn nfc_cp_text(codes : Array[Int32]) -> String {",
  "  let out = StringBuilder()",
  "  for code in codes {",
  "    out.write_char(code.unsafe_to_char())",
  "  }",
  "  out.to_string()",
  "}",
  "",
  "///|",
  "/// Recorded cases: " + recorded.length + " (the Hangul anchors, sampled composition pairs,",
  "/// sampled exclusions, sampled non-starter pairs and seeded random strings).",
  "fn nfc_oracle_cases() -> Array[(Array[Int32], Array[Int32])] {",
  "  [",
  ...recorded.map(([input, expected]) => "    ([" + input.join(", ") + "], [" + expected.join(", ") + "]),"),
  "  ]",
  "}",
  "",
  "///|",
  "/// Every recorded case must reproduce the oracle's answer.",
  "test \"nfc_normalize matches the recorded oracle cases\" {",
  "  for case in nfc_oracle_cases() {",
  "    let (input, expected) = case",
  "    let actual = nfc_normalize_string(nfc_cp_text(input))",
  "    let want = nfc_cp_text(expected)",
  "    if actual != want {",
  "      fail(",
  "        \"nfc_normalize(\" +",
  "        nfc_cp_text(input) +",
  "        \") is \" +",
  "        actual +",
  "        \", expected \" +",
  "        want,",
  "      )",
  "    }",
  "  }",
  "}",
  "",
].join("\n");

writeFileSync(TABLES, tableText);
writeFileSync(CASES, caseText);
console.log("wrote " + TABLES + " and " + CASES);
console.log("  " + classEntries.length + " non-starters, " + decompositionKeys.length + " decompositions, " + compositionEntries.length + " pairs, " + recorded.length + " recorded cases");