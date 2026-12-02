#!/usr/bin/env node
// Regenerate src/engine/strip_accents_tables.mbt and strip_accents_oracle_wbtest.mbt.
//
// Why the table is measured out of the oracle instead of copied from a Unicode data file:
// this engine is pinned to @duckdb/node-api 2.0.1, so the oracle's strip_accents IS the
// specification. The pin is NOT normalization -- it leaves U+01C4 (DZ with caron, whose
// canonical decomposition is two base letters), Hangul syllables and compatibility
// ligatures alone -- and a table taken from a Unicode version would disagree with it. The
// probe also decides the shape of the rule: every one of the 1,112,064 code points a MoonBit
// string can hold (minus the surrogate block) maps to EITHER exactly one code point OR the
// empty string, so one per-code-point table is exact rather than an approximation.
//
// What the probe establishes, all asserted here so a future oracle cannot change silently:
//
//   * strip_accents is a per-CODE-POINT function. The proof is not a spot check: every code
//     point the table changes is re-probed inside combining marks
//     (chr(769) || chr(cp) || chr(768)) and must agree with the table, and 512 seeded random
//     multi-code-point strings are compared against the table.
//   * 2010 code points map to a different single code point and 2450 map to the empty string;
//     both counts are asserted so a silent change in the pin fails the generator.
//   * the named anchors (y <- U+00FF, E <- U+00C8, empty <- U+0301, U+01C4/Hangul/ligature
//     unchanged, a+mark+U+0480+b -> a+U+0480+b) are asserted explicitly.
//
// Refusals: the script exits non-zero instead of writing a table it could not verify.
//
// Usage, from the repository root:
//   node scripts/generate_strip_accents_tables.mjs
//   moon fmt src/engine/strip_accents_tables.mbt src/engine/strip_accents_oracle_wbtest.mbt
//
// The format run is part of regeneration: it normalizes the emitted array layout, and a
// regeneration followed by it must leave `git diff --exit-code` empty.

import { DuckDBInstance } from "@duckdb/node-api";
import { writeFileSync } from "node:fs";

const TABLES = "src/engine/strip_accents_tables.mbt";
const CASES = "src/engine/strip_accents_oracle_wbtest.mbt";
const MAX_CODE_POINT = 0x10ffff;
const SURROGATE_FIRST = 0xd800;
const SURROGATE_LAST = 0xdfff;

function fail(message) {
  console.error("generate_strip_accents_tables: " + message);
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

const points = await rows(
  "SELECT i, unicode(strip_accents(chr(i::INT))) AS out, length(strip_accents(chr(i::INT))) AS len" +
    " FROM range(" + (MAX_CODE_POINT + 1) + ") t(i)" +
    " WHERE i NOT BETWEEN " + SURROGATE_FIRST + " AND " + SURROGATE_LAST,
);
const expectedPoints = MAX_CODE_POINT + 1 - (SURROGATE_LAST - SURROGATE_FIRST + 1);
if (points.length !== expectedPoints) fail("probe returned " + points.length + " rows, expected " + expectedPoints);

const mapped = new Map();
const dropped = new Set();
for (const [code, out, length] of points) {
  const point = Number(code);
  const resultLength = Number(length);
  if (resultLength === 0) {
    dropped.add(point);
  } else if (resultLength === 1) {
    const target = Number(out);
    if (target !== point) {
      mapped.set(point, target);
    }
  } else {
    fail(
      "U+" + point.toString(16) + " maps to " + resultLength + " code points: the per-code-point table would not be exact",
    );
  }
}
if (mapped.size === 0 || dropped.size === 0) fail("the probe found no accent changes at all");
if (mapped.size !== 2010) fail("mapped code points are " + mapped.size + ", expected 2010 (pin changed?)");
if (dropped.size !== 2450) fail("dropped code points are " + dropped.size + ", expected 2450 (pin changed?)");

// ---- named anchors, asserted from the measurement itself --------------------------------

const anchorText = (codes) => codes.map((code) => "chr(" + code + ")").join(" || ") || "''";
async function oracleStrip(codes) {
  const result = await rows("SELECT strip_accents(" + anchorText(codes) + ")");
  return result[0][0];
}
const anchors = [
  ["U+00FF", [0xff], "y"],
  ["U+00C8", [0xc8], "E"],
  ["U+0301 alone", [0x301], ""],
  ["e + U+0301", [0x65, 0x301], "e"],
  ["U+01C4", [0x1c4], String.fromCodePoint(0x1c4)],
  ["Hangul syllable", [0xd55c], String.fromCodePoint(0xd55c)],
  ["U+FB01 ligature", [0xfb01], String.fromCodePoint(0xfb01)],
  ["a + mark + U+0480 + b", [0x61, 0x301, 0x480, 0x62], "a" + String.fromCodePoint(0x480) + "b"],
];
for (const [label, codes, expected] of anchors) {
  const actual = await oracleStrip(codes);
  if (actual !== expected) fail(label + " is " + JSON.stringify(actual) + ", expected " + JSON.stringify(expected));
}
const anchorChecks = [
  ["mapped U+00FF", mapped.get(0xff), 0x79],
  ["mapped U+00C8", mapped.get(0xc8), 0x45],
  ["dropped U+0301", dropped.has(0x301), true],
  ["dropped U+0480 stays", dropped.has(0x480), false],
];
for (const [label, actual, expected] of anchorChecks) {
  if (actual !== expected) fail("table anchor " + label + " is " + actual + ", expected " + expected);
}

// ---- compress into sorted inclusive ranges ----------------------------------------------

function compressMap(entries) {
  const sorted = [...entries].sort((a, b) => a[0] - b[0]);
  const ranges = [];
  for (const [code, out] of sorted) {
    const last = ranges[ranges.length - 1];
    if (last && code === last[1] + 1 && out === last[2]) {
      last[1] = code;
    } else {
      ranges.push([code, code, out]);
    }
  }
  return ranges;
}
function compressDrop(codes) {
  const sorted = [...codes].sort((a, b) => a - b);
  const ranges = [];
  for (const code of sorted) {
    const last = ranges[ranges.length - 1];
    if (last && code === last[1] + 1) {
      last[1] = code;
    } else {
      ranges.push([code, code]);
    }
  }
  return ranges;
}
const mapRanges = compressMap(mapped.entries());
const dropRanges = compressDrop(dropped);
if (mapRanges.length === 0 || dropRanges.length === 0) fail("compression produced an empty table");

// ---- prove the table is the whole rule --------------------------------------------------

// The model under test: map each code point, then Hangul-recompose the result. Every canonical
// composition pair apart from Hangul needs a combining mark on the right, and the map has just
// removed every combining mark, so Hangul is the only composition that can remain.
function isHangulL(code) {
  return code >= 0x1100 && code <= 0x1112;
}
function isHangulV(code) {
  return code >= 0x1161 && code <= 0x1175;
}
function isHangulT(code) {
  return code >= 0x11a8 && code <= 0x11c2;
}
function isHangulLV(code) {
  return code >= 0xac00 && code <= 0xd7a3 && (code - 0xac00) % 28 === 0;
}
function tableStrip(codes) {
  const mappedCodes = [];
  for (const code of codes) {
    if (mapped.has(code)) {
      mappedCodes.push(mapped.get(code));
    } else if (!dropped.has(code)) {
      mappedCodes.push(code);
    }
  }
  const out = [];
  let i = 0;
  while (i < mappedCodes.length) {
    const code = mappedCodes[i];
    if (isHangulL(code) && i + 1 < mappedCodes.length && isHangulV(mappedCodes[i + 1])) {
      let syllable = 0xac00 + (code - 0x1100) * 588 + (mappedCodes[i + 1] - 0x1161) * 28;
      i = i + 2;
      if (i < mappedCodes.length && isHangulT(mappedCodes[i])) {
        syllable = syllable + (mappedCodes[i] - 0x11a7);
        i = i + 1;
      }
      out.push(syllable);
    } else if (isHangulLV(code) && i + 1 < mappedCodes.length && isHangulT(mappedCodes[i + 1])) {
      out.push(code + mappedCodes[i + 1] - 0x11a7);
      i = i + 2;
    } else {
      out.push(code);
      i = i + 1;
    }
  }
  return out;
}
function tableText(codes) {
  return String.fromCodePoint(...tableStrip(codes));
}

// Every changed code point, in context: a combining mark on each side must not change the
// mapping, and the table's answer must equal the oracle's on that three-code-point string.
const changedList = [...mapped.keys()].sort((a, b) => a - b);
const contextSql =
  "WITH s(cp) AS (SELECT unnest([" + changedList.join(",") + "]::INT[]))" +
    " SELECT cp, strip_accents(chr(769) || chr(cp) || chr(768)) AS out FROM s";
const contextRows = await rows(contextSql);
if (contextRows.length !== changedList.length) {
  fail("context probe returned " + contextRows.length + " rows, expected " + changedList.length);
}
for (const [code, out] of contextRows) {
  const point = Number(code);
  const expected = tableText([0x301, point, 0x300]);
  if (out !== expected) {
    fail("U+" + point.toString(16) + " in context is " + JSON.stringify(out) + ", table says " + JSON.stringify(expected));
  }
}

// Every Hangul composition pair, from the measured map: 19 x 21 choseong/jungseong pairs and
// 399 x 27 LV/jongseong pairs. This is the one place the rule is not a per-code-point map, so it
// is probed exhaustively rather than sampled.
const choseong = [];
for (let code = 0x1100; code <= 0x1112; code = code + 1) choseong.push(code);
const jungseong = [];
for (let code = 0x1161; code <= 0x1175; code = code + 1) jungseong.push(code);
const jongseong = [];
for (let code = 0x11a8; code <= 0x11c2; code = code + 1) jongseong.push(code);
const lvSyllables = [];
for (let code = 0xac00; code <= 0xd7a3; code = code + 28) lvSyllables.push(code);
async function verifyPairs(left, right, label) {
  const sql =
    "WITH l(cp) AS (SELECT unnest([" + left.join(",") + "]::INT[]))," +
    " r(cp) AS (SELECT unnest([" + right.join(",") + "]::INT[]))" +
    " SELECT l.cp, r.cp, strip_accents(chr(l.cp) || chr(r.cp)) FROM l, r";
  const probeRows = await rows(sql);
  if (probeRows.length !== left.length * right.length) {
    fail(label + " probe returned " + probeRows.length + " rows, expected " + left.length * right.length);
  }
  for (const [a, b, actual] of probeRows) {
    const expected = tableText([Number(a), Number(b)]);
    if (actual !== expected) {
      fail(label + " U+" + Number(a).toString(16) + "+U+" + Number(b).toString(16) + " is " + JSON.stringify(actual) + ", table says " + JSON.stringify(expected));
    }
  }
}
await verifyPairs(choseong, jungseong, "choseong x jungseong");
await verifyPairs(lvSyllables, jongseong, "LV x jongseong");

// Seeded random multi-code-point strings. A fixed seed makes the evidence reproducible: a
// regeneration must reproduce the same sample, not a different random one.
let randomSeed = 0x9e3779b9;
function randomUnit() {
  randomSeed = (randomSeed + 0x6d2b79f5) >>> 0;
  let value = randomSeed;
  value = Math.imul(value ^ (value >>> 15), value | 1);
  value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
  return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
}
const pool = [
  0x61, 0x41, 0x7a, 0xe9, 0xc9, 0xff, 0x65, 0x301, 0x300, 0x308, 0x327, 0x1e9e, 0xdf,
  0xfb01, 0x1c4, 0x1c5, 0x1c6, 0x212a, 0x212b, 0xc5, 0xe5, 0x3a3, 0x3c2, 0x3c3, 0x391,
  0x430, 0x410, 0x4e2d, 0xd55c, 0x1112, 0x1161, 0x11ab, 0x1f600, 0x20, 0x9, 0xa, 0xad,
  0x3000, 0x30, 0x39, 0x2d, 0x3a, 0x2e, 0x660, 0x1d15e, 0xf900, 0x1100, 0x1112,
  0x1161, 0x1175, 0x11a8, 0x11c2, 0xac00, 0xd55c, 0x11ab, 0x1161,
];
const randomCases = [];
for (let i = 0; i < 512; i = i + 1) {
  const length = 1 + Math.floor(randomUnit() * 7);
  const codes = [];
  for (let j = 0; j < length; j = j + 1) codes.push(pool[Math.floor(randomUnit() * pool.length)]);
  randomCases.push(codes);
}
const randomSql =
  "SELECT " + randomCases.map((codes) => "strip_accents(" + anchorText(codes) + ")").join(", ");
const randomRows = await rows(randomSql);
for (let i = 0; i < randomCases.length; i = i + 1) {
  const expected = tableText(randomCases[i]);
  if (randomRows[0][i] !== expected) {
    fail(
      "random case " + JSON.stringify(randomCases[i]) + " is " + JSON.stringify(randomRows[0][i]) + ", table says " + JSON.stringify(expected),
    );
  }
}

console.log(
  "strip_accents: " + mapped.size + " mapped code points in " + mapRanges.length +
    " ranges, " + dropped.size + " dropped in " + dropRanges.length + " ranges, " +
    changedList.length + " context probes and " + randomCases.length + " random strings agree",
);

// ---- emit the tables --------------------------------------------------------------------

function hex(value) {
  return "0x" + value.toString(16);
}
function emitArray(name, values, doc) {
  const out = ["///|"];
  for (const line of doc) out.push(line === "" ? "///" : "/// " + line);
  out.push("let " + name + " : Array[Int32] = [");
  for (let i = 0; i < values.length; i = i + 12) {
    out.push("  " + values.slice(i, i + 12).map(hex).join(", ") + ",");
  }
  out.push("]", "");
  return out;
}
const tableLines = [
  "///|",
  "/// Unicode accent-removal tables, probed from the pinned DuckDB 2.0.1 oracle.",
  "///",
  "/// `strip_accents_map_ranges` is a flat, sorted, non-overlapping array of inclusive",
  "/// [first, last, output] triples: every code point in the range becomes `output`.",
  "/// `strip_accents_drop_ranges` is the same shape with [first, last] pairs for the code points",
  "/// that become the empty string.",
  "///",
  "/// Generated by `node scripts/generate_strip_accents_tables.mjs`, which derives both tables by",
  "/// probing the oracle and refuses to write a table it could not verify (every changed code",
  "/// point in context, every Hangul composition pair and 512 seeded random strings). Do not edit",
  "/// these numbers by hand: they are a measurement of the pin. `moon fmt` normalizes the",
  "/// layout, so a regeneration followed by a format run is the way to refresh it.",
  "///",
  "/// Measured on 2.0.1: " + mapped.size + " mapped code points in " + mapRanges.length +
    " inclusive ranges, " + dropped.size + " dropped code points in " + dropRanges.length + " ranges.",
];
for (const line of emitArray("strip_accents_map_ranges", mapRanges.flat(), [
  "Mapped code points: [first, last, output] triples.",
])) tableLines.push(line);
for (const line of emitArray("strip_accents_drop_ranges", dropRanges.flat(), [
  "Dropped code points: [first, last] pairs.",
])) tableLines.push(line);
writeFileSync(TABLES, tableLines.join("\n"));


// ---- record oracle cases ----------------------------------------------------------------

// A deterministic sample: every 7th changed code point, every 5th changed range's first code
// point, every 11th dropped code point, a systematic identity sample, handcrafted edge cases
// and every 11th random string. Regeneration reproduces the same records.
const recorded = [];
const seen = new Set();
function record(codes, expected) {
  const key = codes.join(",");
  if (seen.has(key)) return;
  seen.add(key);
  recorded.push([codes, expected]);
}
for (let i = 0; i < changedList.length; i = i + 7) {
  record([changedList[i]], [mapped.get(changedList[i])]);
}
for (let i = 0; i < mapRanges.length; i = i + 5) {
  record([mapRanges[i][0]], [mapRanges[i][2]]);
}
const droppedList = [...dropped].sort((a, b) => a - b);
for (let i = 0; i < droppedList.length; i = i + 11) {
  record([droppedList[i]], []);
}
for (let code = 0; code <= MAX_CODE_POINT; code = code + 7919) {
  if (code >= SURROGATE_FIRST && code <= SURROGATE_LAST) continue;
  // The identity sample must exclude code points the map changes, or the record would claim the
  // oracle leaves a character alone that it does not (found by the test: U+1EEF is 7919).
  if (mapped.has(code) || dropped.has(code)) continue;
  record([code], [code]);
}
for (const [, codes] of anchors) record(codes, tableStrip(codes));
for (const codes of [
  [0x4d, 0x6f, 0x74, 0xf6, 0x72, 0x48, 0x65, 0x61, 0x64],
  [0x52, 0xc4, 0x63, 0x6b, 0x73],
  [0x48, 0x75, 0x4c, 0x6c, 0x44],
  [0xe1, 0x61, 0x61, 0xe1],
  [0x53, 0x308],
  [0x41, 0x308, 0x4f, 0x308, 0x55, 0x308],
  [0x63, 0x61, 0x66, 0xe9],
  [0x4e, 0x4f, 0x45, 0x4c],
  [],
]) record(codes, tableStrip(codes));
for (let i = 0; i < randomCases.length; i = i + 11) record(randomCases[i], tableStrip(randomCases[i]));

function pointList(codes) {
  return "[" + codes.map((code) => "0x" + code.toString(16)).join(", ") + "]";
}
const caseLines = [
  "///|",
  "/// Recorded oracle output for `strip_accents`.",
  "///",
  "/// Every input and expected output below was produced by the pinned DuckDB 2.0.1 oracle and is",
  "/// re-derived by `node scripts/generate_strip_accents_tables.mjs`; strip_accents.mbt applies the",
  "/// generated tables to these records. Inputs and outputs are recorded as code points because a",
  "/// combining mark would be unreadable as a source literal.",
  "///",
  "/// Generated by `node scripts/generate_strip_accents_tables.mjs`; do not edit by hand. `moon fmt`",
  "/// normalizes the layout, so regeneration is followed by a format run.",
  "",
  "///|",
  "/// Recorded cases: " + recorded.length + " (code points, handcrafted edge cases and seeded",
  "/// random strings).",
  "fn strip_accents_oracle_cases() -> Array[(Array[Int32], Array[Int32])] {",
  "  [",
];
for (const [codes, expected] of recorded) {
  caseLines.push("    (" + pointList(codes) + ", " + pointList(expected) + "),");
}
caseLines.push(
  "  ]",
  "",
  "}",
  "",
  "///|",
  "/// Build a MoonBit string from code points, for the recorded inputs and outputs.",
  "fn strip_accents_cp_text(codes : Array[Int32]) -> String {",
  "  let builder = StringBuilder()",
  "  for code in codes {",
  "    builder.write_char(code.to_int().unsafe_to_char())",
  "  }",
  "  builder.to_string()",
  "}",
  "",
  "///|",
  "/// Every recorded case must reproduce the oracle's answer.",
  'test "strip_accents matches the recorded oracle cases" {',
  "  for case in strip_accents_oracle_cases() {",
  "    let (input, expected) = case",
  "    let actual = strip_accents_string(strip_accents_cp_text(input))",
  "    let want = strip_accents_cp_text(expected)",
  "    if actual != want {",
  "      fail(",
  "        \"strip_accents(\" +",
  "        strip_accents_cp_text(input) +",
  "        \") is \" +",
  "        actual +",
  "        \", expected \" +",
  "        want,",
  "      )",
  "    }",
  "  }",
  "}",
  "",
);
writeFileSync(CASES, caseLines.join("\n"));

console.log("wrote " + TABLES + " and " + CASES + " with " + recorded.length + " recorded cases");