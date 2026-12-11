#!/usr/bin/env node
// Compare @f12o/duckdb (Pure MoonBit -> JS ESM / Wasm-GC) against @duckdb/duckdb-wasm
// across bundle size, cold-start TTFQ, and 1k / 10k / 100k query latency.
//
// Usage:
//   node scripts/bench_vs_duckdb_wasm.mjs
//   node scripts/bench_vs_duckdb_wasm.mjs --update-readme
//   node scripts/bench_vs_duckdb_wasm.mjs --check-readme
//
// A normal run (re)writes benchmarks/vs_duckdb_wasm.json, which is the committed record
// of one measured run. --check-readme renders the table from that record and compares it
// with README.mbt.md, so the gate is deterministic; it deliberately does not re-measure,
// because timings cannot be reproduced exactly and a check that compares them could never
// pass twice.

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { arch, cpus, hostname, platform, release } from "node:os";
import { dirname, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { brotliCompressSync, constants as zlibConst, gzipSync } from "node:zlib";

const require = createRequire(import.meta.url);
const root = process.cwd();
const args = new Set(process.argv.slice(2));

const README_PATH = resolve(root, "README.mbt.md");
const REPORT_PATH = resolve(root, "benchmarks/vs_duckdb_wasm.json");
const DIST_DIR = resolve(root, "packages/duckdb/dist/bindings");
const CORE_JS = resolve(DIST_DIR, "core.mjs");
const WRAPPER_JS = resolve(DIST_DIR, "js.mjs");
const API_JS = resolve(DIST_DIR, "api.mjs");
const CORE_WASM = resolve(DIST_DIR, "core.wasm");
const WASM_JS = resolve(DIST_DIR, "wasm.mjs");
const README_START = "<!-- bench:vs-duckdb-wasm:start -->";
const README_END = "<!-- bench:vs-duckdb-wasm:end -->";

function fmtSize(bytes) {
  if (bytes == null) return "N/A";
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
  return `${(bytes / 1024).toFixed(1)} KB`;
}

function fmtMs(us) {
  return us == null ? "N/A" : `${(us / 1000).toFixed(2)} ms`;
}

function fmtTtfq(ms) {
  return ms == null ? "N/A" : `${ms} ms`;
}

// The table is rendered identically by a measurement run and by --check-readme. Every
// number comes from the report, never from the current machine, so a check is stable.
function buildMarkdown(report) {
  const q10k = report.queries["10000"];
  const q100k = report.queries["100000"];
  const query = (scale, engine, name) =>
    fmtMs(scale?.[engine]?.[name]);
  return [
    "| Metric | `@f12o/duckdb` (Pure JS) | `@duckdb/duckdb-wasm` (base) |",
    "|---|---|---|",
    `| Bundle (Raw / gzip / brotli) | ${fmtSize(report.bundle.f12oDuckdbJs.raw)} / ${fmtSize(report.bundle.f12oDuckdbJs.gzip)} / ${fmtSize(report.bundle.f12oDuckdbJs.brotli)} | ${fmtSize(report.bundle.duckdbWasm.raw)} / ${fmtSize(report.bundle.duckdbWasm.gzip)} / ${fmtSize(report.bundle.duckdbWasm.brotli)} |`,
    `| TTFQ (cold start, median) | ${fmtTtfq(report.ttfqMs.f12oDuckdbJs)} | ${fmtTtfq(report.ttfqMs.duckdbWasm)} |`,
    `| 10k rows GROUP BY | ${query(q10k, "f12oDuckdbJsUs", "group_by")} | ${query(q10k, "duckdbWasmUs", "group_by")} |`,
    `| 10k rows ORDER BY LIMIT 10 | ${query(q10k, "f12oDuckdbJsUs", "top_n")} | ${query(q10k, "duckdbWasmUs", "top_n")} |`,
    `| 100k rows GROUP BY | ${query(q100k, "f12oDuckdbJsUs", "group_by")} | ${query(q100k, "duckdbWasmUs", "group_by")} |`,
    `| 100k rows ORDER BY LIMIT 10 | ${query(q100k, "f12oDuckdbJsUs", "top_n")} | ${query(q100k, "duckdbWasmUs", "top_n")} |`,
    `| Edge / Sync API | Yes (no Worker, no Wasm loader) | Async Worker / Wasm init |`,
  ].join("\n");
}

function readReadmeSection() {
  const readme = readFileSync(README_PATH, "utf8");
  const start = readme.indexOf(README_START);
  const end = readme.indexOf(README_END);
  if (start < 0 || end < 0 || end < start) {
    console.error("README.mbt.md is missing bench:vs-duckdb-wasm markers");
    process.exit(1);
  }
  return {
    readme,
    section: readme.slice(start + README_START.length, end).trim(),
  };
}

if (args.has("--check-readme")) {
  if (!existsSync(REPORT_PATH)) {
    console.error(`missing ${REPORT_PATH}; run: pnpm run bench:vs-wasm -- --update-readme`);
    process.exit(1);
  }
  const report = JSON.parse(readFileSync(REPORT_PATH, "utf8"));
  const { section } = readReadmeSection();
  const expected = buildMarkdown(report);
  if (section !== expected) {
    console.error(
      "README.mbt.md benchmark table does not match benchmarks/vs_duckdb_wasm.json; run: pnpm run bench:vs-wasm -- --update-readme",
    );
    process.exit(1);
  }
  console.log("README.mbt.md benchmark table matches benchmarks/vs_duckdb_wasm.json");
  process.exit(0);
}

if (!existsSync(WRAPPER_JS)) {
  console.error("missing packages/duckdb/dist/bindings/js.mjs; run: pnpm run build:bindings");
  process.exit(2);
}

// The pinned duckdb-wasm ships one WebAssembly build per release line. `base` is the
// single-threaded build this repository tests against; `eh` is the older name.
const wasmDist = dirname(require.resolve("@duckdb/duckdb-wasm"));
const wasmPkg = JSON.parse(readFileSync(resolve(wasmDist, "..", "package.json"), "utf8"));
const wasmBuild = existsSync(resolve(wasmDist, "duckdb-base.wasm")) ? "base" : "eh";
const wasmModule = resolve(wasmDist, `duckdb-${wasmBuild}.wasm`);
const wasmNodeWorker = resolve(wasmDist, `duckdb-node-${wasmBuild}.worker.cjs`);
const wasmBrowserWorker = resolve(wasmDist, `duckdb-browser-${wasmBuild}.worker.js`);

function measureSizes(paths) {
  let raw = 0;
  let gzip = 0;
  let brotli = 0;
  for (const p of paths) {
    const buf = readFileSync(p);
    raw += buf.length;
    gzip += gzipSync(buf, { level: 9 }).length;
    brotli += brotliCompressSync(buf, {
      params: { [zlibConst.BROTLI_PARAM_QUALITY]: 11 },
    }).length;
  }
  return { raw, gzip, brotli };
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function measureTtfqMs(scriptCode, runs = 5) {
  const samples = [];
  for (let i = 0; i < runs; i += 1) {
    const out = execFileSync(process.execPath, ["--input-type=module", "-e", scriptCode], {
      cwd: root,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
    const val = Number(out.split("\n").pop());
    if (!Number.isFinite(val)) {
      throw new Error(`unexpected TTFQ output: ${out}`);
    }
    samples.push(val);
  }
  return Number(median(samples).toFixed(2));
}

// 1. Bundle size comparison
const bundle = {
  f12oDuckdbJs: measureSizes([CORE_JS, WRAPPER_JS, API_JS]),
  f12oDuckdbWasmGc: existsSync(CORE_WASM)
    ? measureSizes([CORE_WASM, WASM_JS, API_JS])
    : null,
  duckdbWasm: measureSizes([wasmModule, wasmBrowserWorker, resolve(wasmDist, "duckdb-browser.mjs")]),
};

// 2. Cold-start TTFQ (separate process per run)
const ttfqMs = {
  f12oDuckdbJs: measureTtfqMs(`
    import { performance } from "node:perf_hooks";
    const t0 = performance.now();
    const { Database } = await import("./packages/duckdb/dist/bindings/js.mjs");
    const db = new Database();
    db.query("SELECT 1 AS ok");
    db.close();
    console.log((performance.now() - t0).toFixed(3));
  `),
  duckdbWasm: null,
};

const duckdbWasmBlockingScript = `
  import { performance } from "node:perf_hooks";
  import { createRequire } from "node:module";
  import { dirname, resolve } from "node:path";
  const require = createRequire(import.meta.url);
  const t0 = performance.now();
  const duckdb = require("@duckdb/duckdb-wasm/dist/duckdb-node-blocking.cjs");
  const dist = dirname(require.resolve("@duckdb/duckdb-wasm"));
  const db = await duckdb.createDuckDB({
    ${JSON.stringify(wasmBuild)}: {
      mainModule: resolve(dist, ${JSON.stringify(`duckdb-${wasmBuild}.wasm`)}),
      mainWorker: resolve(dist, ${JSON.stringify(`duckdb-node-${wasmBuild}.worker.cjs`)}),
    },
  }, new duckdb.VoidLogger(), duckdb.NODE_RUNTIME);
  await db.instantiate();
  const conn = db.connect();
  conn.query("SELECT 1 AS ok");
  conn.close();
  console.log((performance.now() - t0).toFixed(3));
`;

try {
  ttfqMs.duckdbWasm = measureTtfqMs(duckdbWasmBlockingScript);
} catch (err) {
  console.error("warning: failed to measure DuckDB-Wasm TTFQ:", err.message);
}

// 3. Query latency across 1k / 10k / 100k rows
const { Database } = await import(WRAPPER_JS);
const scales = [1_000, 10_000, 100_000];
// No join row on purpose. A join above the engine's cross-join bound is refused by name
// (`not_supported: cross join row count ... above this engine's bound`), and below it the plan
// is a filtered cross join, not a hash join; either way the label would not describe what ran.
const querySpecs = [
  {
    name: "group_by",
    sql: "SELECT b, COUNT(*) AS cnt, SUM(a) AS total FROM t GROUP BY b",
  },
  {
    name: "top_n",
    sql: "SELECT a, b FROM t ORDER BY a DESC LIMIT 10",
  },
];

function makeBatchInsert(table, rows, buildTuple) {
  const statements = [];
  const batch = 500;
  for (let start = 0; start < rows; start += batch) {
    const stop = Math.min(start + batch, rows);
    const tuples = [];
    for (let i = start; i < stop; i += 1) tuples.push(buildTuple(i));
    statements.push(`INSERT INTO ${table} VALUES ${tuples.join(", ")}`);
  }
  return statements;
}

function benchF12o(rows) {
  const db = new Database();
  db.execute("CREATE TABLE t (a INTEGER, b INTEGER)");
  for (const s of makeBatchInsert("t", rows, (i) => `(${i}, ${i % 97})`)) db.execute(s);

  const results = {};
  for (const q of querySpecs) {
    db.execute(q.sql); // warmup
    const samples = [];
    for (let r = 0; r < 5; r += 1) {
      const t0 = performance.now();
      db.query(q.sql);
      samples.push((performance.now() - t0) * 1000);
    }
    results[q.name] = Math.round(median(samples));
  }
  db.close();
  return results;
}

async function createDuckDbWasmBlocking() {
  const duckdb = require("@duckdb/duckdb-wasm/dist/duckdb-node-blocking.cjs");
  const db = await duckdb.createDuckDB({
    [wasmBuild]: {
      mainModule: wasmModule,
      mainWorker: wasmNodeWorker,
    },
  }, new duckdb.VoidLogger(), duckdb.NODE_RUNTIME);
  await db.instantiate();
  return db;
}

async function benchDuckDbWasm(rows) {
  const db = await createDuckDbWasmBlocking();
  const conn = db.connect();
  conn.query("CREATE TABLE t (a INTEGER, b INTEGER)");
  for (const s of makeBatchInsert("t", rows, (i) => `(${i}, ${i % 97})`)) conn.query(s);

  const results = {};
  for (const q of querySpecs) {
    conn.query(q.sql); // warmup
    const samples = [];
    for (let r = 0; r < 5; r += 1) {
      const t0 = performance.now();
      const tbl = conn.query(q.sql);
      tbl.toArray();
      samples.push((performance.now() - t0) * 1000);
    }
    results[q.name] = Math.round(median(samples));
  }
  conn.close();
  return results;
}

const queries = {};
let wasmBenchAvailable = true;
for (const rows of scales) {
  const f12oDuckdbJsUs = benchF12o(rows);
  let duckdbWasmUs = null;
  if (wasmBenchAvailable) {
    try {
      duckdbWasmUs = await benchDuckDbWasm(rows);
    } catch (err) {
      wasmBenchAvailable = false;
      console.error("warning: failed to measure DuckDB-Wasm queries:", err.message);
    }
  }
  queries[String(rows)] = { f12oDuckdbJsUs, duckdbWasmUs };
}

const pkg = JSON.parse(readFileSync(resolve(root, "packages/duckdb/package.json"), "utf8"));
const moonVersion = execFileSync("moon", ["version"], { encoding: "utf8" }).trim();

const report = {
  measuredAt: new Date().toISOString(),
  machine: {
    hostname: hostname(),
    platform: platform(),
    arch: arch(),
    release: release(),
    cpus: cpus().length,
    model: (cpus()[0] || {}).model || "unknown",
  },
  versions: {
    f12oDuckdb: pkg.version,
    duckdbWasm: wasmPkg.version,
    duckdbWasmBuild: wasmBuild,
    moon: moonVersion,
    node: process.version,
  },
  bundle,
  ttfqMs,
  queries,
};

mkdirSync(resolve(root, "benchmarks"), { recursive: true });
writeFileSync(REPORT_PATH, JSON.stringify(report, null, 2) + "\n");

const markdownTable = buildMarkdown(report);
console.log(`wrote ${REPORT_PATH}\n\n${markdownTable}`);

if (args.has("--update-readme")) {
  const { readme } = readReadmeSection();
  const updated = `${readme.slice(0, readme.indexOf(README_START))}${README_START}\n${markdownTable}\n${readme.slice(readme.indexOf(README_END))}`;
  if (updated !== readme) {
    writeFileSync(README_PATH, updated);
    console.log("updated README.mbt.md benchmark table");
  } else {
    console.log("README.mbt.md benchmark table already up to date");
  }
}
