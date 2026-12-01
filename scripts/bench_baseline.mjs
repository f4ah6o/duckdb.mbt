#!/usr/bin/env node
// Capture the engine benchmark baseline into benchmarks/baseline.json.
//
// Why: the storage rewrite (P0 items 6-10) has to be shown to help. That needs a number taken
// before the rewrite starts, on a named machine, with the unit written down. Reconstructing a
// baseline afterwards from memory is not a baseline.
//
// Units are microseconds because that is what moonbitlang/core/bench returns; the first version
// of the engine benchmark mislabelled them milliseconds and reported an 8-second load of 1,000
// rows. A wrong unit in a baseline is worse than no baseline.

import { execFileSync } from "node:child_process";
import { statSync, writeFileSync, mkdirSync } from "node:fs";
import { hostname, platform, arch, release, cpus } from "node:os";

function run(command, args) {
  try {
    return execFileSync(command, args, {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
      maxBuffer: 64 * 1024 * 1024,
    });
  } catch (error) {
    if (error.stdout) return String(error.stdout);
    throw error;
  }
}

function collect(target) {
  const output = run("moon", ["run", "--target", target, "src/cmd/engine_bench"]);
  const measurements = [];
  for (const line of output.split("\n")) {
    const match = line.match(/^BENCH (\S+) rows=(\d+) us=([0-9.]+)/);
    if (match) {
      measurements.push({
        case: match[1],
        rows: Number(match[2]),
        us: Math.round(Number(match[3])),
      });
    }
  }
  if (measurements.length === 0) {
    throw new Error("no measurements for target " + target);
  }
  return measurements;
}

// The browser distribution is one JS file; its size is a first-class metric.
let bundleBytes = null;
try {
  run("moon", ["build", "--target", "js", "--release", "src/cmd/engine_demo"]);
  const path = "_build/js/release/build/cmd/engine_demo/engine_demo.js";
  bundleBytes = statSync(path).size;
} catch (error) {
  console.error("bundle size not measured: " + error.message);
}

const moonVersion = run("moon", ["version"]).trim();

const baseline = {
  measuredAt: new Date().toISOString(),
  units: "microseconds",
  machine: {
    hostname: hostname(),
    platform: platform(),
    arch: arch(),
    release: release(),
    cpus: cpus().length,
    model: (cpus()[0] || {}).model || "unknown",
  },
  toolchain: { moon: moonVersion },
  bundle: { engineDemoJsBytes: bundleBytes },
  targets: {},
};

for (const target of ["native", "js"]) {
  baseline.targets[target] = collect(target);
  console.error("collected " + target);
}

mkdirSync("benchmarks", { recursive: true });
writeFileSync("benchmarks/baseline.json", JSON.stringify(baseline, null, 2) + "\n");
console.log("wrote benchmarks/baseline.json");
for (const target of Object.keys(baseline.targets)) {
  for (const m of baseline.targets[target]) {
    console.log(`  ${target} ${m.case} rows=${m.rows} ${m.us}us`);
  }
}
