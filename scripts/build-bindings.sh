#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

moon build src/bindings --target js --release
moon build src/bindings --target wasm-gc --release

OUT="packages/duckdb/dist/bindings"
mkdir -p "$OUT"
cp _build/js/release/build/bindings/bindings.js "$OUT/core.mjs"
cp _build/wasm-gc/release/build/bindings/bindings.wasm "$OUT/core.wasm"
cp packages/duckdb/bindings/*.{mjs,mts} "$OUT/"

# The npm tarball carries the repository README and license. They are copied only for a
# package build (prepack), not by an ordinary build: a copy left in the working tree is a
# second README that the agent-text check would otherwise have to budget.
if [ "${1:-}" = "--package" ]; then
  cp README.mbt.md packages/duckdb/README.md
  cp LICENSE packages/duckdb/LICENSE
fi

node --input-type=module -e '
import { readFileSync } from "node:fs";
const src = readFileSync("packages/duckdb/dist/bindings/core.mjs", "utf8");
const forbidden = [
  [/\.wasm/, "references a .wasm asset"],
  [/@duckdb\//, "imports a DuckDB JavaScript package"],
  [/duckdb-wasm/, "references duckdb-wasm"],
  [/require\(\s*["\x27]node:/, "requires a node: built-in"],
  [/from\s+["\x27]node:/, "imports a node: built-in"],
  [/\bfetch\s*\(/, "calls fetch"],
  [/XMLHttpRequest/, "uses XMLHttpRequest"],
  [/process\.env/, "reads process.env"],
];
const violations = forbidden.filter(([re]) => re.test(src)).map(([, desc]) => desc);
if (violations.length > 0) {
  console.error("packages/duckdb/dist/bindings/core.mjs is not isolated:");
  for (const v of violations) console.error("  - " + v);
  process.exit(1);
}
console.log("packages/duckdb/dist/bindings/core.mjs isolation: PASS (" + src.length + " bytes)");
'
