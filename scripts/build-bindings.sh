#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

PACKAGE_MODE=0
if [ "${1:-}" = "--package" ]; then
  PACKAGE_MODE=1
fi

moon build src/bindings --target js --release
moon build src/bindings --target wasm-gc --release

OUT="packages/duckdb/dist/bindings"
mkdir -p "$OUT"
cp _build/js/release/build/bindings/bindings.js "$OUT/core.mjs"
cp _build/wasm-gc/release/build/bindings/bindings.wasm "$OUT/core.wasm"
cp packages/duckdb/bindings/*.{mjs,mts} "$OUT/"

# Minify core.mjs when esbuild or terser is available. MINIFY=0 skips it for ordinary
# builds; --package always minifies and fails when neither tool is installed, so an
# unminified 6.5 MB bundle is never published to npm by mistake.
if [ "$PACKAGE_MODE" = "1" ] || [ "${MINIFY:-1}" != "0" ]; then
  ESBUILD=""
  TERSER=""
  if [ -x "./node_modules/.bin/esbuild" ]; then
    ESBUILD="./node_modules/.bin/esbuild"
  elif command -v esbuild >/dev/null 2>&1; then
    ESBUILD="$(command -v esbuild)"
  elif [ -x "./node_modules/.bin/terser" ]; then
    TERSER="./node_modules/.bin/terser"
  elif command -v terser >/dev/null 2>&1; then
    TERSER="$(command -v terser)"
  fi

  if [ -n "$ESBUILD" ]; then
    "$ESBUILD" "$OUT/core.mjs" --minify --format=esm --allow-overwrite --outfile="$OUT/core.mjs"
  elif [ -n "$TERSER" ]; then
    "$TERSER" "$OUT/core.mjs" --module --compress passes=2 --mangle -o "$OUT/core.mjs"
  elif [ "$PACKAGE_MODE" = "1" ]; then
    echo "error: --package requires esbuild or terser (install esbuild as a devDependency or on PATH)" >&2
    exit 1
  else
    echo "warning: esbuild/terser not found; keeping unminified $OUT/core.mjs" >&2
  fi
fi

# The npm tarball carries the repository README and license. They are copied only for a
# package build (prepack), not by an ordinary build: a copy left in the working tree is a
# second README that the agent-text check would otherwise have to budget.
if [ "$PACKAGE_MODE" = "1" ]; then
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
