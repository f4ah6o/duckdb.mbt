# 0005-pure-js-bundle — Pure JS single-file bundle and dependency isolation gate

- **Phase:** P0
- **Dependencies:** 0002

## Objective

Ship a browser-runnable single JS file that executes SQL with no .wasm and no external module.

## Scope

src/cmd/engine_demo, scripts/check_engine_isolation.mjs, CI job.

## Non-goals

Worker, OPFS, cancellation (P6).

## Oracle behavior

Recorded snapshots from 0004

## Acceptance criteria

The built bundle references no .wasm, no @duckdb/*, no node built-ins on the engine path, and produces the exact expected output when executed.

## Required tests

check_engine_isolation.mjs in CI.

## Target matrix

js (bundle), plus node execution

## Status: done

src/cmd/engine_demo builds to a single JS file that imports only the engine.
scripts/check_engine_isolation.mjs asserts on the built artifact (no .wasm, no @duckdb/,
no node: imports, no fetch, no process.env) and then runs it and compares exact output.
Verified locally: PASS, 407 KB. Browser E2E remains NOT_RUN because node_modules is absent.
