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
