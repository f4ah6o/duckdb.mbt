# 0012-differential-corpus — Differential corpus for P1 semantics

- **Phase:** P1
- **Dependencies:** 0011

## Objective

At least 30 end-to-end cases whose observations match native DuckDB on every target.

## Scope

NULL propagation, three-valued logic, integer overflow, CAST failures, division by zero, date/timestamp literals, LIMIT/OFFSET edge cases, empty results.

## Non-goals

Floating-point tolerance cases beyond explicit per-case policies.

## Oracle behavior

native DuckDB 2.0.1

## Acceptance criteria

No case is skipped invisibly; every UNSUPPORTED entry names the missing feature.

## Required tests

snapshot_test.mbt and the native oracle parity run.

## Target matrix

js, wasm-gc, wasm, native
