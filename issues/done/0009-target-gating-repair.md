# 0009-target-gating-repair — Repair target gating so state-machine and PBT suites execute

- **Phase:** P0
- **Dependencies:** 0002

## Objective

Fix the eleven unsatisfiable ["and", "native", "wasm-gc"] gates identified in docs/BASELINE.md.

## Scope

One file at a time, changing the condition to ["or", "native", "wasm-gc"]; additive .mbti diff documented in MIGRATION.md.

## Non-goals

Rewriting the tests themselves; changing their semantics.

## Oracle behavior

n/a

## Acceptance criteria

native and wasm-gc test counts rise and stay green; the .mbti diff is additive only.

## Required tests

Existing suites. A file that fails to compile is quarantined with a documented reason and a follow-up issue, never deleted.

## Target matrix

native, wasm-gc

## Status: done (partially)

Enabled on native, js, wasm-gc, and wasm: src/duckdb_pbt_wbtest.mbt and pbt_compat.mbt,
which added 59 property tests to every target (none of them had ever executed). Two
changes were required to make them pass --deny-warn: renaming the file from _test.mbt to
_wbtest.mbt (it accesses package internals, so blackbox imports were wrong), and fixing 90
`@gen.int_range` call sites to `inclusive=false` plus five `to_string`/`not()` deprecations.

Still excluded, with the blocker recorded in src/moon.pkg: duckdb_connection_state_machine.mbt
and duckdb_appender_state_machine.mbt. Enabling them adds enum variants (Query, Closed, ...)
that collide with DuckDBError constructors in duckdb_error_wbtest.mbt and carry 34 lints.
That is a separate, mechanical repair and is filed as issue 0013.
