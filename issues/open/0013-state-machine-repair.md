# 0013 — State-machine repair: enable the connection and appender state machines

- **Phase:** P0 (follow-up to 0009)
- **Dependencies:** none

## Objective

Make `duckdb_connection_state_machine.mbt` and `duckdb_appender_state_machine.mbt` compile
on native and wasm-gc, so their state-machine tests execute for the first time.

## Scope

1. Qualify constructor uses that currently collide: the state machines define `Query`,
   `Closed`, and similar variants that clash with `DuckDBError`'s, which makes existing
   tests in `duckdb_error_wbtest.mbt` ambiguous.
2. Clear the 34 remaining lints under `--deny-warn` (unused constructors, unused values,
   deprecated generator calls).
3. Flip the two entries in `src/moon.pkg` from the provisional exclusion to
   `[ "or", "native", "wasm-gc" ]`.

## Non-goals

Changing what the state machines assert. Their model must be preserved; only names and
lints are repaired.

## Acceptance criteria

`moon check --deny-warn` passes on native and wasm-gc with both files included, and the
.mbti diff is understood and documented (the files export 11 `pub` items).

## Required tests

The state-machine tests themselves, plus the existing `duckdb_error_wbtest.mbt` suite,
which is the file the collision currently breaks.

## Target matrix

native first, then wasm-gc; js and wasm only if the files are target-neutral.

