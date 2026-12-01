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

## Verified findings (2026-12-01)

Enabling both files was attempted and measured; the result is recorded here so the next
attempt starts from facts rather than guesses.

**Blocking errors (8), all mechanical:**

| Site | Error | Fix |
|---|---|---|
| `appender_state_machine.mbt:823` | `new_model.state == state` needs `Eq` | add `#derive(Eq)` |
| `appender_state_machine.mbt:827` | `\{new_model.state}` interpolation needs `Show` | see below |
| `connection_state_machine.mbt:426` (x2) | `\{state}`, `\{cmd}` interpolation | see below |
| `duckdb_error_wbtest.mbt` (x4) | `Query`/`Prepare`/`Closed` ambiguous with `DuckDBError` | qualify the constructors — **already applied** |

**Important:** adding `#derive(Show)` resolves the interpolation but triggers 5 new
`deprecated_syntax` warnings, because `derive(Show)` is itself deprecated. The right fix is
a small `state_name()`/`command_name()` helper used in the assertion messages, not
`derive(Show)`.

**Remaining lints after the errors clear (39):** 23 deprecated `@gen.int_range` calls
(15 appender, 8 connection — `inclusive=false` preserves behaviour), 8 unused values, 5
closures that may raise but lack a `raise` annotation, and 3 command variants
(`AppendDouble`, `AppendString`, `AppendBool`) that no test constructs.

The two entries in `src/moon.pkg` stay at their provisional exclusion until all of the above
is done in one reviewed change.

## Status: done

Both files are enabled on native and wasm-gc. 32 state-machine tests now execute
(wasm-gc 87 -> 119, native 261 -> 293). moon check --deny-warn is clean on js, wasm-gc,
wasm, and native.
