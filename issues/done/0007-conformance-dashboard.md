# 0007-conformance-dashboard — Conformance dashboard with explicit denominators

- **Phase:** P0
- **Dependencies:** 0004

## Objective

Publish reproducible PASS/FAIL/UNSUPPORTED/SKIP/TIMEOUT/HARNESS_ERROR/NOT_RUN counts per feature area and target.

## Scope

src/cmd/conformance, CONFORMANCE.md, CI drift check mirroring support_matrix.sh.

## Non-goals

Historical trend charts; benchmark trends.

## Oracle behavior

Recorded snapshots

## Acceptance criteria

The generator defines compatibility, pass rate, and coverage denominators explicitly; CI fails on drift.

## Required tests

Generator run plus git diff --exit-code.

## Target matrix

all four

## Status: done

src/cmd/conformance prints per-target counters from evaluate_recorded_corpus(), the same
function the test asserts on. scripts/conformance.sh renders the marked block in
CONFORMANCE.md and CI fails on drift. Verified: 19 cases, 18 PASS, 1 UNSUPPORTED, 0 FAIL
on js, wasm-gc, wasm, and native.
