# 0003-differential-harness — Differential harness: case model, typed observation, semantic comparator, fault self-check

- **Phase:** P0
- **Dependencies:** 0002

## Objective

Compare observations rather than internals, and prove the comparator detects a deliberate fault.

## Scope

DifferentialCase, ComparisonPolicy, Observation, canonical JSON, comparator (NULL/NaN/-0.0/Inf, ordered vs multiset, errors by category), repro report.

## Non-goals

The DuckDB oracle adapter (0004).

## Oracle behavior

n/a

## Acceptance criteria

An injected mutation of a candidate observation yields MISMATCH with the correct column, row, and reason.

## Required tests

Comparator unit tests plus selfcheck_test.mbt fault injection; runs on all four targets.

## Target matrix

js, wasm-gc, wasm, native
