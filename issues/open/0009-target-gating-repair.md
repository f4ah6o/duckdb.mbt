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
