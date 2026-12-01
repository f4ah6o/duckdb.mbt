# 0008-known-mismatches — Known-mismatch registry with classification and reproduction

- **Phase:** P0
- **Dependencies:** 0003

## Objective

Track unresolved findings as IMPLEMENTATION_BUG, ORACLE_BUG, VERSION_DIFFERENCE, UNDERSPECIFIED_BEHAVIOR, COMPARATOR_BUG, HARNESS_BUG, or UNSUPPORTED.

## Scope

manifests/known-mismatches.json with seed, minimal schema, SQL, expected, actual, oracle version, target, and command.

## Non-goals

Fixing the mismatches.

## Oracle behavior

Pinned

## Acceptance criteria

Every recorded mismatch is reproducible from its own entry and is excluded from the PASS numerator.

## Required tests

A test asserts every entry has all required reproduction fields.

## Target matrix

n/a
