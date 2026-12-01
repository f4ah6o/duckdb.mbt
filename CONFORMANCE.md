# Conformance

This dashboard reports what has actually been executed. Until the generator (issue 0007)
lands, the tables are maintained by hand and must not overstate coverage.

## Definitions

| Metric | Definition |
|---|---|
| **Compatibility** | `PASS / applicable_reference_cases` |
| **Pass rate** | `PASS / executed_applicable_cases` |
| **Execution coverage** | `executed_applicable_cases / applicable_reference_cases` |

`applicable_reference_cases` is the number of corpus cases inside the declared support
manifest. `UNSUPPORTED`, `NOT_RUN`, and excluded cases stay in the coverage denominator
and are never counted as passes.

Status: `PASS`, `FAIL`, `UNSUPPORTED`, `SKIP`, `TIMEOUT`, `HARNESS_ERROR`, `NOT_RUN`.

## Differential corpus (P1)

Corpus: 19 cases in `tests/differential/cases.json`, mirrored in
`src/differential/differential_native_wbtest.mbt`.
Oracle: pinned native DuckDB, reached through the existing binding.

| Target | Executed | PASS | UNSUPPORTED | FAIL | NOT_RUN |
|---|---|---|---|---|---|
| native | 19 | **18** | **1** | 0 | 0 |
| js | 0 | 0 | 0 | 0 | 19 |
| wasm-gc | 0 | 0 | 0 | 0 | 19 |
| wasm | 0 | 0 | 0 | 0 | 19 |

The three non-native targets run the comparator (8 tests each) but not the corpus: only
native can reach DuckDB, and the recorded-snapshot generator that would let them verify
the same observations is issue 0004. Reporting this as `NOT_RUN` rather than reusing the
native numbers is the whole point of the dashboard.

Compatibility is therefore **18/19 applicable** on native and **not computed** elsewhere.

## Component tests

| Suite | js | wasm-gc | wasm | native |
|---|---|---|---|---|
| `src/engine` | PASS (19) | PASS (19) | PASS (19) | PASS (19) |
| `src/differential` | PASS (8) | PASS (8) | PASS (8) | PASS (9) |

## Feature status

| Area | Status | Basis |
|---|---|---|
| SQL syntax (P1 subset) | PASS | parser + oracle cases |
| Type system (P1 subset) | PASS | cast/compare oracle cases |
| Three-valued logic | PASS | NULL oracle cases |
| Integer overflow / division rules | PASS | oracle-checked (`/` gives Infinity, `%` raises) |
| Scalar functions | NOT_RUN | not implemented |
| Aggregate functions | NOT_RUN | P2 |
| JOIN | NOT_RUN | P2 |
| Subqueries | UNSUPPORTED | structured `NotSupported` |
| CTE / window functions | NOT_RUN | P3 |
| Prepared statements | NOT_RUN | P3 |
| DECIMAL | UNSUPPORTED | literals widen to DOUBLE; P3 |
| DATE / TIMESTAMP | UNSUPPORTED | P3 |
| CSV / JSON / Arrow / Parquet | NOT_RUN | P4 |
| Transactions | NOT_RUN | not implemented |
| Resource lifecycle | NOT_RUN | P5 adapter |

## Oracle findings

Comparing against real DuckDB has so far produced three corrections:

1. `1 / 0` is DOUBLE division and yields `Infinity`; only `1 % 0` raises.
2. `CAST(2.9 AS INTEGER)` rounds half away from zero (`3`, `-3`); it does not truncate.
   This was a genuine engine bug.
3. Error observations are needed at all: `1 % 0` is a legitimate corpus case whose
   observation is an error category, and the first harness version could not express it.

## Harness self-verification

`harness self-check` tests inject a deliberately corrupted observation and require the
comparator to report the exact row, column, and reason. A comparator that cannot see a
one-cell corruption would make every number in this file meaningless.

## Known mismatches

See `manifests/known-mismatches.json`: one open entry (DECIMAL literal typing,
`UNSUPPORTED`) and one resolved (non-finite double text rendering, eliminated by
comparing typed values instead of text).

## Not run, and why

- Non-native differential corpus: no recorded snapshots yet (issue 0004).
- Browser end-to-end tests: `node_modules` absent, so `pnpm test:wasm-browser` is
  `NOT_RUN`. Never simulated.
- `actrun`: not installed, so CI-equivalent local replay is `NOT_RUN`.
- Native: 4 pre-existing failures from a local header/library mismatch
  (`docs/BASELINE.md`); neither `src/engine` nor `src/differential` is affected.
