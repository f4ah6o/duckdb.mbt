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
| native (live oracle) | 19 | **18** | **1** | 0 | 0 |
| js (recorded) | 19 | **18** | **1** | 0 | 0 |
| wasm-gc (recorded) | 19 | **18** | **1** | 0 | 0 |
| wasm (recorded) | 19 | **18** | **1** | 0 | 0 |

native compares live against DuckDB 2.0.0. The other three targets compare against the
committed recorded observations generated from that same oracle
(`scripts/generate_differential_snapshots.py`), and both paths execute the identical
`p1_corpus()`, so the four numbers describe one corpus rather than four.

Compatibility is therefore **18/19 applicable** on all four targets, with the remaining
case `UNSUPPORTED` (DECIMAL) and therefore visible.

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
## CI enforcement

The numbers above are only durable if a merge cannot regress them. The workflow now has
seven jobs; the three that this project added are:

| Job | Enforces |
|---|---|
| `targets` (wasm-gc, wasm) | those targets check and test, and **fail when a target executes zero tests** |
| `engine-isolation` | `src/engine` checks and tests on a runner **without libduckdb**, js snapshots pass, and the built bundle contains no `.wasm`, `@duckdb/`, `node:` import, `fetch`, or `process.env` |

The zero-test guard exists because eleven files in this repository were gated with an
unsatisfiable `["and", "native", "wasm-gc"]` condition and ran nowhere, which the green
build did not reveal (`docs/BASELINE.md`).
