# Conformance

This dashboard reports what has actually been executed. Until the generator (issue 0007)
lands, the table is maintained by hand and must not overstate coverage.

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

## Current status

Engine revision: Pure engine P1 subset (lexer, parser, catalog, binder, evaluator,
Values/Scan/Project/Filter/Limit). Oracle: DuckDB 2.0.0 CLI recording.

| Area | js | wasm-gc | wasm | native | Basis |
|---|---|---|---|---|---|
| Engine unit + end-to-end tests | PASS (19) | PASS (19) | PASS (19) | PASS (19) | `moon test src/engine` |
| SQL syntax (P1 subset) | PASS | PASS | PASS | PASS | parser tests inside the 19 |
| Type system (P1 subset) | PASS | PASS | PASS | PASS | cast/compare tests |
| Differential oracle corpus | PARTIAL | PARTIAL | PARTIAL | PARTIAL | 14 oracle observations recorded; automated comparator is issue 0003 |
| Scalar functions | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | not implemented |
| Aggregate functions | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P2 |
| JOIN | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P2 |
| Subqueries | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | structured `NotSupported` |
| CTE | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P3 |
| Window functions | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P3 |
| Prepared statements | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P3 |
| DECIMAL | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | literals widen to DOUBLE; P3 |
| DATE / TIMESTAMP | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | P3 |
| CSV / JSON / Arrow / Parquet | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P4 |
| Transactions | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | not implemented |
| Resource lifecycle | NOT_RUN | NOT_RUN | NOT_RUN | NOT_RUN | P5 adapter |

Compatibility is deliberately left uncomputed: the differential comparator does not
exist yet, so any percentage here would be invented.

## Oracle findings so far

Comparing against the real DuckDB 2.0 CLI already corrected two engine assumptions:

1. `1 / 0` is DOUBLE division and yields `Infinity`; only `1 % 0` raises. The engine was
   changed to match, not the test.
2. `CAST(2.9 AS INTEGER)` rounds half away from zero (`3`, `-3`), it does not truncate.
   This was a genuine engine bug caught by the oracle and fixed.

## Known mismatches

See `manifests/known-mismatches.json`. Two entries: DECIMAL literal typing (UNSUPPORTED)
and non-finite double text rendering (COMPARATOR_BUG, to be fixed when the comparator
lands). Both are excluded from any PASS count.

## Not run, and why

- Browser end-to-end tests: `node_modules` is absent here, so `pnpm test:wasm-browser` is
  `NOT_RUN`. Never simulated.
- `actrun`: not installed, so CI-equivalent local replay is `NOT_RUN`.
- Native: 4 pre-existing failures from a local header/library mismatch
  (`docs/BASELINE.md`); `src/engine` tests are unaffected.
