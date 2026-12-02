# Minimised upstream failures

Each pair in this directory is the handoff contract for one root cause: a standalone SQL script
whose expected output is what DuckDB 2.0.1 answers, recorded from the pinned oracle rather than
from this engine. A file is evidence about DuckDB, not about an implementation choice.

Run one with the pinned DuckDB:

```
duckdb -noheader -list -nullvalue NULL < 01-intersect-except.sql
diff <(duckdb -noheader -list -nullvalue NULL < 01-intersect-except.sql) 01-intersect-except.expected
```

`node scripts/check_handoffs.mjs` checks each pair twice. First it re-runs the script through
`@duckdb/node-api` (the pinned 2.0.1 library) and fails if an `.expected` file no longer
matches, which keeps the expected output tied to the oracle instead of to a memory of it. Then
it runs the same SQL through this engine (`moon run --target native src/cmd/handoff`) and
reports whether the engine returns that text.

An open handoff -- one directly in `docs/handoffs/` -- may fail in the engine: that is the
backlog, printed as `OPEN` and deliberately not fatal. When the engine starts producing the
oracle text, move the pair into `docs/handoffs/fixed/` and add a `-- Status: fixed ...` line
to the script. Fixed pairs are still checked against both the oracle and the engine, so a
regression exits non-zero; they are execution evidence, not history to be deleted.

Moving a pair does not ingest the upstream files it was blocking. That is the corpus stream's
decision, and it stays separate on purpose: a handoff proves the root cause is gone, while
ingestion also has to judge the rest of the upstream file.

Some files name an upstream case that is deliberately *not* in the ingested corpus because it
exposes a wrong answer (`mismatch`) rather than an honest refusal. Those are the highest-value
entries: a mismatch is a defect, and the corpus rule says mismatch must stay 0, not that the
defect may be hidden. The rest are refused steps that are already in the corpus as UNSUPPORTED
backlog; they appear here because a refusal should come with a runnable target.

## Handoffs for a query DuckDB rejects

An upstream case can also be a step that must *fail*: an overflowing integer addition, a CAST
that does not fit, an ORDER BY literal with no effect. Such a handoff puts `-- expect: error` in
its script and the literal text `ERROR` in its `.expected` file. The checker verifies the other
direction: DuckDB 2.0.1 must reject the query, and this engine must reject it with a semantic
error (`conversion`, `invalid_input`, `binder` or `catalog`). A `not_supported` refusal does
**not** satisfy an error handoff, because refusing to implement the construct is not the same
answer as rejecting an invalid value.

## Provenance

| Field | Value |
|---|---|
| Engine | DuckDB 2.0.1 |
| Tag | `v2.0.1` |
| Commit | `8d78114e90a53823803660bf821f6073ac87da8c` |
| Oracle binding | `@duckdb/node-api` 2.0.1-r.1 |
| Recorded through | `SELECT COLUMNS(*)::VARCHAR FROM (<query>)` |
| Locale / time zone | `C` / UTC |

Expected files are exact text: columns are separated by `|` (DuckDB's `-list` default), SQL
NULL is `NULL`, booleans are `true`/`false`, and rows keep the order the query asks for.
