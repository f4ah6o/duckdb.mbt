# Minimised upstream failures

Each pair in this directory is the handoff contract for one root cause: a standalone SQL script
whose expected output is what DuckDB 2.0.1 answers, recorded from the pinned oracle rather than
from this engine. A file is evidence about DuckDB, not about an implementation choice.

Run one with the pinned DuckDB:

```
duckdb -noheader -list -nullvalue NULL < 01-intersect-except.sql
diff <(duckdb -noheader -list -nullvalue NULL < 01-intersect-except.sql) 01-intersect-except.expected
```

`node scripts/check_handoffs.mjs` re-runs every script through `@duckdb/node-api` (the pinned
2.0.1 library) and fails if an `.expected` file no longer matches. That check keeps the expected
output tied to the oracle instead of to a memory of it.

Some files name an upstream case that is deliberately *not* in the ingested corpus because it
exposes a wrong answer (`mismatch`) rather than an honest refusal. Those are the highest-value
entries: a mismatch is a defect, and the corpus rule says mismatch must stay 0, not that the
defect may be hidden. The rest are refused steps that are already in the corpus as UNSUPPORTED
backlog; they appear here because a refusal should come with a runnable target.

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
