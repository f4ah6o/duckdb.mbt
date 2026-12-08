# Handoff pairs

Each `NN-name.sql` / `NN-name.expected` pair is one root cause: a standalone SQL script whose
expected output is what DuckDB 2.0.1 answers. A file is evidence about DuckDB, not about an
implementation choice.

`node scripts/check_handoffs.mjs` re-runs every pair through the pinned `@duckdb/node-api` and
through this engine. A pair directly in this directory may fail in the engine: that is the open
backlog, printed as `OPEN` and not fatal. A pair under `fixed/` must pass in both, so a
regression exits non-zero; move a pair there and add `-- Status: fixed ...` to its script when
the engine starts producing the oracle text.

A rejected query is a handoff too: put `-- expect: error` in the script and the literal `ERROR`
in the `.expected` file. The checker then requires the oracle to reject the query and this
engine to reject it with a semantic error (`conversion`, `invalid_input`, `binder`, `catalog`);
a `not_supported` refusal does not satisfy an error handoff.

Format: columns are `|`-separated, SQL NULL is `NULL`, booleans are `true`/`false`; expected
files are exact text recorded through `SELECT COLUMNS(*)::VARCHAR FROM (<query>)` with locale
`C` and time zone UTC. Provenance: DuckDB `v2.0.1`, commit `8d78114e90a5`, binding
`@duckdb/node-api` 2.0.1-r.1.