-- Handoff: concat single list
-- Status: fixed. concat has TWO overload families and the arguments select one: with any LIST argument every argument must be a LIST (NULL contributes nothing) and the answer is the concatenation, so `concat([42])` is `[42]` and `concat([42], [84])` is `[42, 84]`; mixing a LIST with a scalar stays DuckDB's binder error naming every argument type.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB's concat over a single LIST answer returns that list; this engine raises `Cannot concatenate types INTEGER[] and VARCHAR`.
-- Upstream case: test/sql/types/list/list_concat_null.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 65-concat-single-list.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 65-concat-single-list.sql
SELECT concat([42]);
