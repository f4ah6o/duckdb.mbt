-- Handoff: array literal
-- Status: fixed. `ARRAY[...]` is a second spelling of a list literal and now shares one element parser with `[...]`, so the two cannot disagree about grouping or the empty list. A bare `array` is a reserved word in DuckDB's grammar (`CREATE TABLE t(array INTEGER[])` is a syntax error there), so the bracket always belongs to the literal.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB accepts ARRAY[...] as a list literal (the upstream file writes ARRAY['New York']); this engine reads ARRAY as a column name and fails to parse.
-- Upstream case: test/sql/types/list/unnest_null_empty.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 55-array-literal.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 55-array-literal.sql
SELECT ARRAY[1, 2];
