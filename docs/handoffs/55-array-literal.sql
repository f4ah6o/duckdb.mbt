-- Handoff: array literal
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB accepts ARRAY[...] as a list literal (the upstream file writes ARRAY['New York']); this engine reads ARRAY as a column name and fails to parse.
-- Upstream case: test/sql/types/list/unnest_null_empty.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 55-array-literal.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 55-array-literal.sql
SELECT ARRAY[1, 2];
