-- Handoff: ORDER BY over LIST
-- Why it is a real gap: DuckDB orders lists element-by-element with a defined NULLS FIRST/LAST position; this engine orders them incorrectly.
-- Upstream case: test/sql/topn/test_top_n_lists.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 24-list-ordering.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 24-list-ordering.sql
SELECT l FROM (VALUES ([0]), ([999]), (NULL)) t(l) ORDER BY l DESC NULLS FIRST;
