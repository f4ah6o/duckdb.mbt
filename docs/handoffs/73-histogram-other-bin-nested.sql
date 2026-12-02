-- Handoff: histogram other bin nested
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB answers true for the nested-list sentinel (and for a struct of it); this engine answers false, so the other-bin test is wrong for every nested type.
-- Upstream case: test/sql/aggregate/aggregates/histogram_exact.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 73-histogram-other-bin-nested.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 73-histogram-other-bin-nested.sql
SELECT is_histogram_other_bin([]::INT[][][]);
