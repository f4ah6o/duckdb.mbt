-- Handoff: values column name
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB names the single column of a VALUES list col0; this engine uses a different name, so every upstream query that reads col0 from a VALUES-derived CTAS is judged wrong.
-- Upstream case: test/sql/function/string/test_to_base.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 74-values-column-name.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 74-values-column-name.sql
SELECT col0 FROM (VALUES (0), (1));
