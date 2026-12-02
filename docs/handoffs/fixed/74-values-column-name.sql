-- Handoff: values column name
-- Status: fixed. An unnamed VALUES column is named `col0`, `col1`, ... as DuckDB names it, so `SELECT col0 FROM (VALUES (0), (1))` and a CTAS built from that source both resolve. The previous spelling was `column1`, `column2`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB names the single column of a VALUES list col0; this engine uses a different name, so every upstream query that reads col0 from a VALUES-derived CTAS is judged wrong.
-- Upstream case: test/sql/function/string/test_to_base.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 74-values-column-name.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 74-values-column-name.sql
SELECT col0 FROM (VALUES (0), (1));
