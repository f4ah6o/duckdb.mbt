-- Handoff: MIN/MAX over VARCHAR
-- Why it is a real gap: MIN(s) over a VARCHAR column returns the lexicographic minimum; this engine returns a later row.
-- Upstream case: test/sql/aggregate/aggregates/test_aggregate_types.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 18-aggregate-min-varchar.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 18-aggregate-min-varchar.sql
SELECT min(s), max(s) FROM (VALUES ('hello'), ('r'), ('world')) t(s);
