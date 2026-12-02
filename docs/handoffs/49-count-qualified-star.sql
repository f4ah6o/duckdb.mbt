-- Handoff: count qualified star
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB accepts a qualified star as a function argument (COUNT(a.*) counts the rows of a); this engine refuses it with `STAR expression is only allowed as the root element of an expression`, so every COUNT / count(*) OVER () over a qualified star is judged wrong.
-- Upstream case: test/sql/aggregate/aggregates/test_count_qualified_star.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 49-count-qualified-star.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 49-count-qualified-star.sql
SELECT count(t.*) FROM (VALUES (1), (2)) t(i);
