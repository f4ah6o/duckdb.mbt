-- Handoff: select-list alias visible in WHERE
-- Why it is a real gap: DuckDB resolves a select-list alias in WHERE; this engine only binds the FROM columns there.
-- Upstream case: test/sql/filter/test_alias_filter.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 11-alias-in-where.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 11-alias-in-where.sql
SELECT i % 2 AS k FROM (VALUES (1), (2), (3)) t(i) WHERE k <> 0 ORDER BY 1;
