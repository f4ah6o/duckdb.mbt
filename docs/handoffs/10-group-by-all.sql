-- Handoff: GROUP BY ALL
-- Why it is a real gap: GROUP BY ALL is a DuckDB clause that groups by every non-aggregate select-list expression; this engine reads ALL as a column name.
-- Upstream case: test/sql/aggregate/group/group_by_all_collation.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 10-group-by-all.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 10-group-by-all.sql
SELECT s, count(*) FROM (VALUES ('a'), ('A')) v(s) GROUP BY ALL ORDER BY 1;
