-- Handoff: arithmetic and comparison over LIST
-- Why it is a real gap: LIST storage and display exist; comparison operators over LIST do not.
-- Upstream case: test/sql/types/list/list_case.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 04-list-comparison.expected (tab-separated, one row per line).
-- Run: duckdb -list < 04-list-comparison.sql
SELECT [1,2] = [1,2] AS eq, [1,2] < [1,3] AS lt, [2] = [1,2] AS ne;
