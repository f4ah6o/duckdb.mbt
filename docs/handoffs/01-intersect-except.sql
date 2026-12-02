-- Handoff: INTERSECT and EXCEPT
-- Why it is a real gap: The parser refuses both operators by name; UNION/UNION ALL are implemented.
-- Upstream case: test/sql/setops/test_nested_except.test, test/sql/setops/test_setops.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 01-intersect-except.expected (tab-separated, one row per line).
-- Run: duckdb -list < 01-intersect-except.sql
SELECT * FROM (VALUES (1),(2),(2),(3)) a(x) EXCEPT SELECT * FROM (VALUES (2),(3),(4)) b(x) ORDER BY 1;
