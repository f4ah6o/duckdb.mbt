-- Handoff: CASE accepts a non-BOOLEAN condition
-- Why it is a real gap: DuckDB casts an INTEGER condition to BOOLEAN in CASE (0 is false, anything else true); this engine treats 1 as false.
-- Upstream case: test/sql/filter/test_constant_comparisons.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 15-case-truthiness.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 15-case-truthiness.sql
SELECT CASE WHEN 1 THEN 13 ELSE 12 END, CASE WHEN 0 THEN 13 ELSE 12 END;
