-- Handoff: integer where condition
-- Status: fixed. A boolean context coerces its expression with the ordinary CAST to BOOLEAN, so a numeric predicate is truthiness (`WHERE 2` keeps the row) and a VARCHAR one must be a BOOLEAN spelling (`WHERE 'x'` is a conversion error). An untyped NULL stays NULL, so `WHERE NULL` keeps no row.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB treats a numeric WHERE condition as boolean truthiness; this engine refuses with `WHERE condition must be BOOLEAN` (handoff 15 records the same rule for CASE).
-- Upstream case: test/sql/function/string/test_string_split.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 63-integer-where-condition.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 63-integer-where-condition.sql
SELECT i FROM (VALUES (1)) t(i) WHERE 1;
