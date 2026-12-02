-- Handoff: decimal double conversion
-- Status: fixed. DECIMAL to DOUBLE is now the correctly rounded double, computed by parsing the EXACT decimal text once. Scaling a doubled unscaled integer by a doubled power of ten rounds twice, and that is what put the value one ulp above 1e20; `99999999999999999999.99999` is exactly 1e20 again.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: The nearest DOUBLE to this DECIMAL is 1e20; this engine converts to the next representable DOUBLE, so the comparison answers false and the printed text is 100000000000000020000.
-- Upstream case: test/sql/cast/decimal_float_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 58-decimal-double-conversion.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 58-decimal-double-conversion.sql
SELECT CAST(99999999999999999999.99999 AS DOUBLE) = 1e20;
