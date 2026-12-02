-- Handoff: double literal ulp
-- Status: fixed. The same DECIMAL-to-DOUBLE rule: a decimal literal binds as DECIMAL, and `0.41000000000000003` reaches printf through one correctly rounded conversion instead of two, so `%.17g` prints `0.41000000000000003`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB parses this decimal literal to the nearest DOUBLE (0.41000000000000003); this engine lands one ulp low (0.40999999999999998), so %-17g text and strict comparisons differ.
-- Upstream case: test/sql/cast/decimal_float_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 59-double-literal-ulp.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 59-double-literal-ulp.sql
SELECT printf('%.17g', 0.41000000000000003);
