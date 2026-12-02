-- Handoff: round uhugeint
-- Status: fixed. round's overload set is now DuckDB's: the UNSIGNED widths are implicitly cast, so round(UTINYINT|USMALLINT|UINTEGER) is BIGINT, round(UBIGINT) is HUGEINT, and round(UHUGEINT) is DOUBLE (there is no 128-bit unsigned overload, so the value converts and rounds as a double). All measured with typeof on 2.0.1.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB's round over UHUGEINT answers the value as DOUBLE (1.0); this engine answers NULL.
-- Upstream case: test/sql/types/uhugeint/test_uhugeint_functions.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 60-round-uhugeint.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 60-round-uhugeint.sql
SELECT round(1::UHUGEINT, 0)::VARCHAR;
