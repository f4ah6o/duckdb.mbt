-- Handoff: decimal to integer range
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB range-checks a DECIMAL value against the destination integer type; this engine returns 128 for TINYINT instead of raising Conversion Error. The same missing check makes 27 upstream CAST-to-integer steps succeed.
-- Upstream case: test/sql/types/decimal/cast_from_decimal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 52-decimal-to-integer-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 52-decimal-to-integer-range.sql
-- expect: error
SELECT 128::DECIMAL(3,0)::TINYINT;
