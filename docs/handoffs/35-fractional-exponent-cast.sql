-- Handoff: string cast rejects a fraction
-- Why it is a real gap: DuckDB refuses '12.8e1'::TINYINT because the value is not an integer; this engine truncates it.
-- Upstream case: test/sql/cast/string_to_integer_exponent_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 35-fractional-exponent-cast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 35-fractional-exponent-cast.sql
-- expect: error
SELECT '12.8e1'::TINYINT;
