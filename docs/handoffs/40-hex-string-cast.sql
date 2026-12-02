-- Handoff: a hex integer string is range-checked like any other numeric string
-- Why it is a real gap: DuckDB parses '0x80' as the integer 128, which does not fit TINYINT, so the cast raises
-- a conversion error and TRY_CAST answers NULL; this engine returns 128, a value outside
-- the declared type.
-- Upstream case: test/sql/cast/test_string_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 40-hex-string-cast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 40-hex-string-cast.sql
-- expect: error
SELECT '0x80'::TINYINT;
