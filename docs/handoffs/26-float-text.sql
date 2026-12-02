-- Handoff: FLOAT/DOUBLE display text
-- Why it is a real gap: DuckDB renders a DOUBLE cast to VARCHAR with a decimal point and an infinity as inf; this engine drops the point and spells Infinity.
-- Upstream case: test/sql/cast/test_string_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 26-float-text.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 26-float-text.sql
SELECT 2::DOUBLE::VARCHAR, '1e308'::FLOAT, 2e38::FLOAT * 2e38::FLOAT;
