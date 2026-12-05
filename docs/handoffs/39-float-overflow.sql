-- Handoff: FLOAT arithmetic overflows in single precision
-- Why it is a real gap: DuckDB computes REAL arithmetic in single precision, so 2e38/0.1 overflows to inf;
-- this engine computes the division in double and answers 1.9999999062548174e+39, a
-- finite value where DuckDB answers inf. The value, not just its spelling, is wrong.
-- Upstream case: test/sql/overflow/test_numeric_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 39-float-overflow.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 39-float-overflow.sql
SELECT 2e38::FLOAT / 0.1::FLOAT;
