-- Handoff: SUM/AVG overflow of HUGEINT raises Out of Range
-- Why it is a real gap: AVG over ten copies of the HUGEINT maximum multiplies by ten, which overflows 128 bits;
-- DuckDB raises Out of Range Error, this engine answers NULL.
-- Upstream case: test/sql/types/hugeint/hugeint_sum_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 44-hugeint-sum-overflow.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 44-hugeint-sum-overflow.sql
-- expect: error
SELECT AVG(170141183460469231731687303715884105727) FROM range(10);
