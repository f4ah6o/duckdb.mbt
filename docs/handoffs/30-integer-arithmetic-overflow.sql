-- Handoff: integer arithmetic overflow
-- Why it is a real gap: DuckDB raises Out of Range when TINYINT addition overflows; this engine returns the wrapped/ widened value.
-- Upstream case: test/sql/overflow/test_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 30-integer-arithmetic-overflow.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 30-integer-arithmetic-overflow.sql
-- expect: error
SELECT 100::TINYINT + 100::TINYINT;
