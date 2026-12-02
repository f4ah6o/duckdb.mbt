-- Handoff: INTERVAL text parsing
-- Why it is a real gap: DuckDB parses an hours field beyond 24, a fractional seconds field, and a bare fractional number; this engine refuses these forms.
-- Upstream case: test/sql/types/interval/interval_constants.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 22-interval-parsing.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 22-interval-parsing.sql
SELECT '876:54:32.101234'::INTERVAL, '47.210'::INTERVAL;
