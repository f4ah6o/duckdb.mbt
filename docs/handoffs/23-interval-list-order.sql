-- Handoff: INTERVAL ordering
-- Why it is a real gap: DuckDB orders intervals by their total microsecond width (a month is 30 days); this engine cannot compare two intervals.
-- Upstream case: test/sql/function/list/list_sort_interval.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 23-interval-list-order.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 23-interval-list-order.sql
SELECT list_sort([INTERVAL '31 days', INTERVAL '1 month']);
