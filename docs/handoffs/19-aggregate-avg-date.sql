-- Handoff: AVG over DATE is a TIMESTAMP
-- Why it is a real gap: DuckDB's AVG(DATE) answers a TIMESTAMP; this engine treats the DATE as a day number.
-- Upstream case: test/sql/aggregate/aggregates/test_aggregate_types_scalar.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 19-aggregate-avg-date.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 19-aggregate-avg-date.sql
SELECT avg(x) FROM (VALUES (DATE '1992-02-02')) t(x);
