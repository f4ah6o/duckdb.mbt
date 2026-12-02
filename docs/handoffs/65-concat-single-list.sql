-- Handoff: concat single list
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB's concat over a single LIST answer returns that list; this engine raises `Cannot concatenate types INTEGER[] and VARCHAR`.
-- Upstream case: test/sql/types/list/list_concat_null.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 65-concat-single-list.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 65-concat-single-list.sql
SELECT concat([42]);
