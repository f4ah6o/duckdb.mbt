-- Handoff: concat rejects mixed list and string
-- Why it is a real gap: DuckDB requires an explicit cast to concatenate INTEGER[] and VARCHAR; this engine silently returns the string.
-- Upstream case: test/sql/function/list/list_concat.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 37-concat-list-type-error.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 37-concat-list-type-error.sql
-- expect: error
SELECT concat([42], [84], 'str');
