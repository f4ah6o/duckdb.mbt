-- Handoff: VALUES list type inference
-- Why it is a real gap: A VALUES column mixing typed lists with a bare [] and NULL infers INTEGER[]; this engine mixes INTEGER[] with NULL[].
-- Upstream case: test/sql/function/list/cardinality_list.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 27-values-list-inference.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 27-values-list-inference.sql
SELECT l FROM (VALUES ([1, 2]), ([]), (NULL), ([5, 6, 7])) t(l);
