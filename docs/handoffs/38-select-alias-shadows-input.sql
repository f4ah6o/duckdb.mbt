-- Handoff: a select-list alias must not shadow the FROM column inside the same select list
-- Why it is a real gap: DuckDB resolves the second `i` to the FROM column, so `j` is 0..4;
-- this engine resolves it to the alias defined earlier in the same list, so `j` is NULL in
-- every row. The wrong value is silent: it changes the table a CREATE TABLE AS builds, which
-- is why the second pass of the upstream file's loop disagrees with the first.
-- Upstream case: test/sql/topn/test_top_n_nulls_small.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 38-select-alias-shadows-input.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 38-select-alias-shadows-input.sql
SELECT NULL i, i j FROM range(5) tbl(i);
