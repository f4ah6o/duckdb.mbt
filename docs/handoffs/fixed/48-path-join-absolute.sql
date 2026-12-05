-- Handoff: the absolute join that must NOT be refused
-- Why it is a real gap: the control for 47-path-join-incompatible.sql. A refusal-everything bug
--   would satisfy the error handoff while the joining rule is still broken, so the allowed case is
--   pinned too: an absolute right-hand side is accepted exactly when the left-hand side is its own
--   prefix with the same scheme, authority and anchor.
-- Upstream case: test/sql/function/string/path_join.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 48-path-join-absolute.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 48-path-join-absolute.sql
SELECT path_join('/', '/abs/path'), path_join('/a', '/a/b/c'), path_join('file://localhost/a', '..'), path_join('s3://foo/', '');
