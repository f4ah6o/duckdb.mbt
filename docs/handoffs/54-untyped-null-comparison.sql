-- Handoff: untyped null comparison
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: SQL's untyped NULL compares with a typed operand and yields NULL; this engine refuses with `cannot compare NULL with INTEGER[]`. Twelve upstream list-comparison steps are judged wrong for this reason.
-- Upstream case: test/sql/types/list/list_comparison.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 54-untyped-null-comparison.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 54-untyped-null-comparison.sql
SELECT NULL < [1], [1] = NULL;
