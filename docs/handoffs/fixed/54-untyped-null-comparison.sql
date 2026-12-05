-- Handoff: untyped null comparison
-- Status: fixed. An untyped NULL beside a LIST is SQL's ordinary NULL comparison and the operand is never cast, so `NULL < [1]` and `[1] = NULL` are NULL. The refusal stays for a CONCRETE non-list operand, which DuckDB rejects with `Unimplemented type for cast`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: SQL's untyped NULL compares with a typed operand and yields NULL; this engine refuses with `cannot compare NULL with INTEGER[]`. Twelve upstream list-comparison steps are judged wrong for this reason.
-- Upstream case: test/sql/types/list/list_comparison.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 54-untyped-null-comparison.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 54-untyped-null-comparison.sql
SELECT NULL < [1], [1] = NULL;
