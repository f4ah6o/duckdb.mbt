-- Handoff: replace arity
-- Status: fixed. REPLACE has exactly one three-VARCHAR overload. A one-, two- or four-argument call is DuckDB's binder error naming the argument types, and NULL is accepted in any position (implicitly cast to VARCHAR, result NULL). The value path used to answer NULL for a call the oracle refuses to bind.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB raises a binder error when REPLACE is called with 1, 2 or 4 arguments; this engine answers NULL.
-- Upstream case: test/sql/function/string/test_replace.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 71-replace-arity.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 71-replace-arity.sql
-- expect: error
SELECT REPLACE(1);
