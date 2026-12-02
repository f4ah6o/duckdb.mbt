-- Handoff: duplicate struct field
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB raises a binder error for a duplicate STRUCT field name; this engine accepts the type and answers NULL.
-- Upstream case: test/sql/types/type_constructor_error_location.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 62-duplicate-struct-field.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 62-duplicate-struct-field.sql
-- expect: error
SELECT NULL::STRUCT(a INT, a INT);
