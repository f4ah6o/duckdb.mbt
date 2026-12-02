-- Handoff: boolean autocast
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB autocasts BOOLEAN against an INTEGER or VARCHAR operand in a comparison; this engine refuses with `cannot compare BOOLEAN with INTEGER`, so 18 comparison steps across the two upstream files are judged wrong.
-- Upstream case: test/sql/cast/boolean_autocast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 50-boolean-autocast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 50-boolean-autocast.sql
SELECT true = 1, false = 0, true = '1', false = '0';
