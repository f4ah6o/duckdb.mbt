-- Handoff: fractional interval unit
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB parses a fractional number before a unit as a fraction of that unit (1.5 seconds, 1 day 12:00:00, 1 year 6 months); this engine refuses with `could not cast`. Thirty upstream interval steps are judged wrong for this reason.
-- Upstream case: test/sql/types/interval/interval_constants.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 69-fractional-interval-unit.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 69-fractional-interval-unit.sql
SELECT '1.5 SECOND'::INTERVAL, '1.5 DAY'::INTERVAL, '1.5 YEAR'::INTERVAL;
