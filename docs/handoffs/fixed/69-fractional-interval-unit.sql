-- Handoff: fractional interval unit
-- Status: fixed. A fractional interval quantity is a fraction of its UNIT applied to the next smaller field, in exact decimal arithmetic with a single rounding at the end: year becomes months at 12 per year (the residual month fraction dropped), month becomes days at 30 per month, week becomes 7 days, day becomes time, and hour/minute/second become microseconds. Measured on 2.0.1 including the rounding direction: `1.9999999 SECOND` is 2 s, `0.0000000009 DAY` is 78 us, `-1.5 DAY` is `-1 day -12:00:00`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB parses a fractional number before a unit as a fraction of that unit (1.5 seconds, 1 day 12:00:00, 1 year 6 months); this engine refuses with `could not cast`. Thirty upstream interval steps are judged wrong for this reason.
-- Upstream case: test/sql/types/interval/interval_constants.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 69-fractional-interval-unit.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 69-fractional-interval-unit.sql
SELECT '1.5 SECOND'::INTERVAL, '1.5 DAY'::INTERVAL, '1.5 YEAR'::INTERVAL;
