-- Handoff: integer literal out of range
-- Why it is a real gap: The sign and the magnitude are folded separately, so HUGEINT's minimum magnitude is rejected before negation. The existing corpus records the analogous BIGINT minimum as fixed; HUGEINT still has the gap.
-- Upstream case: test/sql/order/hugeint_order_by_extremes.test (outside the ingested corpus: it exposes a mismatch)
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 08-hugeint-min-literal.expected (tab-separated, one row per line).
-- Run: duckdb -list < 08-hugeint-min-literal.sql
SELECT (-170141183460469231731687303715884105728)::HUGEINT AS h;
