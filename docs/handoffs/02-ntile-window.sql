-- Handoff: window function ntile
-- Why it is a real gap: The window machinery exists; NTILE is not one of the implemented window functions.
-- Upstream case: test/sql/window/test_ntile.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 02-ntile-window.expected (tab-separated, one row per line).
-- Run: duckdb -list < 02-ntile-window.sql
SELECT x, NTILE(2) OVER (ORDER BY x) FROM (VALUES (10),(20),(30),(40),(50)) t(x) ORDER BY x;
