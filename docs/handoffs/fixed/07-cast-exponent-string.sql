-- Handoff: could not cast '1e1' to BIGINT
-- Status: fixed. The string-to-integer cast now parses DuckDB's numeric grammar (exponent,
--         fraction, surrounding whitespace) exactly; kept as regression evidence.
-- Why it is a real gap: DuckDB's string-to-number cast accepts exponent notation; this engine parses the string as a plain integer.
-- Upstream case: test/sql/cast/test_exponent_in_cast.test (outside the ingested corpus: it exposes a mismatch)
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 07-cast-exponent-string.expected (tab-separated, one row per line).
-- Run: duckdb -list < 07-cast-exponent-string.sql
SELECT CAST('1e1' AS INTEGER) AS i, CAST('1e1' AS DOUBLE) AS d;
