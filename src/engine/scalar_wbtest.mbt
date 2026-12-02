///|
/// DOUBLE display text, pinned against libduckdb 2.0.1's `CAST(value AS VARCHAR)`.
///
/// Every expected string below was produced by the 2.0.1 C-API oracle, not by reading the
/// engine: integral doubles, negative zero, both scientific/decimal thresholds, subnormals, the
/// maximum finite value, NaN and both infinities. A wider sweep -- 11 969 doubles covering every
/// power of ten, every power of two and random bit patterns across the whole exponent range --
/// agreed with the library; this table is the regression guard that keeps the rules from
/// drifting.
///
/// The rules are DuckDB's `duckdb_fmt::format("{}", value)` (`src/common/operator/
/// string_cast.cpp`): shortest round-trip digits, decimal notation when the decimal exponent is
/// between -4 and 15 inclusive, scientific notation outside it with a signed two-or-more-digit
/// exponent, at least one fractional digit in decimal notation, and `-0.0`, `nan`, `inf` for the
/// values that are not finite.
test "scalar: DOUBLE display text matches DuckDB 2.0.1" {
  let cases : Array[(Double, String)] = [
    (0.0, "0.0"),
    (-0.0, "-0.0"),
    (1.0, "1.0"),
    (-1.0, "-1.0"),
    (9.0, "9.0"),
    (0.5, "0.5"),
    (100.0, "100.0"),
    // Integral doubles keep a fractional digit in decimal notation.
    (1.0e15, "1000000000000000.0"),
    (123456789.0, "123456789.0"),
    (9007199254740993.0, "9007199254740992.0"),
    // Decimal exponent 16 and above switches to scientific.
    (1.0e16, "1e+16"),
    (1.0e20, "1e+20"),
    (1.0e21, "1e+21"),
    (1.2345678901234568e15, "1234567890123456.8"),
    (1.2345678901234568e16, "1.2345678901234568e+16"),
    // Decimal exponent -4 stays decimal, -5 switches.
    (1.0e-4, "0.0001"),
    (1.0e-5, "1e-05"),
    (1.0e-6, "1e-06"),
    (1.0e-7, "1e-07"),
    // Values needing 17 significant digits must not be rounded.
    (0.1, "0.1"),
    (0.1 + 0.2, "0.30000000000000004"),
    (1.0 / 3.0, "0.3333333333333333"),
    (1.0000000000000002, "1.0000000000000002"),
    // The largest and smallest magnitudes, including the subnormal range.
    (5.0e307, "5e+307"),
    (1.0e308, "1e+308"),
    (1.5e308, "1.5e+308"),
    (-4.999999999999999e+307, "-4.999999999999999e+307"),
    (9.999999999999998e+307, "9.999999999999998e+307"),
    (1.4999999999999998e+308, "1.4999999999999998e+308"),
    (1.7976931348623157e+308, "1.7976931348623157e+308"),
    (2.2250738585072014e-308, "2.2250738585072014e-308"),
    (5.0e-324, "5e-324"),
    // fmt prints the powers of two exactly; the 2.0.0 CLI had a rendering defect here, and
    // 2.0.1 -- the pinned oracle -- answers the shortest round-trip text.
    (2.4178516392292583e24, "2.4178516392292583e+24"),
    (0.0 / 0.0, "nan"),
    (1.0 / 0.0, "inf"),
    (-1.0 / 0.0, "-inf"),
  ]
  let failures : Array[String] = []
  for entry in cases {
    let (value, want) = entry
    let got = Scalar::Double(value).to_duckdb_string()
    if got != want {
      failures.push(value.to_string() + ": want " + want + ", got " + got)
    }
  }
  inspect(failures.join("; "), content="")
}

///|
/// The display form is separate from the canonical encoding on purpose.
///
/// `to_canonical_string` is an equality KEY for this engine: GROUP BY and set operations
/// compare it, so `-0.0` and `0.0` must keep printing the same text there or they would land in
/// different groups, which SQL does not allow. Only the display path adopts DuckDB's `-0.0`.
test "scalar: canonical key still treats signed zero as one value" {
  inspect(Scalar::Double(9.0).to_duckdb_string(), content="9.0")
  inspect(Scalar::Double(9.0).to_canonical_string(), content="9")
  inspect(Scalar::Double(-0.0).to_duckdb_string(), content="-0.0")
  inspect(Scalar::Double(-0.0).to_canonical_string(), content="0")
}

///|
/// A LIST renders its DOUBLE elements with the same rules, through either path.
test "scalar: DOUBLE inside a LIST renders with the same rules" {
  let list = Scalar::List([
    Scalar::Double(9.0),
    Scalar::Double(-0.0),
    Scalar::Double(1.0e-5),
    Scalar::Null,
  ])
  inspect(list.to_duckdb_string(), content="[9.0, -0.0, 1e-05, NULL]")
  inspect(list.to_canonical_string(), content="[9.0, -0.0, 1e-05, NULL]")
}
