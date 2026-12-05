///|
/// `equi_width_bins` expectations copied from DuckDB's own binning.test (v2.0.1), which the
/// conformance corpus ingested. Every value was also checked against the installed DuckDB 2.0.1
/// library before being pinned.
test "equi_width_bins matches duckdb binning.test" {
  let db = Database::new()
  inspect(
    list_run(db, "select equi_width_bins(0, 10, 2, true)"),
    content="[5, 10]",
  )
  inspect(
    list_run(db, "select equi_width_bins(1000000, 1000010, 2, true)"),
    content="[1000005, 1000010]",
  )
  inspect(
    list_run(db, "select equi_width_bins(99, 101, 2, true)"),
    content="[100, 101]",
  )
  inspect(
    list_run(db, "select equi_width_bins(9, 11, 2, true)"),
    content="[10, 11]",
  )
  inspect(
    list_run(db, "select equi_width_bins(10, 11, 2, true)"),
    content="[10, 11]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 5, 10, true)"),
    content="[0, 1, 2, 3, 4, 5]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 10, 5, true)"),
    content="[2, 4, 6, 8, 10]",
  )
  inspect(
    list_run(db, "select equi_width_bins(-10, 0, 5, true)"),
    content="[-8, -6, -4, -2, 0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(-10, 10, 5, true)"),
    content="[-5, 0, 5, 10]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 9, 5, true)"),
    content="[2, 4, 6, 8, 10]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 1734, 10, true)"),
    content="[200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 1724, 10, true)"),
    content="[200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 1734, 10, false)"),
    content="[173, 346, 520, 693, 867, 1040, 1213, 1387, 1560, 1734]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 39343341, 10, true)"),
    content="[5000000, 10000000, 15000000, 20000000, 25000000, 30000000, 35000000, 40000000]",
  )
  inspect(
    list_run(db, "select equi_width_bins(1, 6000000, 7, true)"),
    content="[1000000, 2000000, 3000000, 4000000, 5000000, 6000000]",
  )
  inspect(
    list_run(db, "select equi_width_bins(1, 6000000, 7, false)"),
    content="[857143, 1714286, 2571429, 3428571, 4285714, 5142857, 6000000]",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(-9223372036854775808, 9223372036854775807, 5, true)",
    ),
    content="[-5000000000000000000, 0, 5000000000000000000, 9223372036854775807]",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(-9223372036854775808, 9223372036854775807, 10, true)",
    ),
    content="[-8000000000000000000, -6000000000000000000, -4000000000000000000, -2000000000000000000, 0, 2000000000000000000, 4000000000000000000, 6000000000000000000, 8000000000000000000, 9223372036854775807]",
  )
}

///|
test "equi_width_bins double path matches duckdb" {
  let db = Database::new()
  inspect(
    list_run(db, "select equi_width_bins(0.0, 9.0, 5, true)"),
    content="[2.0, 4.0, 6.0, 8.0, 10.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 9.0, 7, true)"),
    content="[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 90.0, 5, true)"),
    content="[20.0, 40.0, 60.0, 80.0, 100.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 1.0, 5, true)"),
    content="[0.2, 0.4, 0.6, 0.8, 1.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(-1.0, 0.0, 5, true)"),
    content="[-0.8, -0.6, -0.4, -0.2, 0.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(-1.0, 1.0, 5, true)"),
    content="[-0.5, 0.0, 0.5, 1.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 6.347, 3, true)"),
    content="[2.0, 4.0, 6.0, 8.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 6.347, 10, true)"),
    content="[0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0, 5.5, 6.0, 6.5]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 3.974, 5, true)"),
    content="[1.0, 2.0, 3.0, 4.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 101.5, 5, true)"),
    content="[20.0, 40.0, 60.0, 80.0, 100.0, 120.0]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 5e-324, 1000000, true)"),
    content="[5e-324]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 5e-324, 1000000, false)"),
    content="[5e-324]",
  )
  inspect(
    list_run(db, "select equi_width_bins(1.0, 1.0000000000000002, 3, true)"),
    content="[1.0000000000000002]",
  )
  inspect(
    list_run(db, "select typeof(equi_width_bins(0.0, 9.0, 5, true))"),
    content="DOUBLE[]",
  )
}

///|
test "equi_width_bins result types follow the maximum argument" {
  let db = Database::new()
  inspect(
    list_run(db, "select typeof(equi_width_bins(0, 10, 2, true))"),
    content="INTEGER[]",
  )
  inspect(
    list_run(
      db, "select typeof(equi_width_bins(1::BIGINT, 2::BIGINT, 3, false))",
    ),
    content="BIGINT[]",
  )
  inspect(
    list_run(db, "select equi_width_bins(1::BIGINT, 2::BIGINT, 1000000, false)"),
    content="[1, 2]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0, 101, 5, true)"),
    content="[20, 40, 60, 80, 100, 120]",
  )
}

///|
/// The invalid-input cases upstream marks `statement error`. Each is an error here too, and the
/// unsupported overloads are refused by name rather than returning a list of the wrong type.
test "equi_width_bins rejects invalid and unsupported inputs" {
  let db = Database::new()
  inspect(
    list_run(db, "select equi_width_bins(-0.0, -1.0, 5, true)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 1.0, -1, true)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 1.0, 99999999, true)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0, 'inf'::double, 5, true)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    list_run(db, "select equi_width_bins('a'::VARCHAR, 'z'::VARCHAR, 2, true)"),
    // Measured on 2.0.1: DuckDB has NO varchar overload and rejects the call with a binder
    // error ("Unsupported type \"VARCHAR\" for equi_width_bins"), so the rejection is invalid
    // SQL rather than a missing feature. The DATE overload below is a genuine gap and is still
    // refused by name.
    content="ERROR[binder]",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(date '1992-01-01', date '2000-01-01', 2, true)",
    ),
    content="[1996-01-01, 2000-01-01]",
  )
  inspect(
    list_run(db, "select equi_width_bins(0.0::FLOAT, 1.0::FLOAT, 5, true)"),
    content="ERROR[not_supported]",
  )
}
