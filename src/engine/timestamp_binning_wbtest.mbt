///|
/// DuckDB's timestamp-overload expectations, copied from binning.test (v2.0.1) and checked against
/// the installed 2.0.1 library. Timestamps are quoted inside a list; DATE values are not.
test "equi_width_bins timestamp path matches duckdb" {
  let db = Database::new()
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01', timestamp '2000-01-01', 2, true)",
    ),
    content="['1996-01-01 00:00:00', '2000-01-01 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 12:23:37', timestamp '2000-01-01 04:03:21', 2, true)",
    ),
    content="['1996-02-01 00:00:00', '2000-02-01 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 12:23:37', timestamp '2000-01-01 04:03:21', 5, true)",
    ),
    content="['1993-10-01 00:00:00', '1995-05-01 00:00:00', '1996-12-01 00:00:00', '1998-07-01 00:00:00', '2000-02-01 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 12:23:37', timestamp '1992-12-01 04:03:21', 4, true)",
    ),
    content="['1992-03-27 00:00:00', '1992-06-18 00:00:00', '1992-09-10 00:00:00', '1992-12-02 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 12:23:37', timestamp '1992-01-31 04:03:21', 4, true)",
    ),
    content="['1992-01-11 00:00:00', '1992-01-18 00:00:00', '1992-01-25 00:00:00', '1992-02-01 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 01:23:37.999', timestamp '1992-01-01 23:03:21.3', 4, true)",
    ),
    content="['1992-01-01 07:30:00', '1992-01-01 13:00:00', '1992-01-01 18:30:00', '1992-01-02 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 01:23:37.999', timestamp '1992-01-01 01:53:21.3', 4, true)",
    ),
    content="['1992-01-01 01:31:30', '1992-01-01 01:39:00', '1992-01-01 01:46:30', '1992-01-01 01:54:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 01:23:01.999', timestamp '1992-01-01 01:23:49.377', 4, true)",
    ),
    content="['1992-01-01 01:23:14', '1992-01-01 01:23:26', '1992-01-01 01:23:38', '1992-01-01 01:23:50']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '1992-01-01 01:23:01.2', timestamp '1992-01-01 01:23:01.943', 4, true)",
    ),
    content="['1992-01-01 01:23:01.38575', '1992-01-01 01:23:01.5715', '1992-01-01 01:23:01.75725', '1992-01-01 01:23:01.943']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '2024-06-21 15:00:00', timestamp '2024-06-22 9:00:00', 4, true)",
    ),
    content="['2024-06-21 19:30:00', '2024-06-22 00:00:00', '2024-06-22 04:30:00', '2024-06-22 09:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '2024-06-21 15:00:00', timestamp '2024-07-21 9:00:00', 4, true)",
    ),
    content="['2024-07-01 00:00:00', '2024-07-08 00:00:00', '2024-07-15 00:00:00', '2024-07-22 00:00:00']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(timestamp '2024-06-21 15:00:00.123456', timestamp '2024-06-21 15:00:00.123458', 10, true)",
    ),
    content="['2024-06-21 15:00:00.123456', '2024-06-21 15:00:00.123457', '2024-06-21 15:00:00.123458']",
  )
  inspect(
    list_run(
      db, "select equi_width_bins(TIMESTAMP '2000-01-01', TIMESTAMP '2000-01-01 00:00:00.000001', 1000000, false)",
    ),
    content="['2000-01-01 00:00:00', '2000-01-01 00:00:00.000001']",
  )
  inspect(
    list_run(
      db, "select typeof(equi_width_bins(date '1992-01-01', date '2000-01-01', 2, true))",
    ),
    content="DATE[]",
  )
  inspect(
    list_run(
      db, "select typeof(equi_width_bins(timestamp '1992-01-01', timestamp '2000-01-01', 2, true))",
    ),
    content="TIMESTAMP[]",
  )
}
