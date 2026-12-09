///|
/// The statistics family's corner cases, measured on DuckDB 2.0.1.
///
/// `corr(1,1)` and `regr_slope(1,1)` are NaN -- a zero deviation divides 0 by 0, and NaN is a
/// VALUE the oracle's own runner accepts (this is why the SQLLogicTest comparator needed
/// ApproxEqual). `regr_intercept(1,1)` and `regr_r2(1,1)` are NULL, `var_pop(1)` is 0,
/// `var_samp(1)` and every moment with too few rows are NULL, and `sem(1)` is 0.
test "statistics: types and small-group corner cases" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select typeof(var_pop(1)), typeof(var_samp(1)), typeof(sem(1)), typeof(corr(1,1)), typeof(regr_avgx(1,1)), typeof(kurtosis(1)), typeof(kurtosis_pop(1)), typeof(skewness(1))",
      ),
    ),
    content="DOUBLE|DOUBLE|DOUBLE|DOUBLE|DOUBLE|DOUBLE|DOUBLE|DOUBLE",
  )
  inspect(
    text_of(
      run(
        db, "select var_pop(1), var_samp(1), sem(1), regr_intercept(1,1), regr_r2(1,1), kurtosis(1), kurtosis_pop(1), skewness(1)",
      ),
    ),
    content="0|NULL|0|NULL|NULL|NULL|NULL|NULL",
  )
  inspect(
    text_of(
      run(
        db, "select isnan(corr(1,1)), isnan(regr_slope(1,1)), regr_avgx(NULL,NULL), regr_avgy(NULL,NULL), regr_count(NULL,NULL)",
      ),
    ),
    content="true|true|NULL|NULL|0",
  )
  // A constant side on ONE axis is the other way to reach the 0/0 answer.
  inspect(
    text_of(run(db, "select isnan(corr(1, x)) from (values (1), (2)) t(x)")),
    content="true",
  )
}

///|
/// The regression family and `corr` over the corpus's `aggr` table, rounded to the six decimals
/// the upstream file writes. The expected text is DuckDB 2.0.1's value for the same table
/// (test/sql/aggregate/aggregates/test_regression.test, test_corr.test).
test "statistics: regression family and corr over the corpus table" {
  let db = Database::new()
  for
    statement in [
      "create table aggr(k int, v decimal(10,2), v2 decimal(10,2))", "insert into aggr values (1, 10, null), (2, 10, 11), (2, 20, 22), (2, 25, null), (2, 30, 35)",
    ] {
    ignore(run(db, statement))
  }
  inspect(
    text_of(
      run(
        db, "select round(regr_avgx(v, v2), 6), round(regr_avgy(v, v2), 6), regr_count(v, v2), round(regr_slope(v, v2), 6), round(regr_r2(v, v2), 6), round(regr_sxx(v, v2), 6), round(regr_syy(v, v2), 6), round(regr_sxy(v, v2), 6), round(regr_intercept(v, v2), 6) from aggr",
      ),
    ),
    content="22.666667|20|3|0.831409|0.997691|288.666667|200|240|1.154734",
  )
  inspect(
    text_of(
      run(
        db, "select k, round(regr_avgx(v, v2), 6), round(regr_avgy(v, v2), 6), regr_count(v, v2), round(regr_slope(v, v2), 6) from aggr group by k order by all",
      ),
    ),
    content="1|NULL|NULL|0|NULL ; 2|22.666667|20|3|0.831409",
  )
  inspect(
    text_of(run(db, "select round(corr(v, v2), 10) from aggr")),
    content="0.9988445981",
  )
  inspect(
    text_of(
      run(
        db, "select k, round(corr(v, v2), 10) from aggr group by k order by all",
      ),
    ),
    content="1|NULL ; 2|0.9988445981",
  )
  // The corpus's extreme-value steps: the first argument is y, the second x, and the
  // co-moment overflows to inf where DuckDB's does (measured: regr_sxx(0, 2e230*i) is inf).
  inspect(
    text_of(
      run(
        db, "select regr_r2(0, 1e230*i), regr_r2(1e230*i, i), regr_r2(1e230*i, 0), regr_r2(0, i) from range(5) tbl(i)",
      ),
    ),
    content="1|0|NULL|1",
  )
  inspect(
    text_of(
      run(
        db, "select regr_sxx(0, 2e230*i) > 1e307, regr_sxx(2e230*i, 0) from range(5) tbl(i)",
      ),
    ),
    content="true|0",
  )
}

///|
/// `var_pop` / `var_samp` / `sem` (and the `variance` alias) over the stddev file's table and
/// its IEEE-754 extreme values. The inf/nan expectations are the corpus's own (test_stddev.test
/// lines 147-182): Welford's recurrence overflows to inf exactly as DuckDB's does.
test "statistics: variance family and the variance alias" {
  let db = Database::new()
  for
    statement in [
      "create table stddev_test(val integer, grp integer)", "insert into stddev_test values (42, 1), (43, 1), (42, 2), (1000, 2), (NULL, 1), (NULL, 3)",
    ] {
    ignore(run(db, statement))
  }
  inspect(
    text_of(
      run(
        db, "select round(var_samp(val), 1), round(var_pop(val), 1) from stddev_test",
      ),
    ),
    content="229281.6|171961.2",
  )
  inspect(
    text_of(
      run(
        db, "select grp, round(var_samp(val), 1), round(var_pop(val), 2) from stddev_test group by grp order by grp",
      ),
    ),
    content="1|0.5|0.25 ; 2|458882|229441 ; 3|NULL|NULL",
  )
  inspect(
    text_of(run(db, "select round(variance(val), 1) from stddev_test")),
    content="229281.6",
  )
  // 1e301 squared overflows; an infinite INPUT makes the deviation NaN. DuckDB's own file
  // writes inf/nan for these, so the values are compared by predicate here (isinf is not an
  // engine function; a value above 1e307 can only be inf for this recurrence).
  inspect(
    text_of(
      run(
        db, "select var_pop(a) > 1e307, var_samp(a) > 1e307 from (values (1e301), (-1e301)) t(a)",
      ),
    ),
    content="true|true",
  )
  inspect(
    text_of(
      run(
        db, "select isnan(var_pop(a)), isnan(var_samp(a)) from (values (1.0/0.0), (2.0)) t(a)",
      ),
    ),
    content="true|true",
  )
  // sem: the corpus's group values (3.697550 / 5.663398) and the whole-table 3.577709.
  inspect(
    text_of(
      run(
        db, "select grp, round(sem(val), 6) from stddev_test group by grp order by grp",
      ),
    ),
    content="1|0.353553 ; 2|338.704148 ; 3|NULL",
  )
}

///|
/// `kurtosis`, `kurtosis_pop` and `skewness` over the corpus's `aggr` table, its small
/// constant inputs (M2 exactly 0 -> NULL), its near-constant 1e6 values, and its Out of Range
/// errors. Values are DuckDB 2.0.1's for the same tables (test_kurtosis.test, test_skewness.test).
test "statistics: kurtosis, kurtosis_pop and skewness" {
  let db = Database::new()
  // Constant input: M2 is exactly 0, so every one of them is NULL rather than rounding noise.
  inspect(
    text_of(
      run(db, "select kurtosis(i) from (values (0),(0),(0),(0),(0),(0)) t(i)"),
    ),
    content="NULL",
  )
  inspect(text_of(run(db, "select kurtosis(10) from range(5)")), content="NULL")
  inspect(
    text_of(run(db, "select kurtosis(10) from range(5) where 1 == 0")),
    content="NULL",
  )
  for
    statement in [
      "create table aggr(k int, v int, v2 int)", "insert into aggr values (1, 10, null), (2, 10, 11), (2, 10, 15), (2, 10, 18), (2, 20, 22), (2, 20, 25), (2, 25, null), (2, 30, 35), (2, 30, 40), (2, 30, 50), (2, 30, 51)",
    ] {
    ignore(run(db, statement))
  }
  inspect(
    text_of(
      run(
        db, "select round(kurtosis(k), 6), round(kurtosis(v), 6), round(kurtosis(v2), 6) from aggr",
      ),
    ),
    content="11|-1.961428|-1.44512",
  )
  inspect(
    text_of(
      run(
        db, "select round(kurtosis_pop(k), 6), round(kurtosis_pop(v), 6), round(kurtosis_pop(v2), 6) from aggr",
      ),
    ),
    content="6.1|-1.676857|-1.358688",
  )
  inspect(
    text_of(
      run(
        db, "with onetwo as (select range::float as v from range(1,3)) select round(kurtosis_pop(v), 6) from onetwo",
      ),
    ),
    content="-2",
  )
  inspect(
    text_of(
      run(db, "select round(kurtosis(v2), 6) from aggr group by v order by all"),
    ),
    content="-3.977599 ; NULL ; NULL ; NULL",
  )
  inspect(
    text_of(
      run(
        db, "select round(skewness(k), 6), round(skewness(v), 6), round(skewness(v2), 6) from aggr",
      ),
    ),
    content="-3.316625|-0.163444|0.365401",
  )
  // A real but tiny variance on a large magnitude must not be mistaken for zero, and must not
  // be mistaken for noise either: these are DuckDB's values for the same rows.
  inspect(
    text_of(
      run(
        db, "SELECT kurtosis(x) > 3.9, kurtosis_pop(x) < -0.6 FROM (VALUES (1000000.0), (1000000.0), (1000000.0), (1000000.001)) t(x)",
      ),
    ),
    content="true|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT round(skewness(x), 7) FROM (VALUES (1000000.0), (1000000.0), (1000000.001)) t(x)",
      ),
    ),
    content="1.7320508",
  )
  // Out of Range, not a wrong value: the finalize result is not finite (kurtosis.cpp and
  // skew.cpp throw the same error DuckDB does).
  match
    db.execute(
      "select kurtosis(i) from (values (2e304), (2e305), (2e306), (2e307)) t(i)",
    ) {
    Ok(_) => fail("an out-of-range kurtosis must be an error, not a value")
    Err(error) => inspect(error.category().name(), content="invalid_input")
  }
  match
    db.execute("select skewness(i) from (values (-2e307), (0), (2e307)) t(i)") {
    Ok(_) => fail("an out-of-range skewness must be an error, not a value")
    Err(error) => inspect(error.category().name(), content="invalid_input")
  }
}

///|
/// The window forms the corpus exercises: `regr_*` / `corr` / `kurtosis` / `skewness` / `sem`
/// over a PARTITION with no ORDER BY (the whole-partition default frame). An ORDER BY or a
/// written frame stays a named refusal, because a frame changes which PAIRS a row holds.
test "statistics: window forms and the framed refusal" {
  let db = Database::new()
  for
    statement in [
      "create table aggr(k int, v decimal(10,2), v2 decimal(10,2))", "insert into aggr values (1, 10, null), (2, 10, 11), (2, 20, 22), (2, 25, null), (2, 30, 35)",
    ] {
    ignore(run(db, statement))
  }
  inspect(
    text_of(
      run(
        db, "select k, round(sem(v) over (partition by k), 6) from aggr order by all",
      ),
    ),
    content="1|0 ; 2|3.69755 ; 2|3.69755 ; 2|3.69755 ; 2|3.69755",
  )
  inspect(
    text_of(
      run(
        db, "select round(regr_avgx(v, v2) over (partition by k), 6) from aggr order by 1",
      ),
    ),
    content="22.666667 ; 22.666667 ; 22.666667 ; 22.666667 ; NULL",
  )
  // A framed or ordered two-argument window is a NAMED refusal, not an answer over a frame
  // whose pair selection was never measured.
  match
    db.execute(
      "select regr_avgx(v, v2) over (partition by k order by v) from aggr",
    ) {
    Ok(_) => fail("a framed two-argument window aggregate must stay refused")
    Err(error) =>
      inspect(
        error.message().contains("ordered or framed window") ||
        error.message().contains("whole-partition"),
        content="true",
      )
  }
}

///|
/// The binder rules: a statistics aggregate takes the numeric types DuckDB casts to DOUBLE.
/// A VARCHAR argument or a second argument that is not numeric is a Binder error; without the
/// second-argument check the executor's numeric conversion would silently skip rows and answer
/// a different value.
test "statistics: non-numeric arguments are binder errors" {
  let db = Database::new()
  for
    sql in [
      "select var_pop('x')", "select kurtosis('x')", "select regr_slope(1, 'x')",
      "select corr('x', 1)", "select covar_pop(1, 'x')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must be refused rather than answered")
      Err(error) => inspect(error.category().name(), content="binder")
    }
  }
}
