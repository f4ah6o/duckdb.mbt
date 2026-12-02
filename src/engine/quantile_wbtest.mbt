///|
/// The engine's refusal message for a statement, failing the test when it succeeds.
fn refusal_of(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected a refusal for '" + sql + "', but it executed")
      ""
    }
    Err(error) => error.message()
  }
}

///|
/// `approx_quantile` is EXACT here, on purpose: DuckDB's version is a t-digest sketch. The
/// deviation is documented in docs/HANDOFF.md and stated in `eval_aggregate`; these tests pin the
/// behaviour that replaces it, so a later change to a real sketch has to come with a decision.
test "approx_quantile is exact and keeps the argument type" {
  let db = Database::new()
  // The same statements DuckDB's own approx_quantile_decimal_scalar.test asks for: a DECIMAL
  // argument must produce a DECIMAL, not a DOUBLE and not NULL.
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, 0.5), typeof(approx_quantile(x, 0.5)) FROM (VALUES (0.25::DECIMAL(18,2)), (0.25), (0.25)) v(x)",
      ),
    ),
    content="0.25|DECIMAL(18,2)",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, 0.5), typeof(approx_quantile(x, 0.5)) FROM (VALUES (0.5::DECIMAL(2,1)), (0.5), (0.5)) v(x)",
      ),
    ),
    content="0.5|DECIMAL(2,1)",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, 0.5), typeof(approx_quantile(x, 0.5)) FROM (VALUES (12.75::DECIMAL(38,2)), (12.75), (12.75)) v(x)",
      ),
    ),
    content="12.75|DECIMAL(38,2)",
  )
  // Two equal neighbours interpolate to themselves exactly, which is what a two-row group asks for.
  inspect(
    text_of(
      run(
        db, "SELECT g, approx_quantile(x, 0.5) FROM (VALUES (1, 1.25::DECIMAL(9,2)), (1, 1.25), (2, 7.75), (2, 7.75)) v(g, x) GROUP BY g ORDER BY g",
      ),
    ),
    content="1|1.25 ; 2|7.75",
  )
  // A group of only NULLs is NULL, as is an empty group.
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, 0.5) FROM (VALUES (NULL::DECIMAL(9,2))) v(x)",
      ),
    ),
    content="NULL",
  )
  // The floating path interpolates, exactly like quantile_cont. The casts are explicit because
  // `1.0` is a DECIMAL(2,1) literal in this dialect, not a DOUBLE.
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, 0.5) FROM (VALUES (1.0::DOUBLE), (2.0::DOUBLE), (3.0::DOUBLE), (4.0::DOUBLE)) v(x)",
      ),
    ),
    content="2.5",
  )
}

///|
/// An interpolated percentile whose value the argument's type cannot hold is refused, not rounded.
test "approx_quantile refuses an unrepresentable interpolation" {
  let db = Database::new()
  let message = refusal_of(
    db, "SELECT approx_quantile(x, 0.5) FROM (VALUES (1), (2)) v(x)",
  )
  inspect(
    message.contains("approx_quantile between two distinct"),
    content="true",
  )
  // The list form needs a LIST type, which the engine does not have: say so by name.
  let list_message = refusal_of(
    db, "SELECT approx_quantile(x, [0.5]) FROM (VALUES (1.0)) v(x)",
  )
  inspect(list_message.contains("list of percentiles"), content="true")
}

///|
/// `typeof` reports the type the binder decided, at bind time, for DECIMAL included.
test "typeof reports the bound type" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT typeof(1)")), content="INTEGER")
  inspect(
    text_of(run(db, "SELECT typeof(1.5::DECIMAL(4,1))")),
    content="DECIMAL(4,1)",
  )
  inspect(
    text_of(run(db, "SELECT typeof(CAST(1 AS VARCHAR))")),
    content="VARCHAR",
  )
}

///|
/// `quantile_cont` returns DOUBLE, so an argument it cannot convert exactly is refused instead of
/// becoming NULL. This was a silent wrong answer: `quantile_cont(decimal_col, 0.5)` returned NULL
/// for a non-empty group.
test "quantile_cont refuses a type it cannot convert" {
  let db = Database::new()
  let message = refusal_of(
    db, "SELECT quantile_cont(x, 0.5) FROM (VALUES (0.25::DECIMAL(18,2)), (0.25)) v(x)",
  )
  inspect(message.contains("quantile_cont over DECIMAL(18,2)"), content="true")
  // And the reference path's result type now agrees with the binder's, so a non-DOUBLE numeric
  // argument no longer loses the interpolated value (it used to come back as 0).
  inspect(
    text_of(
      run(db, "SELECT quantile_cont(x, 0.5) FROM (VALUES (5), (7), (9)) v(x)"),
    ),
    content="7",
  )
}

///|
/// A list literal used to be refused by name because the missing construct was the LIST type.
/// That type now exists, so this pins the positive behaviour instead of the old refusal: [1, 2]
/// parses, binds as INTEGER[] and renders exactly as DuckDB does.
test "list literals are accepted and rendered" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT [1, 2]")), content="[1, 2]")
}
