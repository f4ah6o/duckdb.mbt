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
  // The list form no longer needs to be refused: the LIST type exists and the list form is
  // implemented, exactly like the scalar form. `quantile_cont`'s list form still is refused by
  // name because its element type would be the scalar form's DOUBLE, which this engine types
  // differently from DuckDB for DECIMAL arguments.
  let list_message = refusal_of(
    db, "SELECT quantile_cont(x, [0.5]) FROM (VALUES (1.0)) v(x)",
  )
  inspect(list_message.contains("list of percentiles"), content="true")
}

///|
/// `approx_quantile(x, [p1, p2, ...])` is DuckDB's LIST form. Like the scalar form it returns the
/// EXACT quantile -- not DuckDB's t-digest sketch -- and the element type is the argument's.
test "approx_quantile list form is exact and keeps the argument type" {
  let db = Database::new()
  // The statement DuckDB's approx_quantile_decimal_scalar.test makes: a single percentile in a
  // list returns a one-element LIST of the argument's DECIMAL type.
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, [0.5]), typeof(approx_quantile(x, [0.5])) FROM (VALUES (1.5::DECIMAL(4,1)), (2.5), (3.5)) v(x)",
      ),
    ),
    content="[2.5]|DECIMAL(4,1)[]",
  )
  // One element per percentile, in the order written; DECIMAL neighbours that interpolate exactly
  // are returned, and a percentile between two DISTINCT integers is refused (the scalar rule).
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, [0.0, 0.5, 1.0]) FROM (VALUES (1.5::DECIMAL(4,1)), (2.5), (3.5)) v(x)",
      ),
    ),
    content="[1.5, 2.5, 3.5]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, [0.0, 0.5, 1.0]) FROM (VALUES (3), (1), (2)) v(x)",
      ),
    ),
    content="[1, 2, 3]",
  )
  // A percentile between two DISTINCT integers is refused, not truncated: DuckDB returns the
  // truncated value from quantile_cont, but rounding is a wrong value under this engine's rule,
  // which the scalar form already documents and this list form inherits per element.
  let interpolated = refusal_of(
    db, "SELECT approx_quantile(x, [0.5]) FROM (VALUES (1), (2)) v(x)",
  )
  inspect(interpolated.contains("between two distinct INTEGER"), content="true")
  // An empty percentile list is an empty LIST for a non-empty group, but a group with no
  // non-NULL value is NULL, exactly as DuckDB reports it.
  inspect(
    text_of(
      run(db, "SELECT approx_quantile(x, []) FROM (VALUES (1), (2)) v(x)"),
    ),
    content="[]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x, []) FROM (VALUES (NULL::DECIMAL(9,2))) v(x)",
      ),
    ),
    content="NULL",
  )
  // Percentiles are validated where DuckDB validates them: literals only, in [0, 1].
  let out_of_range = refusal_of(
    db, "SELECT approx_quantile(x, [1.5]) FROM (VALUES (1), (2)) v(x)",
  )
  inspect(out_of_range.contains("between 0 and 1"), content="true")
  let not_literal = refusal_of(
    db, "SELECT approx_quantile(x, [0.5 + 0.0]) FROM (VALUES (1), (2)) v(x)",
  )
  inspect(not_literal.contains("literal percentiles"), content="true")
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
/// `quantile_cont` over a DECIMAL keeps the argument's exact type, as DuckDB does; every other
/// numeric argument is still averaged in DOUBLE, and a type it cannot convert is still refused
/// instead of becoming NULL. This was a silent wrong answer once:
/// `quantile_cont(decimal_col, 0.5)` returned NULL for a non-empty group.
test "quantile_cont keeps DECIMAL exact and converts the rest to DOUBLE" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT quantile_cont(x, 0.5), typeof(quantile_cont(x, 0.5)) FROM (VALUES (0.25::DECIMAL(18,2)), (0.25)) v(x)",
      ),
    ),
    content="0.25|DECIMAL(18,2)",
  )
  // The DECIMAL interpolation refuses a value the type cannot hold, exactly like approx_quantile;
  // DuckDB truncates here, and rounding is the wrong value this engine will not return.
  let message = refusal_of(
    db, "SELECT quantile_cont(x, 0.5) FROM (VALUES (1::DECIMAL(1,0)), (2::DECIMAL(1,0))) v(x)",
  )
  inspect(
    message.contains("quantile_cont between two distinct DECIMAL(1,0)"),
    content="true",
  )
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

///|
/// `percentile_cont(fraction) WITHIN GROUP (ORDER BY x)` is DuckDB's ordered-set spelling of the
/// exact quantile. This pins the interpolation rule, the direction of the clause, the result type
/// and the empty/all-NULL group.
test "percentile_cont ordered-set aggregate" {
  let db = Database::new()
  // 0..100: the clause's direction is the direction the percentile is measured in, so the same
  // fraction answers a different value for ASC and DESC (the corpus's own ORDER BY DESC case).
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY i) FROM range(0, 101) t(i)",
      ),
    ),
    content="25",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY i DESC) FROM range(0, 101) t(i)",
      ),
    ),
    content="75",
  )
  // Linear interpolation between neighbours: four values at 0.5 are 1.5.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY i) FROM range(4) t(i)",
      ),
    ),
    content="1.5",
  )
  // 0 and 1 are the bounds; an empty or all-NULL group is NULL.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.0) WITHIN GROUP (ORDER BY i), percentile_cont(1.0) WITHIN GROUP (ORDER BY i) FROM range(5) t(i)",
      ),
    ),
    content="0|4",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY i) FROM range(0) t(i)",
      ),
    ),
    content="NULL",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (NULL::INT), (NULL)) v(x)",
      ),
    ),
    content="NULL",
  )
  // NULLs are not part of the quantile: (1, NULL, 3) at 0.5 is 2.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (NULL), (3)) v(x)",
      ),
    ),
    content="2",
  )
  // The declared result type is the oracle's: DOUBLE for an integer argument, and the argument's
  // own type for DECIMAL (measured on 2.0.1: typeof is DECIMAL(3,1), not DOUBLE).
  inspect(
    text_of(
      run(
        db, "SELECT typeof(percentile_cont(0.5) WITHIN GROUP (ORDER BY i)) FROM range(3) t(i)",
      ),
    ),
    content="DOUBLE",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x), typeof(percentile_cont(0.5) WITHIN GROUP (ORDER BY x)) FROM (VALUES (1.5::DECIMAL(3,1)), (2.5), (3.5)) v(x)",
      ),
    ),
    content="2.5|DECIMAL(3,1)",
  )
  // FILTER belongs to the aggregate, as for every other aggregate.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY i) FILTER (WHERE i > 0) FROM range(3) t(i)",
      ),
    ),
    content="1.5",
  )
  // DuckDB's parameter name is `quantile`, so the named spelling is the same call.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(quantile := 0.5) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      ),
    ),
    content="1",
  )
}

///|
/// The `percentile_cont` shapes this engine does not implement are refused BY NAME: the fraction
/// LIST form (DuckDB answers a LIST with one percentile per fraction) and a non-literal fraction
/// (DuckDB folds a constant expression). A wrong arity, a NULL fraction and an out-of-range one
/// are the oracle's own rejections, kept with its wording.
test "percentile_cont: shapes refused by name and invalid fractions" {
  let db = Database::new()
  let list_message = refusal_of(
    db, "SELECT percentile_cont([0.25, 0.5]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
  )
  inspect(list_message.contains("list of fractions"), content="true")
  let computed = refusal_of(
    db, "SELECT percentile_cont(0.25 + 0.25) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
  )
  inspect(computed.contains("non-literal fraction"), content="true")
  inspect(
    refusal_of(
      db, "SELECT percentile_cont() WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ).contains("Wrong number of arguments for PERCENTILE_CONT"),
    content="true",
  )
  inspect(
    refusal_of(
      db, "SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="The \"quantile\" argument in function '\"quantile_cont\"' must not be NULL",
  )
  inspect(
    refusal_of(
      db, "SELECT percentile_cont(-0.5) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="PERCENTILEs can only take parameters in the range [0, 1]",
  )
}
