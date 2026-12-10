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
/// The error category and message of a refused statement, as `category|message`.
///
/// A `statement error` step asks for a rejection and accepts any category except NotSupported, so
/// the category is part of what a whitebox test has to pin: the wording alone would not catch a
/// refusal sliding back into an unimplemented feature that the harness merely refuses.
fn rejection_of(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected a rejection for '" + sql + "', but it executed")
      ""
    }
    Err(error) => error.category().name() + "|" + error.message()
  }
}

///|
/// `approx_quantile` is EXACT here, on purpose: DuckDB's version is a t-digest sketch. The
/// deviation is stated in `eval_aggregate`; these tests pin the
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
/// A value between two neighbours is ROUNDED with ties to even, which is what DuckDB's
/// `approx_quantile` answers (measured: over INTEGER (1),(2),(3),(4) at 0.25/0.5/0.75 the answers
/// are 2/2/4, i.e. 1.5->2, 2.5->2 and 3.5->4), so the interpolation is only refused for a type
/// with no measured order at all.
test "approx_quantile rounds an exact type with ties to even" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT approx_quantile(x, 0.5) FROM (VALUES (1), (2)) v(x)"),
    ),
    content="2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x,0.25), approx_quantile(x,0.5), approx_quantile(x,0.75) FROM (VALUES (1),(2),(3),(4)) t(x)",
      ),
    ),
    content="2|2|4",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(ts, 0.5) FROM (VALUES (TIMESTAMP '2000-01-01'), (TIMESTAMP '2000-01-02')) v(ts)",
      ),
    ),
    content="2000-01-01 12:00:00",
  )
  let message = refusal_of(
    db, "SELECT approx_quantile(x, 0.5) FROM (VALUES (INTERVAL 1 DAY), (INTERVAL 2 DAY)) v(x)",
  )
  inspect(message.contains("approx_quantile over INTERVAL"), content="true")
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
  // A percentile between two DISTINCT integers rounds with ties to even, the rule the scalar
  // form documents and this list form inherits per element (measured: 2 for (1),(2)).
  inspect(
    text_of(
      run(db, "SELECT approx_quantile(x, [0.5]) FROM (VALUES (1), (2)) v(x)"),
    ),
    content="[2]",
  )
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
/// `percentile_cont([p1, p2, ...])` is the fraction LIST form: one interpolated percentile per
/// fraction, in the order the fractions were written, as a LIST whose element type is the SCALAR
/// form's result type. The element type is NOT the argument's: a BIGINT argument answers
/// `DOUBLE[]` (measured on 2.0.0), the same way the scalar form answers DOUBLE.
test "percentile_cont list form: one percentile per fraction" {
  let db = Database::new()
  // The corpus's own ORDER BY DESC step: the clause's direction applies to every fraction.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont([0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY i) FROM range(0, 101) t(i)",
      ),
    ),
    content="[25.0, 50.0, 75.0]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont([0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY i DESC) FROM range(0, 101) t(i)",
      ),
    ),
    content="[75.0, 50.0, 25.0]",
  )
  // The element type is the scalar form's: DOUBLE for a BIGINT argument, the argument's own
  // DECIMAL for a DECIMAL one.
  inspect(
    text_of(
      run(
        db, "SELECT typeof(percentile_cont([0.25]) WITHIN GROUP (ORDER BY i)) FROM range(3) t(i)",
      ),
    ),
    content="DOUBLE[]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont([0.5]) WITHIN GROUP (ORDER BY x), typeof(percentile_cont([0.5]) WITHIN GROUP (ORDER BY x)) FROM (VALUES (1.5::DECIMAL(10,2)), (2.5), (3.5)) v(x)",
      ),
    ),
    content="[2.50]|DECIMAL(10,2)[]",
  )
  // A percentile that lands on a value is exact for DECIMAL; one that falls between two
  // DISTINCT values at a scale the DECIMAL cannot hold is refused rather than rounded, exactly
  // as the scalar form is.
  inspect(
    refusal_of(
      db, "SELECT percentile_cont([0.25]) WITHIN GROUP (ORDER BY x) FROM (VALUES (1.5::DECIMAL(10,2)), (2.5), (3.5)) v(x)",
    ).contains("between two distinct DECIMAL(10,2) values"),
    content="true",
  )
  // An empty group is NULL, not an empty list.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont([0.25, 0.5]) WITHIN GROUP (ORDER BY i) FROM range(0) t(i)",
      ),
    ),
    content="NULL",
  )
  // The named `quantile :=` spelling takes a list too.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(quantile := [0.25, 0.5]) WITHIN GROUP (ORDER BY i) FROM range(0, 101) t(i)",
      ),
    ),
    content="[25.0, 50.0]",
  )
}

///|
/// `percentile_disc(fraction)` answers the value at the discrete rank `ceil(p * n) - 1` of the
/// ordered group (clamped to the first/last value), at the argument's own type.
///
/// The rank rule was measured on DuckDB 2.0.0 for every p in 0.1..0.9 across n in 3..20. The
/// obvious `floor(p * (n - 1))` formula is WRONG: for six values it picks 2800 at p = 0.5 where
/// DuckDB picks 2900, and 2800 at p = 0.75 where DuckDB picks 2600. Those two are the corpus's
/// DESC-boundary step, pinned here.
test "percentile_disc: discrete rank" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY i) FROM range(0, 101) t(i)",
      ),
    ),
    content="25",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY i DESC) FROM range(0, 101) t(i)",
      ),
    ),
    content="75",
  )
  // The rank rule's two non-obvious points: p = 0.7 of six values is the fifth (index 4), and
  // the corpus boundary at DESC p = 0.5 / 0.75 answers 2900 / 2600.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.7) WITHIN GROUP (ORDER BY i) FROM range(0, 6) t(i)",
      ),
    ),
    content="4",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY col DESC), percentile_disc([0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY col DESC) FROM (VALUES (11000), (3100), (2900), (2800), (2600), (2500)) t(col)",
      ),
    ),
    content="2900|[3100, 2900, 2600]",
  )
  // The LIST form answers the argument's own type, and an empty group is NULL.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc([0.25]) WITHIN GROUP (ORDER BY x), typeof(percentile_disc([0.25]) WITHIN GROUP (ORDER BY x)) FROM (VALUES (10), (20), (30)) v(x)",
      ),
    ),
    content="[10]|INTEGER[]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY i), percentile_disc([0.5]) WITHIN GROUP (ORDER BY i) FROM range(0) t(i)",
      ),
    ),
    content="NULL|NULL",
  )
  // NULL values are not part of the order: (1, NULL, 3) at 0.5 has n = 2 and picks the FIRST
  // value (ceil(0.5 * 2) - 1 = 0), which is 1.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (NULL), (3)) v(x)",
      ),
    ),
    content="1",
  )
}

///|
/// A constant fraction expression is FOLDED to its value, as DuckDB folds it while binding,
/// instead of being refused by name.
///
/// Measured on 2.0.1: `percentile_cont(0.25 + 0.25)` over 0..2 is 1.0 (the median of 0, 1, 2),
/// `2 - 1` is 2.0, `CASE WHEN false THEN 0.5 ELSE 0.25 END` is 0.5, and the LIST form folds each
/// element with the same rule.
test "percentile fractions: constant expressions fold to their value" {
  let db = Database::new()
  for
    sql in [
      "SELECT percentile_cont(0.25 + 0.25) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      "SELECT percentile_cont(abs(-0.5)) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      "SELECT percentile_cont(CAST('0.5' AS DOUBLE)) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      "SELECT percentile_cont(0.5::DECIMAL) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      "SELECT percentile_cont(coalesce(NULL, 0.5)) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ] {
    inspect(text_of(run(db, sql)), content="1")
  }
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(2 - 1) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      ),
    ),
    content="2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont(CASE WHEN false THEN 0.5 ELSE 0.25 END) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      ),
    ),
    content="0.5",
  )
  // The folded value decides the overload: a constant LIST expression is the LIST form, and each
  // element is folded and validated by the same rule as a written element.
  inspect(
    text_of(
      run(
        db, "SELECT percentile_cont([0.25 + 0.25, 0.5]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
      ),
    ),
    content="[1.0, 1.0]",
  )
}

///|
/// The invalid fraction shapes are the oracle's own rejections, kept with the category AND wording
/// measured on 2.0.1.
///
/// A `statement error` step is scored as a pass only for a real rejection, so the category matters:
/// recording a non-constant fraction as `not_supported` turned these steps into refusals instead of
/// passes even though the oracle rejects them.
test "percentile fractions: measured rejections" {
  let db = Database::new()
  // NaN is rejected before the range rule: both comparisons against [0, 1] are FALSE for a NaN, so
  // an ordered range test alone would let it through. A list element NaN has the same wording.
  inspect(
    rejection_of(
      db, "SELECT percentile_disc(CAST('NaN' AS REAL)) WITHIN GROUP (ORDER BY 1)",
    ),
    content="binder|QUANTILE parameter cannot be NaN",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_cont([CAST('NaN' AS REAL)]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|QUANTILE parameter cannot be NaN",
  )
  // A NULL list is the SCALAR-form NULL rejection (the value, not the written type, decides the
  // overload); a NULL ELEMENT of the LIST form has its own shorter wording.
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(NULL::DOUBLE[]) WITHIN GROUP (ORDER BY i ASC) FROM range(3) t(i)",
    ),
    content="binder|The \"quantile\" argument in function \"quantile_cont\" must not be NULL",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_disc(NULL::DOUBLE[]) WITHIN GROUP (ORDER BY i DESC) FROM range(3) t(i)",
    ),
    content="binder|The \"quantile\" argument in function \"quantile_disc\" must not be NULL",
  )
  // A constant CASE with no matching arm folds to NULL, which is the same rejection.
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(CASE 1 WHEN 2 THEN 3 END) WITHIN GROUP (ORDER BY 1 DESC)",
    ),
    content="binder|The \"quantile\" argument in function \"quantile_cont\" must not be NULL",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_cont([NULL]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|QUANTILE parameter cannot be NULL",
  )
  // A nested aggregate and a window call are rejected even though the expression is not constant,
  // and the nested aggregate outranks the column written beside it.
  inspect(
    rejection_of(
      db, "SELECT percentile_disc(sum(1)) WITHIN GROUP (ORDER BY 1 DESC)",
    ),
    content="binder|aggregate function calls cannot be nested",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(i + sum(1)) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|aggregate function calls cannot be nested",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(row_number() over ()) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|aggregate function calls cannot contain window function calls",
  )
  // A column reference is DuckDB's constant-expression rejection.
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(i + 0.1) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|The \"quantile\" argument in function \"quantile_cont\" must be a constant expression",
  )
  // The remaining shapes keep their previous measured categories and wording.
  inspect(
    rejection_of(
      db, "SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|The \"quantile\" argument in function \"quantile_cont\" must not be NULL",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_cont('duck') WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="invalid_input|Could not convert string 'duck' to DOUBLE",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_disc(-0.5) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|PERCENTILEs can only take parameters in the range [0, 1]",
  )
  // A negative fraction in the LIST form is rejected by the same range rule, and an empty list
  // is DuckDB's own Binder error.
  inspect(
    rejection_of(
      db, "SELECT percentile_disc([-0.25, 0.5]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|PERCENTILEs can only take parameters in the range [0, 1]",
  )
  inspect(
    rejection_of(
      db, "SELECT percentile_disc([]) WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ),
    content="binder|Empty list in percentile not allowed",
  )
  // The Parser message carries the token offset, which depends on where the argument list ended;
  // the category and the wording are what the corpus's `statement error` step needs pinned.
  inspect(
    rejection_of(
      db, "SELECT percentile_disc() WITHIN GROUP (ORDER BY i) FROM range(3) t(i)",
    ).contains("parser|Wrong number of arguments for PERCENTILE_DISC"),
    content="true",
  )
}

///|
/// `approx_quantile` builds its sketch from the FINITE values only, which is why a group of
/// infinities answers NULL and a group of (inf),(2.0) answers 2 at every percentile -- while
/// `min`/`max`/`avg` keep them. A temporal interpolation runs in DOUBLE, so a TIMESTAMP pair of
/// infinities lands on the epoch.
test "approx_quantile skips non-finite values and interpolates temporal values in double" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x,0.25), approx_quantile(x,0.5), approx_quantile(x,0.75) FROM (VALUES (1.0/0.0),(2.0)) t(x)",
      ),
    ),
    content="2|2|2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x,0.5), approx_quantile(x,0.25) FROM (VALUES ('nan'::DOUBLE),(2.0),(3.0)) t(x)",
      ),
    ),
    content="2.5|2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(x,0.5) FROM (VALUES ('-infinity'::DOUBLE),(1.0/0.0)) t(x)",
      ),
    ),
    content="NULL",
  )
  inspect(
    text_of(
      run(
        db, "SELECT approx_quantile(ts, 0.5) FROM (VALUES ('infinity'::TIMESTAMP), ('-infinity'::TIMESTAMP)) t(ts)",
      ),
    ),
    content="1970-01-01 00:00:00",
  )
}
