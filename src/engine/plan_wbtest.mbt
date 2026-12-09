///|
/// A database with one small table.
fn plan_fixture() -> Database {
  let db = Database::new()
  ignore(db.execute("create table t (a integer, b integer)"))
  ignore(db.execute("insert into t values (3, 1), (1, 2), (2, 3), (null, 4)"))
  db
}

///|
/// Render a result as text, so two paths can be compared without depending on chunking.
fn render(output : QueryOutput) -> String {
  let parts : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        parts.push(chunk.value_at(r, c).to_canonical_string())
      }
    }
  }
  parts.join(",")
}

///|
/// The plan is built before execution and can be inspected.
test "plan: shape is visible before running" {
  let db = plan_fixture()
  let statement = match
    parse_sql("select a from t where a > 1 order by a limit 2") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let plan = plan_select(db, stmt) catch { _ => fail("plan failed") }
      inspect(
        plan.describe(),
        // Filter runs before projection, so the projection never sees a filtered-out row.
        content="Limit(2, 0, Sort(1, Project(1, Filter(Scan(4 rows, 2 cols)))))",
      )
    }
    _ => fail("not a select")
  }
}

///|
/// The plan path and the reference path must agree, on every shape the engine supports.
test "plan: agrees with the reference path" {
  let db = plan_fixture()
  let queries : Array[String] = [
    "select a from t", "select a, b from t where a > 1", "select a from t order by a",
    "select a from t order by a desc", "select a from t limit 2", "select a from t where b % 2 = 0 order by a limit 1",
    "select count(*) as n from t", "select b, count(*) as n from t group by b",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => value
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => value
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(render(planned), content=render(reference))
  }
}

///|
/// An interval average must agree between the plan path and the reference path too.
///
/// The two routes already share `execute_aggregate`, so this is not a second implementation to
/// compare; it is the witness that the interval branch did not acquire a dependency on which
/// route reached it (a plan binds the aggregate, the reference path evaluates it directly).
test "plan: interval average agrees with the reference path" {
  let db = Database::new()
  ignore(db.execute("create table intervals (itvl interval)"))
  ignore(
    db.execute(
      "insert into intervals values ('1 day'), ('30 days'), ('30 days'), ('30 days'), ('30 days'), (null)",
    ),
  )
  let queries : Array[String] = [
    "select avg(itvl), avg(distinct itvl) from intervals", "select avg(x) from (values (cast('1 second' as interval)), (cast('0 second' as interval)), (cast('0 second' as interval)), (cast('0 second' as interval)), (cast('0 second' as interval)), (cast('0 second' as interval))) t(x)",
    "select avg(x) from (values (cast('12 months' as interval)), (cast('11 days' as interval)), (cast('4 seconds' as interval))) t(x)",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => render(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => render(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}

///|
/// The physical plan names the algorithm, which is what makes the split visible.
test "physical: lowering names the algorithm" {
  let db = plan_fixture()
  let statement = match
    parse_sql("select a from t where a > 1 order by a limit 2") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let logical = plan_select(db, stmt) catch { _ => fail("plan failed") }
      let physical = compile_physical(logical) catch {
        _ => fail("lowering failed")
      }
      inspect(
        physical.describe(),
        content="Limit(2, 0, MergeSort(1, Project(1, Filter(Scan(4 rows, 2 cols)))))",
      )
    }
    _ => fail("not a select")
  }
}

///|
/// Aggregation lowers to a hash aggregate specifically.
test "physical: aggregation lowers to a hash aggregate" {
  let db = plan_fixture()
  let statement = match parse_sql("select b, count(*) as n from t group by b") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let logical = plan_select(db, stmt) catch { _ => fail("plan failed") }
      let physical = compile_physical(logical) catch {
        _ => fail("lowering failed")
      }
      inspect(
        physical.describe(),
        content="Limit(2147483647, 0, HashAggregate(2 items, 1 groups, Scan(4 rows, 2 cols)))",
      )
    }
    _ => fail("not a select")
  }
}

///|
/// DISTINCT is its own node in both plans, above the projection and below ORDER BY / LIMIT.
///
/// The position is the part worth pinning: deduplicating after a sort would keep one row per
/// value but order the result by an arbitrary one of that value's occurrences, and
/// deduplicating after a LIMIT would return fewer distinct rows than asked for.
test "physical: DISTINCT lowers to a deduplication node below the sort" {
  let db = plan_fixture()
  let statement = match
    parse_sql("select distinct a from t order by a limit 2") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let logical = plan_select(db, stmt) catch { _ => fail("plan failed") }
      inspect(
        logical.describe(),
        content="Limit(2, 0, Sort(1, Distinct(Project(1, Scan(4 rows, 2 cols)))))",
      )
      let physical = compile_physical(logical) catch {
        _ => fail("lowering failed")
      }
      inspect(
        physical.describe(),
        content="Limit(2, 0, MergeSort(1, Distinct(Project(1, Scan(4 rows, 2 cols)))))",
      )
    }
    _ => fail("not a select")
  }
}

///|
/// The optimizer must not change any answer, only the work.
///
/// This is the test that makes the rewrite falsifiable: the same queries run with the optimizer
/// on and off, and the rows must be identical. Without a switch, a wrong rewrite and a correct
/// one look the same.
test "optimizer: rewriting never changes the answer" {
  let plain = plan_fixture()
  let optimized = plain.with_optimizer(false)
  let queries : Array[String] = [
    "select a from t limit 2", "select a, b from t limit 3", "select a from t where a > 1 limit 1",
    "select a from t order by a limit 2", "select count(*) as n from t", "select b, count(*) as n from t group by b",
    "select a from t",
  ]
  for sql in queries {
    let with_optimizer = match plain.execute(sql) {
      Ok(value) => value
      Err(error) => fail(sql + " failed optimized: " + error.message())
    }
    let without = match optimized.execute(sql) {
      Ok(value) => value
      Err(error) => fail(sql + " failed unoptimized: " + error.message())
    }
    inspect(render(with_optimizer), content=render(without))
  }
}

///|
/// The rule fires on the shape it targets, and the plans really differ.
test "optimizer: limit is pushed below the projection" {
  let db = plan_fixture()
  let statement = match parse_sql("select a from t limit 2") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let logical = plan_select(db, stmt) catch { _ => fail("plan failed") }
      let physical = compile_physical(logical) catch {
        _ => fail("lowering failed")
      }
      inspect(
        physical.describe(),
        content="Limit(2, 0, Project(1, Scan(4 rows, 2 cols)))",
      )
      inspect(
        optimize_physical(physical).describe(),
        content="Project(1, Limit(2, 0, Scan(4 rows, 2 cols)))",
      )
    }
    _ => fail("not a select")
  }
}

///|
/// Numeric promotion must not narrow a wide or scaled type.
///
/// `numeric_rank` covers only TinyInt..Double and returns -1 for the rest, so the rank ladder
/// resolved `promote_numeric(HugeInt, Integer)` to `Integer` and a decimal met an integer and
/// lost its scale. Both were live defects that no test noticed, which is why these assertions
/// exist rather than trusting the shape of the code.
test "promotion: wide and scaled types are not narrowed" {
  inspect(promote_numeric(HugeInt, Integer).sql_name(), content="HUGEINT")
  inspect(promote_numeric(Integer, HugeInt).sql_name(), content="HUGEINT")
  inspect(promote_numeric(HugeInt, BigInt).sql_name(), content="HUGEINT")
  inspect(
    promote_numeric(Decimal(10, 2), Integer).sql_name(),
    content="DECIMAL(10,2)",
  )
  inspect(
    promote_numeric(Integer, Decimal(10, 2)).sql_name(),
    content="DECIMAL(10,2)",
  )
  // Floating point absorbs width and scale, as DuckDB does.
  inspect(promote_numeric(HugeInt, Double).sql_name(), content="DOUBLE")
  inspect(promote_numeric(Decimal(10, 2), Float).sql_name(), content="FLOAT")
  // Two decimals keep the wider scale.
  inspect(
    promote_numeric(Decimal(10, 2), Decimal(12, 4)).sql_name(),
    content="DECIMAL(12,4)",
  )
  // The ordinary ladder is unchanged.
  inspect(promote_numeric(Integer, BigInt).sql_name(), content="BIGINT")
  inspect(promote_numeric(SmallInt, Integer).sql_name(), content="INTEGER")
}

///|
/// Arithmetic over an aggregate is evaluated on the aggregate's result.
///
/// `SUM(a) + 1` lifts the aggregate out of the expression and runs the arithmetic on its result.
/// This used to be an explicit refusal: SUM over an integer column is HUGEINT, and only 64-bit
/// integer arithmetic existed. HUGEINT arithmetic is now checked 128-bit arithmetic, so the
/// query answers 7 (3 + 1 + 2, NULL excluded, +1) instead of refusing.
test "aggregate expression is evaluated on the aggregate's result" {
  let db = plan_fixture()
  match db.execute("select sum(a) + 1 as total from t") {
    Ok(output) => inspect(render(output), content="7")
    Err(error) =>
      fail(
        "an implemented aggregate expression was refused: " + error.message(),
      )
  }
}

///|
/// Decimal and HUGEINT casts are exact, or refused.
///
/// These types exist so that no value is quietly lost, so a cast must either be exact by
/// construction or raise. Rescaling up multiplies; rescaling down is only allowed when nothing is
/// dropped.
///
/// Called directly rather than through SQL: the parser does not accept `DECIMAL(w,s)` or
/// `HUGEINT` as type names yet, so `CAST(x AS DECIMAL(10,1))` is a syntax error. That gap is
/// recorded in the handoff; these functions are correct and unreachable from SQL until it closes.
test "cast: decimal and hugeint are exact or refused" {
  inspect(
    cast_scalar(Int(3L), Integer, Decimal(10, 1)).to_canonical_string(),
    content="3.0",
  )
  inspect(
    cast_scalar(
      Decimal(@big.BigInt::from_int64(25L), 1),
      Decimal(2, 1),
      Decimal(10, 2),
    ).to_canonical_string(),
    content="2.50",
  )
  inspect(
    cast_scalar(
      Decimal(@big.BigInt::from_int64(250L), 2),
      Decimal(3, 2),
      Decimal(10, 1),
    ).to_canonical_string(),
    content="2.5",
  )
  inspect(
    cast_scalar(Int(5L), Integer, HugeInt).to_canonical_string(),
    content="5",
  )
}

///|
/// The cast is reachable from SQL now that the parser knows the type names.
///
/// The previous test calls `cast_scalar` directly because `DECIMAL(w,s)` and `HUGEINT` used to be
/// syntax errors. A cast nobody can spell is not a feature, however exact its implementation.
test "cast: decimal and hugeint are spellable in SQL" {
  let db = plan_fixture()
  let decimal = match db.execute("select cast(3 as decimal(10,1)) as d") {
    Ok(value) => value
    Err(error) => fail("decimal cast failed: " + error.message())
  }
  inspect(decimal.types[0].sql_name(), content="DECIMAL(10,1)")
  inspect(render(decimal), content="3.0")
  let wide = match
    db.execute("select cast(a as hugeint) as h from t where a = 3") {
    Ok(value) => value
    Err(error) => fail("hugeint cast failed: " + error.message())
  }
  inspect(wide.types[0].sql_name(), content="HUGEINT")
  inspect(render(wide), content="3")
  // The DuckDB default keeps `CAST(x AS DECIMAL)` meaningful rather than an error.
  let defaulted = match db.execute("select cast(1 as decimal) as d") {
    Ok(value) => value
    Err(error) => fail("default decimal failed: " + error.message())
  }
  inspect(defaulted.types[0].sql_name(), content="DECIMAL(18,3)")
}

///|
/// Comparison operands are coerced to one type at bind time.
///
/// The engine used to leave a Double and an Integer for the evaluator, which coerced per row and
/// meant the typed columnar comparison path could never engage. After binding, both operands must
/// report the same type.
test "binder: comparison operands share a type" {
  let schema : Schema = {
    names: ["a"],
    types: [Integer],
    origins: None,
    collations: None,
  }
  let statement = match parse_sql("select 1 < 2.5 as c") {
    Ok(value) => value
    Err(_) => fail("parse failed")
  }
  match statement {
    Select(stmt) => {
      let item = match stmt.items[0] {
        Item(expr~, ..) => expr
        Star => fail("unexpected star")
        StarExpr(..) => fail("unexpected star expression")
      }
      match bind_expr(schema, item) {
        BBinary(_, left, right, _) => {
          // `2.5` is DECIMAL(2,1), so both sides must be decimal, not one integer and one decimal.
          inspect(left.bound_type().sql_name(), content="DECIMAL(2,1)")
          inspect(right.bound_type().sql_name(), content="DECIMAL(2,1)")
        }
        _ => fail("expected a binary comparison")
      }
    }
    _ => fail("not a select")
  }
}
