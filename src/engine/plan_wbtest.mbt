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
