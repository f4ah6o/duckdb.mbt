///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared, because that is the part of the error
/// contract the differential harness also compares.
fn window_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => window_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// Render a result as one line per row of cells joined by " | ".
fn window_render(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join(" | "))
    }
  }
  if rows.length() == 0 {
    "(no rows)"
  } else {
    rows.join("\n")
  }
}

///|
/// The fixture the window tests share: a table whose `arg` values are all distinct, so a
/// row_number over them is a permutation with no tie to break.
fn window_fixture() -> Database {
  let db = Database::new()
  ignore(db.execute("create table t1 (val varchar, arg int)"))
  ignore(
    db.execute(
      "insert into t1 values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
  )
  db
}

///|
/// `row_number() OVER (ORDER BY ...)` numbers rows in the window's ordering.
///
/// Every expectation in this test was recorded from libduckdb 2.0.1, with the outer ORDER BY
/// present so only the NUMBER is being compared and not the row order.
test "window: row_number follows the window ordering" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select arg, row_number() over (order by arg) as rid from t1 order by arg",
    ),
    content="1 | 1\n2 | 2\n3 | 3\n4 | 4\n5 | 5\n6 | 6",
  )
  inspect(
    window_run(
      db, "select arg, row_number() over (order by arg desc) as rid from t1 order by arg",
    ),
    content="1 | 6\n2 | 5\n3 | 4\n4 | 3\n5 | 2\n6 | 1",
  )
  // Several keys, in priority order, with DESC on the first only.
  inspect(
    window_run(
      db, "select x, y, row_number() over (order by x desc, y) as rid from (values (1, 10), (2, 20), (2, 5)) t(x, y) order by x desc, y",
    ),
    content="2 | 5 | 1\n2 | 20 | 2\n1 | 10 | 3",
  )
  // NULLs sort LAST by default in both directions, which is the same rule the query's own
  // ORDER BY uses.
  inspect(
    window_run(
      db, "select x, row_number() over (order by x) as rid from (values (null), (1), (2)) t(x) order by x",
    ),
    content="1 | 1\n2 | 2\nNULL | 3",
  )
}

///|
/// The frame clause is ignored by `row_number()`, exactly as SQL defines it and as DuckDB
/// answers: a rank cannot depend on which neighbours a frame would have included.
test "window: row_number ignores the frame" {
  let db = window_fixture()
  let plain = window_run(
    db, "select arg, row_number() over (order by arg) as rid from t1 order by arg",
  )
  let framed = window_run(
    db, "select arg, row_number() over (order by arg rows between 1 preceding and current row) as rid from t1 order by arg",
  )
  inspect(framed, content=plain)
}

///|
/// A window function adds a column; it does not reorder the relation.
///
/// This is a deliberate, documented difference from DuckDB, whose window operator happens to
/// emit rows in the window's ordering. Row order without an ORDER BY is not guaranteed by SQL,
/// and both the statements this engine's corpus exercises sort their result explicitly, so the
/// engine keeps the input order instead of copying an implementation artifact.
test "window: row order is the input order, not the window ordering" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select val, row_number() over (order by arg desc) as rid from t1",
    ),
    content="a | 5\na | 6\nb | 2\nb | 3\na | 4\nb | 1",
  )
}

///|
/// The corpus statement that needed `list()` and `row_number()`, end to end.
test "window: list over a numbered derived table" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "SELECT list(rs.val) FROM (SELECT val, arg, row_number() OVER (ORDER BY arg DESC) as rid FROM t1 ORDER BY val) as rs WHERE rid < 4;",
    ),
    content="[b, b, b]",
  )
}

///|
/// Everything outside the implemented window subset is refused BY NAME, never computed over a
/// frame or a partition the engine did not apply.
test "window: the unimplemented surface is refused by name" {
  let db = window_fixture()
  let refused : Array[String] = [
    // PARTITION BY needs one frame per partition; every window here is over the whole input.
    "select row_number() over (partition by val order by arg) from t1",
    // A window over unordered rows would number them by an arbitrary order.
     "select row_number() over () from t1",
    // Window functions other than row_number and the supported aggregates.
     "select rank() over (order by arg) from t1", "select lag(arg) over (order by arg) from t1",
    // Aggregate windows arrive with their own increment; refused, not guessed at.
     "select count(*) over (order by arg) from t1",
    // FILTER on a plain aggregate is valid SQL that this engine does not implement.
     "select count(*) filter (where arg > 1) from t1",
    // A window is not a per-row scalar: WHERE cannot see one.
     "select arg from t1 where row_number() over (order by arg) = 1",
    // DuckDB evaluates windows over the GROUPED rows; this engine cannot.
     "select arg, row_number() over (order by arg) from t1 group by arg", "select arg, row_number() over (order by arg), count(*) from t1",
    // unnest changes the number of rows a window would read.
     "select unnest([1, 2]), row_number() over (order by arg) from t1",
  ]
  for sql in refused {
    inspect(window_run(db, sql), content="ERROR[not_supported]")
  }
}

///|
/// The plan path and the reference path must answer a window query identically.
///
/// The window operator itself is shared, deliberately and like `execute_aggregate`: two
/// implementations of one frame rule would be two answers. What this compares is the wiring --
/// the frame is computed over the reference path's own relation, from its own FROM/WHERE.
test "window: both execution paths agree" {
  let db = window_fixture()
  let queries : Array[String] = [
    "select arg, row_number() over (order by arg) as rid from t1 order by arg", "select arg, row_number() over (order by arg desc, val) as rid from t1 order by arg",
    "select val from (select val, row_number() over (order by arg) as rid from t1) as s where rid < 3",
    "select list(val) from (select val, row_number() over (order by arg desc) as rid from t1 order by val) as rs where rid < 4",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => window_render(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => window_render(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}
