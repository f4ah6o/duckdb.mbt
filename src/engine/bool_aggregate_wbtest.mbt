///|
/// Run one statement and render its result, or its error category.
fn bool_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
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
        rows.join(" / ")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `bool_and` / `bool_or`, checked against DuckDB 2.0.1.
///
/// NULLs are ignored, an empty or all-NULL group answers NULL, the result is BOOLEAN, and an
/// INTEGER argument is a BINDER error (the pin has no implicit cast to BOOLEAN for these).
test "bool_and and bool_or" {
  let db = Database::new()
  inspect(
    bool_run(db, "select bool_and(x) from (values (true),(true),(NULL)) v(x)"),
    content="true",
  )
  inspect(
    bool_run(db, "select bool_and(x) from (values (true),(false)) v(x)"),
    content="false",
  )
  inspect(
    bool_run(db, "select bool_and(x) from (values (NULL::BOOLEAN)) v(x)"),
    content="NULL",
  )
  inspect(
    bool_run(db, "select bool_or(x) from (values (false),(false)) v(x)"),
    content="false",
  )
  inspect(
    bool_run(
      db, "select bool_and(x), bool_or(x) from (values (true),(false),(NULL)) v(x)",
    ),
    content="false | true",
  )
  inspect(
    bool_run(db, "select typeof(bool_and(x)) from (values (true)) v(x)"),
    content="BOOLEAN",
  )
  inspect(
    bool_run(db, "select bool_and(x) from (values (1),(0)) v(x)"),
    content="ERROR[binder]",
  )
  // FILTER removes rows from the aggregate's input. A predicate that keeps no row leaves the
  // group empty, and an empty BOOLEAN fold is NULL (DuckDB 2.0.1 answers NULL here).
  inspect(
    bool_run(
      db, "select bool_and(x) filter (where false) from (values (true)) v(x)",
    ),
    content="NULL",
  )
  inspect(
    bool_run(
      db, "select bool_and(x) filter (where x), bool_or(x) filter (where x) from (values (true),(false),(null)) v(x)",
    ),
    content="true | true",
  )
  // The predicate keeps only the rows it keeps; the FALSE row never reaches the fold.
  inspect(
    bool_run(
      db, "select bool_and(x) filter (where x is not null and x) from (values (true),(false)) v(x)",
    ),
    content="true",
  )
}
