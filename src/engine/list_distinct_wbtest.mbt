///|
/// Run one statement and render its rows as canonical text, or its error category.
fn list_distinct_run(db : Database, sql : String) -> String {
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
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `list_distinct` and DuckDB's method-call spelling, both measured on 2.0.1.
///
/// NULL ELEMENTS ARE DROPPED (not kept once): `list_distinct([1, NULL])` is [1] and
/// `list_distinct([NULL::INT])` is []. The element ORDER here is first occurrence;
/// DuckDB's is a hash order (it answers [2, 3, 1] for [1, 2, 1, 3]) and is not part of the
/// function's contract, so the tests below either sort the result or use a single element.
test "list_distinct: elements, NULLs and types" {
  let db = Database::new()
  inspect(
    list_distinct_run(db, "select list_distinct([1, 1, 2])"),
    content="[1, 2]",
  )
  inspect(
    list_distinct_run(db, "select list_distinct([1, NULL, 1, NULL])"),
    content="[1]",
  )
  inspect(
    list_distinct_run(db, "select list_distinct([NULL::INT])"),
    content="[]",
  )
  inspect(
    list_distinct_run(db, "select list_distinct(NULL::INT[])"),
    content="NULL",
  )
  inspect(
    list_distinct_run(db, "select typeof(list_distinct([1, 2]::INT[2]))"),
    content="INTEGER[]",
  )
  // Nested values compare structurally, so the duplicate list is removed.
  inspect(
    list_distinct_run(db, "select list_distinct([[1], [1], [2]])"),
    content="[[1], [2]]",
  )
  // A non-list argument and a wrong arity have no overload: Binder errors, not refusals.
  inspect(
    list_distinct_run(db, "select list_distinct(1)"),
    content="ERROR[binder]",
  )
  inspect(
    list_distinct_run(db, "select list_distinct([1], [2])"),
    content="ERROR[binder]",
  )
}

///|
/// `expr.method(args)` is the ordinary call with the receiver prepended as the first positional
/// argument (DuckDB 2.0.1: `list_distinct([1,1,2]).list_sort()` is [1, 2]).
test "method-call syntax" {
  let db = Database::new()
  inspect(
    list_distinct_run(
      db, "select list_distinct([1, 1, 2]::INTEGER[3]).list_sort()",
    ),
    content="[1, 2]",
  )
  inspect(list_distinct_run(db, "select 'abc'.upper()"), content="ABC")
  inspect(
    list_distinct_run(db, "select 'abc'.starts_with('ab')"),
    content="true",
  )
  // The receiver can be a bare column name, which is otherwise a qualified reference.
  let _ = list_distinct_run(db, "create table t(s varchar)")
  let _ = list_distinct_run(db, "insert into t values ('ab')")
  inspect(list_distinct_run(db, "select s.upper() from t"), content="AB")
  // A method call can take arguments of its own: the receiver is the FIRST argument.
  inspect(
    list_distinct_run(db, "select [1, 2, 3].list_aggr('sum')"),
    content="6",
  )
}
