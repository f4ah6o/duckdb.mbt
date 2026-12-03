///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared because that is the part of the error
/// contract the differential harness also compares.
fn unnest_run(db : Database, sql : String) -> String {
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
/// The reference path walks the AST instead of the plan; an expansion must agree on both.
fn unnest_reference(db : Database, sql : String) -> String {
  match db.execute_reference(sql) {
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
/// The expansion rules, each checked against DuckDB 2.0.1, on BOTH execution routes.
test "unnest: expansion rules agree on both routes" {
  let db = Database::new()
  let queries : Array[String] = [
    "select unnest([1, 2, 3])",
    // Several unnested items in one select list zip within the row; the longest decides the
    // count and a shorter list is padded with NULL.
     "select unnest([1, 2]), unnest([10, 20, 30])",
    // A plain item repeats on every expanded row.
     "select unnest([1, 2]), 7",
    // A NULL list and an empty list contribute no row of their own.
     "select unnest([])", "select unnest(null)", "select unnest([NULL, 5])",
    // Lists are never zipped ACROSS input rows: two lists of two make four rows.
     "select unnest([i, i + 1]) from range(3) t(i)",
  ]
  let expected : Array[String] = [
    "1\n2\n3", "1 | 10\n2 | 20\nNULL | 30", "1 | 7\n2 | 7", "(no rows)", "(no rows)",
    "NULL\n5", "0\n1\n1\n2\n2\n3",
  ]
  for i = 0; i < queries.length(); i = i + 1 {
    let sql = queries[i]
    inspect(unnest_run(db, sql), content=expected[i])
    inspect(unnest_reference(db, sql), content=expected[i])
  }
}

///|
/// A list column expands per stored row; NULL and empty lists contribute no row.
test "unnest: stored list columns expand per row" {
  let db = Database::new()
  ignore(db.execute("create table ul (id integer, xs integer[])"))
  ignore(db.execute("insert into ul values (1, [1, 2]), (2, NULL), (3, [])"))
  ignore(db.execute("insert into ul values (4, [3])"))
  let sql = "select unnest(xs) from ul"
  inspect(unnest_run(db, sql), content="1\n2\n3")
  inspect(unnest_reference(db, sql), content="1\n2\n3")
}

///|
/// `unnest` is only legal as a top-level select-list item: it changes the row count, so using it
/// inside an expression is refused by name on both routes instead of expanding rows in place.
test "unnest: outside a top-level select item is refused by name" {
  let db = Database::new()
  for
    sql in [
      "select unnest([1, 2]) + 1", "select unnest([1, 2]) where unnest([true, false])",
    ] {
    inspect(unnest_run(db, sql), content="ERROR[not_supported]")
    inspect(unnest_reference(db, sql), content="ERROR[not_supported]")
  }
}

///|
/// Only a LIST can be unnested; a scalar is refused by name rather than treated as one item.
test "unnest: a non-list operand is refused by name" {
  let db = Database::new()
  let sql = "select unnest(1)"
  inspect(unnest_run(db, sql), content="ERROR[not_supported]")
  inspect(unnest_reference(db, sql), content="ERROR[not_supported]")
}

///|
/// The recursive form: `recursive := true` unwraps every LIST level and `max_depth := k` unwraps
/// k levels (clamped to the static nesting). Every value is oracle-checked on DuckDB 2.0.1, and
/// both execution routes must agree.
test "unnest: recursive and max_depth expansion agrees on both routes" {
  let db = Database::new()
  let queries : Array[String] = [
    "SELECT UNNEST([[1, 2, 3]], recursive := true)",
    "SELECT UNNEST([[1, 2, 3], [4, 5]], recursive := true)",
    "SELECT UNNEST([[[1, 2], [3, 4]], [[5]]], recursive := true)",
    "SELECT UNNEST([[[1, 2], [3, 4]], [[5]]], RECURSIVE := true)",
    // A NULL at an intermediate level contributes no row; a NULL at the final level is a row.
    "SELECT UNNEST([[1, 2], NULL, [3]], recursive := true)",
    "SELECT UNNEST([1, 2, NULL], recursive := true)",
    // max_depth unwraps exactly k levels, and is clamped to the static nesting.
    "SELECT UNNEST([[1, 2], [3, 4]], max_depth := 1)",
    "SELECT UNNEST([[[1, 2], [3, 4]]], max_depth := 2)",
    "SELECT UNNEST([[[1, 2], [3, 4]]], max_depth := 9999)",
    // A sibling UNNEST restarts at each final parent (oracle-checked zip rule).
    "SELECT UNNEST([[1, 2, 3], [4, 5]], recursive := true) AS a, UNNEST([1, 2, 3]) AS b",
  ]
  let expected : Array[String] = [
    "1\n2\n3",
    "1\n2\n3\n4\n5",
    "1\n2\n3\n4\n5",
    "1\n2\n3\n4\n5",
    "1\n2\n3",
    "1\n2\nNULL",
    "[1, 2]\n[3, 4]",
    "[1, 2]\n[3, 4]",
    "1\n2\n3\n4",
    "1 | 1\n2 | 2\n3 | 3\n4 | 1\n5 | 2\nNULL | 3",
  ]
  for i = 0; i < queries.length(); i = i + 1 {
    let sql = queries[i]
    inspect(unnest_run(db, sql), content=expected[i])
    inspect(unnest_reference(db, sql), content=expected[i])
  }
}

///|
/// The named arguments are constants read once by the parser, so a value that is not a constant,
/// an unknown name, a depth of 0 and a non-BOOLEAN flag each fail with the category DuckDB uses.
test "unnest: named-argument rejections keep DuckDB's error category" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("SELECT UNNEST([1, 2, 3], rec := true)", "ERROR[binder]"),
    ("SELECT UNNEST([1, 2, 3], max_depth := 0)", "ERROR[binder]"),
    ("SELECT UNNEST([1, 2, 3], recursive := 'hello')", "ERROR[conversion]"),
    ("SELECT UNNEST([1, 2, 3], max_depth := 'x')", "ERROR[conversion]"),
    ("SELECT UNNEST([1, 2, 3], recursive := true, 5)", "ERROR[binder]"),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(unnest_run(db, sql), content=expected)
    inspect(unnest_reference(db, sql), content=expected)
  }
  // Duplicate `recursive` arguments are accepted: DuckDB answers 1, 2, 3 for this query.
  let duplicate = "SELECT UNNEST([1, 2, 3], recursive := true, recursive := true)"
  inspect(unnest_run(db, duplicate), content="1\n2\n3")
  // `max_depth` then `recursive := true`: the LAST mode-setting argument wins (oracle-checked).
  let last_wins = "SELECT UNNEST([[1, 2], [3, 4]], max_depth := 1, recursive := true)"
  inspect(unnest_run(db, last_wins), content="1\n2\n3\n4")
}
