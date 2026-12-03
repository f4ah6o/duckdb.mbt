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
/// `unnest` may sit inside an enclosing select-list expression. DuckDB expands the row-producing
/// call first and applies the enclosing expression to each expanded row, so every value below is
/// oracle-checked on 2.0.1 and must agree on both routes.
test "unnest: inside an enclosing select-list expression" {
  let db = Database::new()
  let queries : Array[String] = [
    "select unnest([1, 2]) + 1", "select trim(unnest([' a ', 'b '])) as tag order by tag",
    // Every call in the item list joins the same expansion, so two calls in one expression ZIP
    // exactly as two select-list items do.
     "select unnest([1, 2]) + unnest([10, 20])", "select unnest([1, 2, 3]) + unnest([10, 20])",
    "select unnest([1, 2]) as a, trim(unnest(['x'])) as b",
    // A NULL or an empty list still contributes no row of its own inside an expression.
     "select trim(unnest(null))", "select trim(unnest([]))",
    // The enclosing expression may also read an ordinary input column.
     "select unnest([1, 2]) + i from (select 10 as i) t",
    // The recursive form is allowed inside the expression too.
     "select trim(unnest([[' a '], [' b ']], recursive := true))",
  ]
  let expected : Array[String] = [
    "2\n3", "a\nb", "11\n22", "11\n22\nNULL", "1 | x\n2 | NULL", "(no rows)", "(no rows)",
    "11\n12", "a\nb",
  ]
  for i = 0; i < queries.length(); i = i + 1 {
    let sql = queries[i]
    inspect(unnest_run(db, sql), content=expected[i])
    inspect(unnest_reference(db, sql), content=expected[i])
  }
}

///|
/// `UNNEST(UNNEST(...))` is DuckDB's Binder rejection, not a shape to invent an answer for: the
/// recursive form is the supported spelling. Both routes must reject it, because the SLT corpus
/// records `statement error` for it.
test "unnest: nested UNNEST calls are a binder rejection" {
  let db = Database::new()
  for
    sql in [
      "select unnest(unnest([[1, 2, 3]]))", "select unnest(reverse(unnest([[1, 2], [3]])))",
      "select list_transform([1, 2], lambda x: unnest([x]))",
    ] {
    inspect(unnest_run(db, sql), content="ERROR[binder]")
    inspect(unnest_reference(db, sql), content="ERROR[binder]")
  }
}

///|
/// A row-changing call outside the select list (a WHERE predicate) is still refused by name on
/// both routes, because the predicate needs one BOOLEAN per row.
test "unnest: outside the select list is refused by name" {
  let db = Database::new()
  let sql = "select unnest([1, 2]) where unnest([true, false])"
  inspect(unnest_run(db, sql), content="ERROR[not_supported]")
  inspect(unnest_reference(db, sql), content="ERROR[not_supported]")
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
    "SELECT UNNEST([[1, 2, 3]], recursive := true)", "SELECT UNNEST([[1, 2, 3], [4, 5]], recursive := true)",
    "SELECT UNNEST([[[1, 2], [3, 4]], [[5]]], recursive := true)", "SELECT UNNEST([[[1, 2], [3, 4]], [[5]]], RECURSIVE := true)",
    // A NULL at an intermediate level contributes no row; a NULL at the final level is a row.
     "SELECT UNNEST([[1, 2], NULL, [3]], recursive := true)", "SELECT UNNEST([1, 2, NULL], recursive := true)",
    // max_depth unwraps exactly k levels, and is clamped to the static nesting.
     "SELECT UNNEST([[1, 2], [3, 4]], max_depth := 1)", "SELECT UNNEST([[[1, 2], [3, 4]]], max_depth := 2)",
    "SELECT UNNEST([[[1, 2], [3, 4]]], max_depth := 9999)",
    // A sibling UNNEST restarts at each final parent (oracle-checked zip rule).
     "SELECT UNNEST([[1, 2, 3], [4, 5]], recursive := true) AS a, UNNEST([1, 2, 3]) AS b",
  ]
  let expected : Array[String] = [
    "1\n2\n3", "1\n2\n3\n4\n5", "1\n2\n3\n4\n5", "1\n2\n3\n4\n5", "1\n2\n3", "1\n2\nNULL",
    "[1, 2]\n[3, 4]", "[1, 2]\n[3, 4]", "1\n2\n3\n4", "1 | 1\n2 | 2\n3 | 3\n4 | 1\n5 | 2\nNULL | 3",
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

///|
/// The output column names of one statement, or its error category.
///
/// Column NAMES are not compared by SQLLogicTest, so a column expansion that produced the right
/// values under the wrong names would pass the corpus. DuckDB's rule is that the names are the
/// field names (`UNNEST({'a': 1, 'b': 2})` answers `a` and `b`), which this pins directly.
fn unnest_names(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => output.names.join(",")
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
fn unnest_reference_names(db : Database, sql : String) -> String {
  match db.execute_reference(sql) {
    Ok(output) => output.names.join(",")
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The error text of one statement, for the two refusals whose MESSAGE is part of DuckDB's
/// contract (the corpus records them, even though the harness does not compare the text).
fn unnest_error_text(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "(ok)"
    Err(error) => error.category().name() + ": " + error.message()
  }
}

///|
fn unnest_reference_error_text(db : Database, sql : String) -> String {
  match db.execute_reference(sql) {
    Ok(_) => "(ok)"
    Err(error) => error.category().name() + ": " + error.message()
  }
}

///|
/// UNNEST over a STRUCT expands the struct's FIELDS into COLUMNS and does not change the row
/// count. Every value is oracle-checked on DuckDB 2.0.1, and both execution routes must agree.
test "unnest: a struct operand expands into columns, not rows" {
  let db = Database::new()
  let queries : Array[String] = [
    "select unnest({'a': 1, 'b': 2})",
    // A list-typed field is a leaf: the row count stays one.
     "select unnest({'a': 2.0, 'b': 'hello', 'c': [1, 2]})",
    // An alias on the item is ignored; DuckDB still names the columns after the fields.
     "select unnest({'a': 1, 'b': 2}) as x",
    // A plain sibling item repeats on every row, exactly as it does next to a list unnest.
     "select unnest({'a': 1, 'b': 2}), 7",
    // A struct expansion is not a row source: a list unnest in the same select list decides the
    // row count, and the fields repeat on each expanded row.
     "select unnest({'a': 1, 'b': 2}), unnest([10, 20])",
    // A NULL struct still yields ONE row of NULLs (the columns exist; their values are NULL).
     "select unnest(null::struct(a int, b int))",
  ]
  let expected : Array[String] = [
    "1 | 2", "2.0 | hello | [1, 2]", "1 | 2", "1 | 2 | 7", "1 | 2 | 10\n1 | 2 | 20",
    "NULL | NULL",
  ]
  for i = 0; i < queries.length(); i = i + 1 {
    let sql = queries[i]
    inspect(unnest_run(db, sql), content=expected[i])
    inspect(unnest_reference(db, sql), content=expected[i])
  }
  inspect(unnest_names(db, "select unnest({'a': 1, 'b': 2})"), content="a,b")
  inspect(
    unnest_reference_names(db, "select unnest({'a': 1, 'b': 2})"),
    content="a,b",
  )
  inspect(
    unnest_names(db, "select unnest({'a': 1, 'b': 2}) as x"),
    content="a,b",
  )
  inspect(
    unnest_reference_names(db, "select unnest({'a': 1, 'b': 2}) as x"),
    content="a,b",
  )
  inspect(
    unnest_names(db, "select unnest({'a': 2.0, 'b': 'hello', 'c': [1, 2]})"),
    content="a,b,c",
  )
}

///|
/// The corpus's own table: `CREATE TABLE tbl2 (data struct(str varchar, str_list varchar[]))`
/// and `SELECT UNNEST(data) FROM tbl2` is ONE row of `a`, `[sunny, vibrant, day]`, not one row
/// per list element.
test "unnest: a stored struct column expands per row without expanding its lists" {
  let db = Database::new()
  ignore(
    db.execute(
      "create table tbl2 (data struct(str varchar, str_list varchar[]))",
    ),
  )
  ignore(
    db.execute("insert into tbl2 values (('a', ['sunny', 'vibrant', 'day']))"),
  )
  let sql = "select unnest(data) from tbl2"
  inspect(unnest_run(db, sql), content="a | [sunny, vibrant, day]")
  inspect(unnest_reference(db, sql), content="a | [sunny, vibrant, day]")
  inspect(unnest_names(db, sql), content="str,str_list")
  inspect(unnest_reference_names(db, sql), content="str,str_list")
  // Two stored rows with the SAME struct expand independently; no zipping across rows.
  ignore(db.execute("insert into tbl2 values (('b', ['x']))"))
  inspect(unnest_run(db, sql), content="a | [sunny, vibrant, day]\nb | [x]")
  inspect(
    unnest_reference(db, sql),
    content="a | [sunny, vibrant, day]\nb | [x]",
  )
}

///|
/// `recursive := true` flattens nested STRUCTS to their leaf fields and `max_depth := k`
/// flattens k struct levels; the output names are the LEAF field names. A list field is still a
/// leaf even under `recursive := true`: a struct unnest never expands rows. Every value and
/// every name here is oracle-checked on DuckDB 2.0.1.
test "unnest: recursive struct flattening reaches the leaf fields" {
  let db = Database::new()
  let nested = "{'b': {'c': 42, 'd': 43}, 'c': {'e': 44, 'f': 45}}"
  let recursive = "select unnest(" + nested + ", recursive := true)"
  inspect(unnest_run(db, recursive), content="42 | 43 | 44 | 45")
  inspect(unnest_reference(db, recursive), content="42 | 43 | 44 | 45")
  inspect(unnest_names(db, recursive), content="c,d,e,f")
  inspect(unnest_reference_names(db, recursive), content="c,d,e,f")
  // One level stops at the two sub-structs, which stay struct-valued columns.
  let depth_one = "select unnest(" + nested + ", max_depth := 1)"
  inspect(
    unnest_run(db, depth_one),
    content="{'c': 42, 'd': 43} | {'e': 44, 'f': 45}",
  )
  inspect(
    unnest_reference(db, depth_one),
    content="{'c': 42, 'd': 43} | {'e': 44, 'f': 45}",
  )
  // Two levels reach the leaves; a deeper request is clamped by the static type.
  for
    sql in [
      "select unnest(" + nested + ", max_depth := 2)",
      "select unnest(" + nested + ", max_depth := 9999)",
    ] {
    inspect(unnest_run(db, sql), content="42 | 43 | 44 | 45")
    inspect(unnest_reference(db, sql), content="42 | 43 | 44 | 45")
  }
  // A list field is a leaf under `recursive := true`: the column keeps the list, no row appears.
  let list_field = "select unnest({'a': [1, 2], 'b': 3}, recursive := true)"
  inspect(unnest_run(db, list_field), content="[1, 2] | 3")
  inspect(unnest_reference(db, list_field), content="[1, 2] | 3")
  inspect(unnest_names(db, list_field), content="a,b")
  // Duplicate leaf names are kept as written (DuckDB answers two columns both named `a`).
  let duplicate = "select unnest({'x': {'a': 1}, 'y': {'a': 2}}, recursive := true)"
  inspect(unnest_run(db, duplicate), content="1 | 2")
  inspect(unnest_reference(db, duplicate), content="1 | 2")
  inspect(unnest_names(db, duplicate), content="a,a")
}

///|
/// The corpus's `nested_struct` table: recursive flattening plus the ORDER BY the test file
/// sorts by. The key reads a struct field that is not an output column, so it must sort the
/// INPUT rows (the expansion happens above the sort) and LIMIT applies afterwards.
test "unnest: recursive struct flattening with ORDER BY on a nested field" {
  let db = Database::new()
  ignore(
    db.execute(
      "create table nested_struct(cik bigint, entityName varchar, a struct(b struct(c int, d int), c struct(e int, f int)))",
    ),
  )
  ignore(
    db.execute(
      "insert into nested_struct values (42, 'entity', {'b': {'c': 42, 'd': 43}, 'c': {'e': 44, 'f': 45}}), (142, 'entity2', {'b': {'c': 142, 'd': 143}, 'c': {'e': 144, 'f': 145}})",
    ),
  )
  let plain = "select unnest(a, recursive := true) from nested_struct limit 1"
  inspect(unnest_run(db, plain), content="42 | 43 | 44 | 45")
  inspect(unnest_reference(db, plain), content="42 | 43 | 44 | 45")
  for
    (sql, expected) in [
      (
        "select unnest(a, recursive := true) from nested_struct order by a.b.c limit 1",
        "42 | 43 | 44 | 45",
      ),
      (
        "select unnest(a, recursive := true) from nested_struct order by a.b.c desc limit 1",
        "142 | 143 | 144 | 145",
      ),
    ] {
    // The plan path sorts the INPUT rows below the expansion, which is how DuckDB lets the key
    // name a struct field the output does not project. The AST-walking reference route binds
    // ORDER BY against the projected relation only (a limitation that predates this expansion
    // and is not specific to structs), so these two keys are checked on the plan path alone.
    inspect(unnest_run(db, sql), content=expected)
  }
}

///|
/// A struct unnest is a COLUMN expansion, so it is meaningful only as the root of a select item.
/// Anywhere else DuckDB raises a Binder error, and so does this engine: the corpus records
/// `statement error` for both shapes, and a `not_supported` refusal there would be a refusal
/// scored as a pass instead of a rejection.
test "unnest: a struct outside a select-list root is a binder rejection" {
  let db = Database::new()
  let nested = "select lower(unnest({'a': 'x'}))"
  inspect(unnest_run(db, nested), content="ERROR[binder]")
  inspect(unnest_reference(db, nested), content="ERROR[binder]")
  inspect(
    unnest_error_text(db, nested),
    content="binder: UNNEST() on a struct column can only be applied as the root element of a SELECT expression",
  )
  // The GROUP BY rejection the corpus records, with DuckDB's own message.
  for
    sql in [
      "select count(*) from range(1) group by unnest({'a': 1, 'b': 2})", "select count(*) from range(1) group by lower(unnest({'a': 'x'}))",
    ] {
    inspect(unnest_run(db, sql), content="ERROR[binder]")
    inspect(unnest_reference(db, sql), content="ERROR[binder]")
    inspect(
      unnest_error_text(db, sql),
      content="binder: UNNEST of struct cannot be used in GROUP BY clause",
    )
    inspect(
      unnest_reference_error_text(db, sql),
      content="binder: UNNEST of struct cannot be used in GROUP BY clause",
    )
  }
}
