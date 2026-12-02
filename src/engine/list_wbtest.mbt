///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared because that is the part of the error
/// contract the differential harness also compares.
fn list_run(db : Database, sql : String) -> String {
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
/// The list literal and rendering rules, checked against DuckDB 2.0.1.
test "list literals render like duckdb" {
  let db = Database::new()
  inspect(list_run(db, "select [1, 2, 3]"), content="[1, 2, 3]")
  inspect(list_run(db, "select [1, NULL, 3]"), content="[1, NULL, 3]")
  inspect(list_run(db, "select ['a', 'b']"), content="[a, b]")
  inspect(list_run(db, "select [true, false]"), content="[true, false]")
  inspect(list_run(db, "select [1.5, 2.5]"), content="[1.5, 2.5]")
  inspect(list_run(db, "select [[1, 2], [3]]"), content="[[1, 2], [3]]")
  inspect(list_run(db, "select []"), content="[]")
  inspect(list_run(db, "select [NULL]"), content="[NULL]")
  inspect(list_run(db, "select typeof([1, 2, 3])"), content="INTEGER[]")
  inspect(list_run(db, "select typeof([1.5])"), content="DECIMAL(2,1)[]")
  inspect(list_run(db, "select typeof([[1, 2], [3]])"), content="INTEGER[][]")
  inspect(list_run(db, "select typeof([])"), content="\"NULL\"[]")
  inspect(list_run(db, "select [1, 2]::INTEGER[]"), content="[1, 2]")
  inspect(
    list_run(db, "select [1.0::DOUBLE, 1e16, 1e-5]"),
    content="[1.0, 1e+16, 1e-05]",
  )
  inspect(list_run(db, "select [-0.0::DOUBLE]"), content="[-0.0]")
  inspect(list_run(db, "select [1e308, 5e-324]"), content="[1e+308, 5e-324]")
  inspect(
    list_run(db, "select [0.0001::DOUBLE, 0.00001::DOUBLE]"),
    content="[0.0001, 1e-05]",
  )
  inspect(
    list_run(db, "select [1.0000000000000002::DOUBLE]"),
    content="[1.0000000000000002]",
  )
}

///|
/// A LIST literal is not coerced: a mixture of non-NULL element types is refused by name.
test "list literals refuse mixed element types" {
  let db = Database::new()
  inspect(list_run(db, "select [1, 2.5]"), content="ERROR[not_supported]")
  inspect(list_run(db, "select [1, 'a']"), content="ERROR[not_supported]")
  inspect(list_run(db, "select [1, true]"), content="ERROR[not_supported]")
}

///|
/// Operators and casts that are not implemented are refused rather than approximated.
test "list operations are refused explicitly" {
  let db = Database::new()
  inspect(
    list_run(db, "select [1, 2] = [1, 2]"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select [1, 2] < [1, 3]"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select [1, 2]::VARCHAR"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select cast([1, 2] as bigint[])"),
    content="ERROR[not_supported]",
  )
}

///|
/// Typed storage: a list column survives insert, append, filter, order and slice.
test "list columns are stored and moved like other typed columns" {
  let db = Database::new()
  inspect(
    list_run(db, "create table lt (id integer, xs integer[])"),
    content="(no rows)",
  )
  inspect(
    list_run(db, "insert into lt values (1, [1, 2, 3])"),
    content="(no rows)",
  )
  inspect(list_run(db, "insert into lt values (2, NULL)"), content="(no rows)")
  inspect(
    list_run(db, "insert into lt values (3, []), (4, [NULL, 5])"),
    content="(no rows)",
  )
  inspect(
    list_run(db, "select id, xs from lt order by id"),
    content="1 | [1, 2, 3]\n2 | NULL\n3 | []\n4 | [NULL, 5]",
  )
  inspect(list_run(db, "select xs from lt where id = 1"), content="[1, 2, 3]")
  inspect(
    list_run(db, "select min(xs) from lt"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select xs from lt order by id desc limit 2"),
    content="[NULL, 5]\n[]",
  )
}
