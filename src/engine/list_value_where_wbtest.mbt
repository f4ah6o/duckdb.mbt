///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// A local copy of the same helper the other engine whitebox tests use: comparing the error
/// CATEGORY is the part of the contract the differential harness also compares, and the
/// message is prose that may change.
fn list_value_where_run(db : Database, sql : String) -> String {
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
/// LIST_VALUE: every argument is one element, nested lists unify, and a mixed element type is
/// refused by name instead of being stored under a type the engine does not have.
///
/// Every expected line below is DuckDB 2.0.1's answer, recorded through @duckdb/node-api.
test "list_value: variadic LIST construction" {
  let db = Database::new()
  inspect(
    list_value_where_run(db, "select list_value([1, 7], [2], [3])"),
    content="[[1, 7], [2], [3]]",
  )
  inspect(
    list_value_where_run(db, "select list_value([1, 7], [2], [3], NULL)"),
    content="[[1, 7], [2], [3], NULL]",
  )
  // A NULL-typed list adopts the concrete element type of its siblings.
  inspect(
    list_value_where_run(db, "select list_value([1, 7], [NULL], [2], [3])"),
    content="[[1, 7], [NULL], [2], [3]]",
  )
  inspect(
    list_value_where_run(db, "select typeof(list_value([1, 7], [NULL]))"),
    content="INTEGER[][]",
  )
  inspect(list_value_where_run(db, "select list_value(1, 2)"), content="[1, 2]")
  inspect(
    list_value_where_run(db, "select typeof(list_value(1, 2))"),
    content="INTEGER[]",
  )
  // The empty call is a legal empty LIST, typed "NULL"[] exactly as DuckDB types it.
  inspect(list_value_where_run(db, "select list_value()"), content="[]")
  inspect(
    list_value_where_run(db, "select typeof(list_value())"),
    content="\"NULL\"[]",
  )
  inspect(
    list_value_where_run(db, "select list_value([], [], [])"),
    content="[[], [], []]",
  )
  // DuckDB coerces INTEGER and DECIMAL to a common type; this engine refuses the pair rather
  // than guessing an element type that would store 2.0 as 2.
  inspect(
    list_value_where_run(db, "select list_value(1, 2.0)"),
    content="ERROR[not_supported]",
  )
}

///|
/// LIST_VALUE over table columns, the shape the upstream list_value_nested_lists.test uses.
test "list_value: over table columns" {
  let db = Database::new()
  let _ = list_value_where_run(
    db, "create table test_table (c1 integer[], c2 integer[], c3 integer[])",
  )
  let _ = list_value_where_run(
    db, "insert into test_table values ([1, 1], [2, 2], [3])",
  )
  let _ = list_value_where_run(
    db, "insert into test_table values ([-1, -1, NULL], NULL, [-2, -2])",
  )
  inspect(
    list_value_where_run(db, "select list_value(c1, c2, c3) from test_table"),
    content="[[1, 1], [2, 2], [3]]\n[[-1, -1, NULL], NULL, [-2, -2]]",
  )
}

///|
/// LIST_WHERE(list, mask): the mask decides the length and the NULL rules, all oracle-checked
/// against DuckDB 2.0.1.
test "list_where: mask semantics" {
  let db = Database::new()
  inspect(
    list_value_where_run(
      db, "select list_where([0, 1, 2], [true, false, false])",
    ),
    content="[0]",
  )
  // A shorter mask truncates the list; a longer one extends it with NULL at a selected
  // position beyond the end.
  inspect(
    list_value_where_run(db, "select list_where([1, 2, 3], [true, false])"),
    content="[1]",
  )
  inspect(
    list_value_where_run(
      db, "select list_where([1, 2, 3], [true, false, true, true])",
    ),
    content="[1, 3, NULL]",
  )
  inspect(
    list_value_where_run(db, "select list_where([], [true])"),
    content="[NULL]",
  )
  inspect(list_value_where_run(db, "select list_where([], [])"), content="[]")
  inspect(
    list_value_where_run(
      db, "select list_where([true, false, NULL, true, true, NULL], [true, false, true, true, true, true])",
    ),
    content="[true, NULL, true, true, NULL]",
  )
  inspect(
    list_value_where_run(
      db, "select list_where(['aa', 'a', 'cd', NULL, '42'], [true, true, false, false, false])",
    ),
    content="[aa, a]",
  )
  inspect(
    list_value_where_run(
      db, "select list_where([[1], [1, 2], NULL, [NULL], [], [1, 2, 3]], [true, false, false, true, true, false])",
    ),
    content="[[1], [NULL], []]",
  )
  inspect(
    list_value_where_run(db, "select typeof(list_where([1, 2], [true, false]))"),
    content="INTEGER[]",
  )
  // A NULL list or mask answers NULL, and DuckDB types that answer as the NULL type.
  inspect(
    list_value_where_run(db, "select list_where([1, 2, 3], NULL)"),
    content="NULL",
  )
  inspect(
    list_value_where_run(db, "select list_where(NULL, [true])"),
    content="NULL",
  )
  // A NULL mask element is an invalid-input error, not a false selection.
  inspect(
    list_value_where_run(
      db, "select list_where([1, 2, 3], [true, NULL, false])",
    ),
    content="ERROR[invalid_input]",
  )
  // A VARCHAR mask has no overload; it is refused rather than coerced to BOOLEAN.
  inspect(
    list_value_where_run(db, "select list_where([1, 2], ['true', 'false'])"),
    content="ERROR[not_supported]",
  )
}

///|
/// list_where over fixed-size ARRAY arguments: an ARRAY is the LIST family's other spelling,
/// so the result is a LIST of the element type (measured on 2.0.1: the corpus step
/// `list_where([1,2,3]::INT[3], [true,false,true]::BOOLEAN[3])` is [1, 3] and its typeof is
/// INTEGER[]).
test "list_where: ARRAY arguments" {
  let db = Database::new()
  inspect(
    list_value_where_run(
      db, "select list_where([1, 2, 3]::INT[3], [true, false, true]::BOOLEAN[3])",
    ),
    content="[1, 3]",
  )
  inspect(
    list_value_where_run(
      db, "select typeof(list_where([1, 2, 3]::INT[3], [true, false, true]::BOOLEAN[3]))",
    ),
    content="INTEGER[]",
  )
  // The mask's length still decides the answer, and a mask position past the array's end
  // contributes NULL (measured on 2.0.1: ARRAY_VALUE('1', NULL) with a length-3 mask is
  // [1, NULL, NULL]).
  inspect(
    list_value_where_run(
      db, "select LIST_WHERE(ARRAY_VALUE('1', NULL), [TRUE, TRUE, TRUE])",
    ),
    content="[1, NULL, NULL]",
  )
  inspect(
    list_value_where_run(
      db, "select LIST_WHERE(ARRAY_VALUE('1', NULL), [TRUE, TRUE, FALSE])",
    ),
    content="[1, NULL]",
  )
}

///|
/// LIST_VALUE's template deduction over STRUCTs: the fields unify pairwise and a NULL-typed
/// field adopts the concrete type (measured on 2.0.1: the corpus step's result is
/// STRUCT(a INTEGER, b VARCHAR)[]). A same-named incompatible field pair is the oracle's
/// Binder error, and an untyped top-level string stays a by-name refusal.
test "list_value: struct unification" {
  let db = Database::new()
  inspect(
    list_value_where_run(
      db, "select list_value({'a': 1, 'b': 'a'}, {'a': 2, 'b': 'b'}, {'a': NULL, 'b': 'c'})",
    ),
    content="[{'a': 1, 'b': a}, {'a': 2, 'b': b}, {'a': NULL, 'b': c}]",
  )
  inspect(
    list_value_where_run(
      db, "select typeof(list_value({'a': 1, 'b': 'a'}, {'a': NULL, 'b': 'c'}))",
    ),
    content="STRUCT(a INTEGER, b VARCHAR)[]",
  )
  inspect(
    list_value_where_run(db, "select list_value({'a': 1}, {'a': 'x'})"),
    content="ERROR[binder]",
  )
  // A LIST pair is typed on both sides, so its incompatible inner pair is the oracle's Binder
  // error (the corpus's `LIST_VALUE([1, 1], ['a', 'a'], [ROW(2, 2), ROW(3, 3)])` step).
  inspect(
    list_value_where_run(db, "select list_value([1, 1], ['a', 'a'])"),
    content="ERROR[binder]",
  )
  // A TOP-LEVEL string literal may be untyped in DuckDB; without that distinction the pair is
  // a by-name refusal rather than a Binder error the oracle would not raise.
  inspect(
    list_value_where_run(db, "select list_value('1', 2)"),
    content="ERROR[not_supported]",
  )
}
