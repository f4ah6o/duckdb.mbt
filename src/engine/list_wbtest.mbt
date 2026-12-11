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
/// A LIST literal coerces the pairs DuckDB's implicit-cast rule resolves: two DECIMALs take the
/// common width/scale (a scale reduction rounds, because the decimal CAST implements DuckDB's
/// half-away-from-zero rule), INTEGER beside DECIMAL becomes DECIMAL, and two
/// STRUCTs unify field by field with NULL absorbing. A pair with no rule is still refused.
test "list literals refuse mixed element types" {
  let db = Database::new()
  inspect(list_run(db, "select [1, 2.5]"), content="[1.0, 2.5]")
  inspect(list_run(db, "select typeof([1, 2.5])"), content="DECIMAL(11,1)[]")
  inspect(list_run(db, "select [1.33, 10.0]"), content="[1.33, 10.00]")
  inspect(list_run(db, "select typeof([1.33, 10.0])"), content="DECIMAL(4,2)[]")
  inspect(
    list_run(db, "select [{'a': 12, 'b': 3}, NULL, {'a': NULL, 'b': NULL}]"),
    content="[{'a': 12, 'b': 3}, NULL, {'a': NULL, 'b': NULL}]",
  )
  inspect(
    list_run(
      db, "select typeof([{'a': 12, 'b': 3}, NULL, {'a': NULL, 'b': NULL}])",
    ),
    content="STRUCT(a INTEGER, b INTEGER)[]",
  )
  // A scale reduction in the common decimal type ROUNDS (the cast implements DuckDB's
  // half-away-from-zero rule); the width reduction to 38 leaves scale 3.
  inspect(
    list_run(
      db, "select [99999999999999999999999999999999999.9, 9.99999999999999999999999999999999999]",
    ),
    content="[99999999999999999999999999999999999.900, 10.000]",
  )
  inspect(
    list_run(
      db, "select typeof([99999999999999999999999999999999999.9, 9.99999999999999999999999999999999999])",
    ),
    content="DECIMAL(38,3)[]",
  )
  // A string LITERAL adopts the other elements' type; a value that cannot be converted is the
  // cast's own Conversion error (measured on 2.0.1: `[1, 'a']` is "Could not convert string
  // 'a' to INT32"), not a mixed-list refusal.
  inspect(list_run(db, "select [1, 'a']"), content="ERROR[conversion]")
  // A string literal that CAN be converted adopts the other elements' type instead of forcing
  // VARCHAR (measured on 2.0.1: [1, '2', 3] is INTEGER[] and its value is [1, 2, 3]).
  inspect(list_run(db, "select typeof([1, '2', 3])"), content="INTEGER[]")
  inspect(list_run(db, "select [1, '2', 3]"), content="[1, 2, 3]")
  inspect(list_run(db, "select typeof(['1', NULL])"), content="VARCHAR[]")
  // A BOOLEAN element beside an integer takes the integer type and is cast: DuckDB's implicit
  // BOOLEAN-to-INTEGER cast makes [1, true] INTEGER[] [1, 1] (measured on 2.0.1).
  inspect(list_run(db, "select typeof([1, true])"), content="INTEGER[]")
  inspect(list_run(db, "select [1, true]"), content="[1, 1]")
  // DuckDB casts the string literal to the BOOLEAN element type and fails on the conversion.
  inspect(list_run(db, "select [true, 'a']"), content="ERROR[conversion]")
}

///|
/// List comparison is exact, and the shapes it cannot decide are still refused rather than
/// approximated. Every expected value below is the 2.0.1 oracle's answer.
test "list comparison is exact and the undecidable shapes stay refused" {
  let db = Database::new()
  // Lexicographic with NULL-elements-equal-NULL-elements, the same nested rule STRUCT uses.
  inspect(list_run(db, "select [1, 2] = [1, 2]"), content="true")
  inspect(list_run(db, "select [1, 2] < [1, 3]"), content="true")
  inspect(list_run(db, "select [NULL] = [NULL]"), content="true")
  inspect(list_run(db, "select [1] < [NULL]"), content="true")
  // A LIST beside a non-LIST is a binder error in DuckDB (its cast to LIST is unimplemented).
  inspect(list_run(db, "select 1 = [1]"), content="ERROR[binder]")
  // Two lists whose ELEMENT types differ compare as TEXT for equality (DuckDB: [1] = ['a'] is
  // false and [1] = ['01'] is false, so neither side is converted to a number) and are DuckDB's
  // own Binder rejection for ordering.
  inspect(list_run(db, "select [1] = ['a']"), content="false")
  inspect(list_run(db, "select [1] < ['a']"), content="ERROR[binder]")
  // A list-to-VARCHAR cast is the renderer's text (the oracle's answer). A cast that would
  // need a real field rule -- LIST to STRUCT -- is still refused by name.
  inspect(list_run(db, "select [1, 2]::VARCHAR"), content="[1, 2]")
  inspect(
    list_run(db, "select cast([1, 2] as struct(a int))"),
    content="ERROR[not_supported]",
  )
  // A LIST-to-LIST cast is implemented element-wise (see the next test), so this one is the
  // oracle's answer rather than a refusal.
  inspect(list_run(db, "select cast([1, 2] as bigint[])"), content="[1, 2]")
}

///|
/// A LIST-to-LIST cast converts every element through the scalar cast, which is DuckDB's rule.
/// Pinned against the 2.0.1 oracle.
test "list casts convert elements like duckdb" {
  let db = Database::new()
  inspect(list_run(db, "select cast([1, 2] as bigint[])"), content="[1, 2]")
  inspect(list_run(db, "select [1, 2]::DOUBLE[]"), content="[1.0, 2.0]")
  inspect(
    list_run(db, "select cast(['1', '2'] as integer[])"),
    content="[1, 2]",
  )
  // The element rule decides the answer: a cast DuckDB rejects is still refused.
  inspect(
    list_run(db, "select cast(['x'] as integer[])"),
    content="ERROR[conversion]",
  )
  // list_concat takes the common element type: FLOAT[] against DOUBLE[] is DOUBLE[].
  inspect(
    list_run(
      db, "select list_concat([1.000000, 2.000000]::float[], [3.000000, 4.000000]::double[])",
    ),
    content="[1.0, 2.0, 3.0, 4.0]",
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
  // MIN/MAX over a LIST is the lexicographic order, so they answer now that list comparison is
  // implemented: the empty list is the smallest and [NULL, 5] the largest, as in 2.0.1.
  inspect(
    list_run(db, "select min(xs), max(xs) from lt"),
    content="[] | [NULL, 5]",
  )
  inspect(
    list_run(db, "select xs from lt order by id desc limit 2"),
    content="[NULL, 5]\n[]",
  )
}

///|
/// `list_concat`/`array_cat` and `list_append`/`list_prepend` (and their ARRAY_* aliases),
/// pinned against the DuckDB 2.0.1 node-api oracle.
///
/// The two families have DIFFERENT NULL rules and the oracle is the authority for both:
/// list_concat ignores a NULL argument (it contributes no elements), while list_append treats
/// a NULL list as empty and appends a NULL element as NULL. ARRAY_PUSH_FRONT also takes its
/// arguments in the list-first order, unlike list_prepend.
test "list concat and append match DuckDB 2.0.1" {
  let db = Database::new()
  // list_concat: NULL arguments contribute nothing, and the element type is one common type.
  inspect(
    list_run(db, "select list_concat([1, 2], [3, 4])"),
    content="[1, 2, 3, 4]",
  )
  inspect(
    list_run(db, "select array_cat([1, 2], [3, 4])"),
    content="[1, 2, 3, 4]",
  )
  inspect(list_run(db, "select list_concat(NULL, [3, 4])"), content="[3, 4]")
  inspect(list_run(db, "select list_concat([1, 2], NULL)"), content="[1, 2]")
  inspect(
    list_run(db, "select list_concat([1, 2], [3, 4], NULL)"),
    content="[1, 2, 3, 4]",
  )
  inspect(list_run(db, "select list_concat(NULL, NULL)"), content="NULL")
  inspect(list_run(db, "select list_concat([], [])"), content="[]")
  inspect(list_run(db, "select list_concat([], [3, 4])"), content="[3, 4]")
  inspect(
    list_run(db, "select list_concat([1, 2], [3, 4], [5, 6])"),
    content="[1, 2, 3, 4, 5, 6]",
  )
  inspect(list_run(db, "select list_concat([1, 2])"), content="[1, 2]")
  // DuckDB's zero-argument call resolves to the empty VARCHAR, not an empty LIST.
  inspect(list_run(db, "select list_concat()"), content="")
  inspect(
    list_run(db, "select typeof(list_concat([], []))"),
    content="\"NULL\"[]",
  )
  inspect(
    list_run(db, "select list_concat([NULL], [NULL])"),
    content="[NULL, NULL]",
  )
  inspect(
    list_run(db, "select list_concat([1, 2], [NULL])"),
    content="[1, 2, NULL]",
  )
  inspect(
    list_run(db, "select list_concat([[1, 2]], [[3, 4]])"),
    content="[[1, 2], [3, 4]]",
  )
  // A non-LIST argument has no overload; DuckDB rejects it at bind time.
  inspect(
    list_run(db, "select list_concat([1, 2], 3)"),
    content="ERROR[binder]",
  )
  inspect(
    list_run(db, "select list_concat([1, 2], 'x')"),
    content="ERROR[binder]",
  )
  // list_append appends one ELEMENT; a NULL list is empty and a NULL element is stored.
  inspect(list_run(db, "select list_append([1, 2], 3)"), content="[1, 2, 3]")
  inspect(
    list_run(db, "select list_append([1, 2], NULL)"),
    content="[1, 2, NULL]",
  )
  inspect(list_run(db, "select list_append(NULL, 3)"), content="[3]")
  inspect(list_run(db, "select list_append(NULL, NULL)"), content="[NULL]")
  inspect(list_run(db, "select list_append([], 3)"), content="[3]")
  // Appending a LIST is a concatenation DuckDB refuses without an explicit cast.
  inspect(
    list_run(db, "select list_append([1, 2], [3, 4])"),
    content="ERROR[binder]",
  )
  // list_prepend takes the element first; array_push_front takes the LIST first.
  inspect(list_run(db, "select list_prepend(1, [2, 3])"), content="[1, 2, 3]")
  inspect(
    list_run(db, "select list_prepend(NULL, [2, 3])"),
    content="[NULL, 2, 3]",
  )
  inspect(list_run(db, "select list_prepend(1, NULL)"), content="[1]")
  inspect(list_run(db, "select array_prepend(1, [2, 3])"), content="[1, 2, 3]")
  inspect(
    list_run(db, "select array_push_back([1, 2], 3)"),
    content="[1, 2, 3]",
  )
  inspect(list_run(db, "select array_push_back(NULL, 3)"), content="[3]")
  inspect(
    list_run(db, "select array_push_front([2, 3], 1)"),
    content="[1, 2, 3]",
  )
  inspect(list_run(db, "select array_push_front(NULL, 1)"), content="[1]")
}

///|
/// A LIST literal mixing DOUBLE with a DECIMAL coerces to DOUBLE, which is the numeric
/// promotion `CASE` already uses (`is_case_double_operand`).
///
/// Measured on the local CLI (v2.0.0; the corpus's mode_rewrite.test step is judged by the
/// pinned 2.0.1 recording): `['nan'::DOUBLE, ..., 1.0, 1.0]` is DOUBLE[] and renders
/// `[nan, nan, nan, 1.0, 1.0]`, the order of the two types does not matter, and `[1::HUGEINT,
/// 2.5::DOUBLE]` is DOUBLE[] too. A DECIMAL/FLOAT pair WITHOUT a DOUBLE is a different question
/// (DuckDB answers FLOAT[]) and stays refused by name.
test "list literal: DOUBLE absorbs a DECIMAL element" {
  let db = Database::new()
  inspect(
    list_run(
      db, "select typeof(['nan'::DOUBLE, 'nan'::DOUBLE, 'nan'::DOUBLE, 1.0, 1.0])",
    ),
    content="DOUBLE[]",
  )
  inspect(
    list_run(
      db, "select ['nan'::DOUBLE, 'nan'::DOUBLE, 'nan'::DOUBLE, 1.0, 1.0]",
    ),
    content="[nan, nan, nan, 1.0, 1.0]",
  )
  // Symmetric in the pair, and true for the other numeric widths beside DOUBLE.
  inspect(
    list_run(db, "select typeof([1.0, 'nan'::DOUBLE])"),
    content="DOUBLE[]",
  )
  inspect(
    list_run(db, "select typeof([1::BIGINT, 2.5::DOUBLE])"),
    content="DOUBLE[]",
  )
  inspect(
    list_run(db, "select typeof([1::HUGEINT, 2.5::DOUBLE])"),
    content="DOUBLE[]",
  )
  // The DECIMAL element is CAST to the common type, so the value is 1.0 as a DOUBLE.
  inspect(
    list_run(db, "select [1::DOUBLE, 2.5::DECIMAL(2,1)]"),
    content="[1.0, 2.5]",
  )
  // No DOUBLE in the pair: still refused by name.
  inspect(
    list_run(db, "select typeof([1.5::FLOAT, 1.0])"),
    content="ERROR[not_supported]",
  )
}
