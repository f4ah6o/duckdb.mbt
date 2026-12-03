///|
/// Render one ARRAY query's rows as canonical text, one row per line, or the error category.
///
/// An ARRAY's canonical form is its list display, which is DuckDB's, so this helper is also the
/// rendering assertion. Every expected string below was measured on the pinned 2.0.1 oracle.
fn array_test_render(output : QueryOutput) -> String {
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
fn array_test_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => array_test_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The fixed-size ARRAY type: typeof spelling, rendering, and the SIZE as part of the type.
test "array: type spelling and rendering" {
  let db = Database::new()
  inspect(
    array_test_run(db, "SELECT typeof(NULL::INT[3])"),
    content="INTEGER[3]",
  )
  // Nesting is spelled by suffixing: an array of arrays keeps both sizes, and a LIST inside or
  // outside an ARRAY is spelled with [].
  inspect(
    array_test_run(db, "SELECT typeof(NULL::INT[2][3])"),
    content="INTEGER[2][3]",
  )
  inspect(
    array_test_run(db, "SELECT typeof(NULL::INT[3][])"),
    content="INTEGER[3][]",
  )
  inspect(
    array_test_run(db, "SELECT typeof(NULL::INT[][3])"),
    content="INTEGER[][3]",
  )
  inspect(array_test_run(db, "SELECT [1,2,3]::INT[3]"), content="[1, 2, 3]")
  // An ARRAY renders exactly like a LIST, at every depth.
  inspect(
    array_test_run(db, "SELECT [[1,2],[3,4]]::INT[2][2]"),
    content="[[1, 2], [3, 4]]",
  )
  inspect(
    array_test_run(db, "SELECT [1,2,3]::INT[3]::VARCHAR"),
    content="[1, 2, 3]",
  )
  // The size is part of the type: 0 is the oracle's Binder error and a negative size a parse
  // error, never a silently clamped array.
  inspect(array_test_run(db, "SELECT NULL::INT[0]"), content="ERROR[binder]")
  inspect(array_test_run(db, "SELECT NULL::INT[-1]"), content="ERROR[parser]")
}

///|
/// Casts to and from ARRAY, with the size check that makes the type meaningful.
///
/// Measured on 2.0.1: a LIST of the wrong length is "Cannot cast list with length N to array
/// with length M", an ARRAY of another size is "Cannot cast array of size N to array of size M",
/// and both are Conversion errors. TRY_CAST turns a SIZE mismatch into NULL but confines an
/// ELEMENT failure to that element.
test "array: casts and TRY_CAST" {
  let db = Database::new()
  inspect(
    array_test_run(db, "SELECT [1,2]::INT[3]"),
    content="ERROR[conversion]",
  )
  inspect(
    array_test_run(db, "SELECT [1,2]::INT[2]::INT[3]"),
    content="ERROR[conversion]",
  )
  inspect(array_test_run(db, "SELECT '[1,2,3]'::INT[3]"), content="[1, 2, 3]")
  inspect(
    array_test_run(db, "SELECT '[1,2]'::INT[3]"),
    content="ERROR[conversion]",
  )
  inspect(
    array_test_run(db, "SELECT TRY_CAST('[1,X,3]' AS INT[3])"),
    content="[1, NULL, 3]",
  )
  inspect(
    array_test_run(db, "SELECT TRY_CAST('[1,2]' AS INT[3])"),
    content="NULL",
  )
  inspect(
    array_test_run(db, "SELECT TRY_CAST('[1,2,3]' AS INT[2])"),
    content="NULL",
  )
  // ARRAY to ARRAY keeps the size and converts the elements; ARRAY to LIST drops the size.
  inspect(
    array_test_run(db, "SELECT [1,2]::INT[2]::BIGINT[2]"),
    content="[1, 2]",
  )
  inspect(
    array_test_run(db, "SELECT typeof([1,2]::INT[2]::INT[])"),
    content="INTEGER[]",
  )
  // A NULL array of a declared type casts to a NULL array of any size without a value rule.
  inspect(array_test_run(db, "SELECT NULL::INT[3]::BIGINT[3]"), content="NULL")
}

///|
/// ARRAY as a VALUE: comparison, indexing, cardinality/length and UNNEST.
test "array: comparison, indexing and unnest" {
  let db = Database::new()
  // Two arrays compare element by element, and an ARRAY beside a LIST compares after the ARRAY
  // is cast to the LIST type (measured: [1,2]::INT[2] = [1,2] is true).
  inspect(
    array_test_run(db, "SELECT [1,2]::INT[2] = [1,2]::INT[2]"),
    content="true",
  )
  inspect(
    array_test_run(db, "SELECT [1,2]::INT[2] < [1,3]::INT[2]"),
    content="true",
  )
  inspect(array_test_run(db, "SELECT [1,2]::INT[2] = [1,2]"), content="true")
  // Indexing is 1-based like a LIST's, and a missing position is NULL.
  inspect(array_test_run(db, "SELECT ([1,2,3]::INT[3])[2]"), content="2")
  inspect(array_test_run(db, "SELECT ([1,2,3]::INT[3])[5]"), content="NULL")
  inspect(
    array_test_run(db, "SELECT cardinality([1,2,3]::INT[3])"),
    content="3",
  )
  inspect(array_test_run(db, "SELECT len([1,2,3]::INT[3])"), content="3")
  inspect(array_test_run(db, "SELECT UNNEST([1,2]::INT[2])"), content="1\n2")
}

///|
/// The list_value_arrays.test shape end to end: table columns of ARRAY type, inserts, the
/// list_value over ARRAY arguments (with numeric unification and its element cast), and the two
/// oracle errors that file pins.
test "array: table columns, INSERT and list_value" {
  let db = Database::new()
  inspect(
    array_test_run(
      db, "CREATE TABLE array_table (a INTEGER[3], b INTEGER[3], c INTEGER[3])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(
      db, "INSERT INTO array_table VALUES ([1, 2, 3], [4, 5, 6], [7, 8, 9])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(
      db, "INSERT INTO array_table VALUES ([10, 11, 12], NULL, [13, 14, 15])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(db, "SELECT list_value(a, b, c) FROM array_table"),
    content="[[1, 2, 3], [4, 5, 6], [7, 8, 9]]\n[[10, 11, 12], NULL, [13, 14, 15]]",
  )
  // A numeric mix unifies to the WIDER array element type and every element is CAST: the INTEGER
  // arrays inside a DOUBLE element type must print 1.0, not 1.
  inspect(
    array_test_run(
      db, "SELECT list_value([1, 2]::INTEGER[2], [1.5, 2.5]::DOUBLE[2])",
    ),
    content="[[1.0, 2.0], [1.5, 2.5]]",
  )
  inspect(
    array_test_run(
      db, "SELECT typeof(list_value([1, 2]::INTEGER[2], [1.5, 2.5]::DOUBLE[2]))",
    ),
    content="DOUBLE[2][]",
  )
  // A length mismatch between the ARRAY arguments is the oracle's Conversion error, and a
  // non-numeric element mismatch its Binder error.
  inspect(
    array_test_run(
      db, "SELECT list_value([1, 2]::INTEGER[2], [3, 4, 5]::INTEGER[3], [6]::INTEGER[1])",
    ),
    content="ERROR[conversion]",
  )
  inspect(
    array_test_run(
      db, "SELECT list_value([1, 2]::INTEGER[2], ['a', 'b']::VARCHAR[2])",
    ),
    content="ERROR[binder]",
  )
  // A nested ARRAY column round-trips through a list_value.
  inspect(
    array_test_run(
      db, "CREATE TABLE nested_array_table (a INTEGER[2][2], b INTEGER[2][2])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(
      db, "INSERT INTO nested_array_table VALUES ([[1, 2], [3, 4]], [NULL, [11, 12]])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(db, "SELECT list_value(a, b) FROM nested_array_table"),
    content="[[[1, 2], [3, 4]], [NULL, [11, 12]]]",
  )
}
