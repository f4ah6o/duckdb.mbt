///|
/// `array_length(x[, dim])` over a LIST and over the fixed-size ARRAY type.
///
/// Every expected value, result type and error category below was measured on the pinned
/// DuckDB 2.0.1 oracle. `array_test_run` (array_type_wbtest.mbt) renders canonical cells one row
/// per line, or `ERROR[<category>]`.
test "array_length: a LIST measures dimension 1 and nothing else" {
  let db = Database::new()
  inspect(array_test_run(db, "SELECT array_length([1, 2, 3], 1)"), content="3")
  // The dimension is optional and defaults to 1.
  inspect(array_test_run(db, "SELECT array_length([1, 2, 3])"), content="3")
  // ARRAY[...] is DuckDB's second spelling of a list literal, so it takes the LIST rule.
  inspect(
    array_test_run(db, "SELECT array_length(ARRAY[1, 2, 3], 1)"),
    content="3",
  )
  inspect(
    array_test_run(db, "SELECT array_length(ARRAY[1, 2, 3])"),
    content="3",
  )
  // An empty list has length 0 rather than being NULL.
  inspect(array_test_run(db, "SELECT array_length([])"), content="0")
  inspect(
    array_test_run(db, "SELECT array_length([]::INTEGER[], 1)"),
    content="0",
  )
  // Dimension 1 of a list of lists is the OUTER length; the inner lengths are not reachable.
  inspect(
    array_test_run(db, "SELECT array_length([[1, 2], [3, 4], [5, 6]], 1)"),
    content="3",
  )
  // dim NULL answers NULL, and so does a NULL list -- before the dimension is looked at.
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3], NULL)"),
    content="NULL",
  )
  inspect(array_test_run(db, "SELECT array_length([], NULL)"), content="NULL")
  inspect(array_test_run(db, "SELECT array_length(NULL)"), content="NULL")
  inspect(array_test_run(db, "SELECT array_length(NULL, 1)"), content="NULL")
  inspect(array_test_run(db, "SELECT array_length(NULL, 0)"), content="NULL")
  // The result type is BIGINT in both forms.
  inspect(
    array_test_run(db, "SELECT typeof(array_length([1, 2, 3], 1))"),
    content="BIGINT",
  )
  inspect(
    array_test_run(db, "SELECT typeof(array_length([1, 2, 3]))"),
    content="BIGINT",
  )
}

///|
/// A fixed-size ARRAY answers the sizes its TYPE declares, dimension 1 being the outermost.
test "array_length: a fixed-size ARRAY reads its type's sizes" {
  let db = Database::new()
  // INTEGER[2][3] is three arrays of two integers: dimension 1 is 3, dimension 2 is 2.
  inspect(
    array_test_run(
      db, "SELECT array_length([[1, 2], [3, 4], [5, 6]]::INTEGER[2][3], 1)",
    ),
    content="3",
  )
  inspect(
    array_test_run(
      db, "SELECT array_length([[1, 2], [3, 4], [5, 6]]::INTEGER[2][3], 2)",
    ),
    content="2",
  )
  // The one-argument form still names dimension 1.
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3]::INTEGER[3])"),
    content="3",
  )
  inspect(
    array_test_run(db, "SELECT array_length([9, 8]::INTEGER[2], 1)"),
    content="2",
  )
  // Three nested sizes: dimension 3 is the innermost declared size.
  inspect(
    array_test_run(
      db, "SELECT array_length([[[1], [2]], [[3], [4]]]::INTEGER[1][2][2], 1), array_length([[[1], [2]], [[3], [4]]]::INTEGER[1][2][2], 2), array_length([[[1], [2]], [[3], [4]]]::INTEGER[1][2][2], 3)",
    ),
    content="2 | 2 | 1",
  )
  // A LIST inside an ARRAY contributes no ARRAY dimension: INTEGER[][2] has a maximum of 1.
  inspect(
    array_test_run(db, "SELECT array_length([[1, 2], [3]]::INTEGER[][2], 1)"),
    content="2",
  )
  // A NULL array answers NULL before the range check, so an out-of-range dimension is still NULL.
  inspect(
    array_test_run(db, "SELECT array_length(NULL::INTEGER[2][3], 3)"),
    content="NULL",
  )
  inspect(
    array_test_run(db, "SELECT array_length(NULL::INTEGER[3], 2)"),
    content="NULL",
  )
}

///|
/// An ARRAY column answers from the COLUMN's declared sizes per row, and a NULL array is NULL.
test "array_length: an ARRAY column reads its declared sizes" {
  let db = Database::new()
  inspect(
    array_test_run(db, "CREATE TABLE array_len_cols (a INTEGER[2][3])"),
    content="(no rows)",
  )
  inspect(
    array_test_run(
      db, "INSERT INTO array_len_cols VALUES ([[1, 2], [3, 4], [5, 6]])",
    ),
    content="(no rows)",
  )
  inspect(
    array_test_run(db, "INSERT INTO array_len_cols VALUES (NULL)"),
    content="(no rows)",
  )
  inspect(
    array_test_run(
      db, "SELECT array_length(a, 1), array_length(a, 2) FROM array_len_cols",
    ),
    content="3 | 2\nNULL | NULL",
  )
  inspect(
    array_test_run(db, "SELECT array_length(a, 3) FROM array_len_cols"),
    content="ERROR[invalid_input]",
  )
}

///|
/// The refusals: what DuckDB rejects, and which of them DuckDB itself has not implemented.
test "array_length: refusals and their categories" {
  let db = Database::new()
  // A dimension outside 1..(the ARRAY's nesting) is an out-of-range rejection. The message is
  // DuckDB's own, with the bound it names.
  inspect(
    array_test_run(
      db, "SELECT array_length([[1, 2], [3, 4], [5, 6]]::INTEGER[2][3], 3)",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(
      db, "SELECT array_length([[1, 2], [3, 4], [5, 6]]::INTEGER[2][3], 0)",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3]::INTEGER[3], 2)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3]::INTEGER[3], -1)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([[1, 2], [3]]::INTEGER[][2], 2)"),
    content="ERROR[invalid_input]",
  )
  match
    db.execute(
      "SELECT array_length([[1, 2], [3, 4], [5, 6]]::INTEGER[2][3], 3)",
    ) {
    Err(error) =>
      inspect(
        error.message(),
        content="array_length dimension '3' out of range (min: '1', max: '2')",
      )
    Ok(_) => fail("an out-of-range array_length dimension was not rejected")
  }
  // For a LIST every dimension but 1 is DuckDB's own not-implemented error, so there is no
  // inner-length value to answer -- not even for a rectangular list, and not a ragged list's
  // first inner length. The engine reproduces that rejection (Invalid Input) instead of
  // refusing the statement as an unimplemented feature, so a `statement error` step scores it.
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3], 2)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3], 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2, 3], -1)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([[1, 2], [3]], 2)"),
    content="ERROR[invalid_input]",
  )
  // A non-list argument is a Binder error, and so is a dimension that is not an integer.
  inspect(
    array_test_run(db, "SELECT array_length(42, 1)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length('hello', 1)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length(MAP {1: 2}, 1)"),
    content="ERROR[binder]",
  )
  inspect(array_test_run(db, "SELECT array_length()"), content="ERROR[binder]")
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], 1, 2)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], 1.5)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], true)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], 1::UBIGINT)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], 1::HUGEINT)"),
    content="ERROR[binder]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], NULL::VARCHAR)"),
    content="ERROR[binder]",
  )
  // A VARIANT argument is refused by name: DuckDB answers NULL only for a constant NULL
  // variant (its binder folds the call) and errors for any variant value.
  inspect(
    array_test_run(db, "SELECT array_length('x'::VARIANT, 1)"),
    content="ERROR[binder]",
  )
  // A string LITERAL dimension is DuckDB's implicit cast, so its text is parsed as an integer.
  inspect(array_test_run(db, "SELECT array_length([1, 2], '1')"), content="2")
  inspect(array_test_run(db, "SELECT array_length([1, 2], ' 1')"), content="2")
  inspect(array_test_run(db, "SELECT array_length([1, 2], '+1')"), content="2")
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], '2')"),
    content="ERROR[invalid_input]",
  )
  inspect(
    array_test_run(db, "SELECT array_length([1, 2], 'x')"),
    content="ERROR[conversion]",
  )
  // An untyped NULL list is NULL even with an unparsable string dimension: DuckDB folds the
  // call before the cast runs (measured).
  inspect(array_test_run(db, "SELECT array_length(NULL, 'x')"), content="NULL")
  // A TYPED constant NULL list is refused where DuckDB's constant folder answers NULL: this
  // engine folds nothing at bind time, and answering NULL for the column form (which the oracle
  // rejects with the conversion error above) would be a plausible wrong value.
  inspect(
    array_test_run(db, "SELECT array_length(NULL::INTEGER[], 'x')"),
    content="ERROR[conversion]",
  )
}

///|
/// `len` and `length` are the same LIST function; `list_length` does not exist in 2.0.1.
test "array_length: len is length's alias and list_length does not exist" {
  let db = Database::new()
  inspect(
    array_test_run(
      db, "SELECT len([1, 2, 3]), length([1, 2, 3]), array_length([1, 2, 3])",
    ),
    content="3 | 3 | 3",
  )
  inspect(
    array_test_run(
      db, "SELECT len([1, 2]::INTEGER[2]), length([1, 2]::INTEGER[2])",
    ),
    content="2 | 2",
  )
  // A NULL list is legal: measured on 2.0.1, len(NULL), length(NULL) and array_length(NULL) are
  // all NULL and all typed BIGINT.
  inspect(
    array_test_run(db, "SELECT len(NULL), length(NULL), array_length(NULL)"),
    content="NULL | NULL | NULL",
  )
  inspect(array_test_run(db, "SELECT typeof(len(NULL))"), content="BIGINT")
  // list_length is not a DuckDB 2.0.1 function: measured there, `SELECT
  // list_length([1, 2, 3])` is the Catalog error "Scalar Function with name list_length does
  // not exist". The engine reports the same category instead of refusing a capability it would
  // never implement.
  inspect(
    array_test_run(db, "SELECT list_length([1, 2, 3])"),
    content="ERROR[catalog]",
  )
}
