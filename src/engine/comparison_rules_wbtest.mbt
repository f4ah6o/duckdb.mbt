///|
/// Render a result as one line per row of cells joined by " | ".
fn cmp_rule_render(output : QueryOutput) -> String {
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
/// Run one statement and render it, or its error CATEGORY.
///
/// The category rather than the message is compared because the category is the part of the
/// error contract the differential harness compares too.
fn cmp_rule_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => cmp_rule_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// A DATE, a TIMESTAMP and a TIMESTAMP_NS beside each other are compared after a cast to the
/// FINER resolution, which is DuckDB's common type for the family.
///
/// Every expectation here was measured on libduckdb 2.0.1, never produced by this engine. The
/// three pairs are chosen so that the DIRECTION of the cast is observable: narrowing a
/// TIMESTAMP to a DATE would make `DATE '2000-01-02' = TIMESTAMP '2000-01-02 12:00:00'` true,
/// and it is false in the oracle.
test "comparison: DATE and TIMESTAMP compare at the finer resolution" {
  let db = Database::new()
  let pairs : Array[(String, String)] = [
    // A cast to DATE would drop the time of day and answer true; the oracle answers false.
    ("DATE '2000-01-02' = TIMESTAMP '2000-01-02 12:00:00'", "false"),
    // A cast to DATE would make the two equal; the oracle keeps the microsecond.
    ("DATE '2000-01-01' < TIMESTAMP '2000-01-01 00:00:00.000001'", "true"),
    ("DATE '2000-01-01' = TIMESTAMP_S '2000-01-01 00:00:00'", "true"),
    (
      "TIMESTAMP '2000-01-01' < TIMESTAMP_NS '2000-01-01 00:00:00.000000001'", "true",
    ),
    (
      "TIMESTAMP_S '2000-01-01' < TIMESTAMP_MS '2000-01-01 00:00:00.001'", "true",
    ),
    // The quoted-function spelling obeys the same rule.
    (
      "\"=\"(DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00'), \">=\"(DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00')",
      "true | true",
    ),
    ("\"<=\"(DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:01')", "true"),
    // IS [NOT] DISTINCT FROM casts the same way.
    (
      "\"IS DISTINCT FROM\"(DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00')",
      "false",
    ),
  ]
  for entry in pairs {
    let (sql, expected) = entry
    inspect(cmp_rule_run(db, "SELECT " + sql), content=expected)
  }
}

///|
/// A temporal pair OUTSIDE the measured family keeps a named refusal (quoted function) or the
/// Binder rejection DuckDB reports for it (infix operator).
///
/// Measured on 2.0.1: `TIME '01:00:00' < DATE '2000-01-01'` is
/// "Binder Error: Cannot compare values of type TIME and type DATE - an explicit cast is
/// required", so the infix spelling is a Binder error here too. The quoted-function spelling
/// must not become a Binder error, because a pair the oracle ANSWERS would then be a mismatch
/// instead of a named gap -- so it stays `not_supported`, and both categories are pinned.
test "comparison: a temporal pair outside the family is refused by name" {
  let db = Database::new()
  inspect(
    cmp_rule_run(db, "SELECT TIME '01:00:00' < DATE '2000-01-01'"),
    content="ERROR[binder]",
  )
  inspect(
    cmp_rule_run(
      db, "SELECT DATE '2000-01-01' < TIMESTAMPTZ '2000-01-01 00:00:00+00'",
    ),
    content="ERROR[binder]",
  )
  inspect(
    cmp_rule_run(db, "SELECT \"<\"(TIME '01:00:00', DATE '2000-01-01')"),
    content="ERROR[not_supported]",
  )
  inspect(
    cmp_rule_run(
      db, "SELECT \"<\"(DATE '2000-01-01', TIMESTAMPTZ '2000-01-01 00:00:00+00')",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// Two structs of DIFFERENT shape compare after a cast to the union of their fields.
///
/// Measured on 2.0.1. The compared order is the LEFT operand's field order followed by the names
/// only the right operand has, a field only one side has becomes NULL, and a NULL field sorts
/// AFTER every non-NULL value -- which is why `{a:1,b:2}` is LESS than `{a:1}`: `b` is 2 on the
/// left and NULL on the right. A positional rule over the shorter struct would answer false.
test "comparison: structs of different shape compare by field name" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("\"=\"({a:1,b:2}, {a:1})", "false"),
    ("\"<\"({a:1,b:2}, {a:1})", "true"),
    ("\">\"({a:1,b:2}, {a:1})", "false"),
    // The first compared field decides: `a` is the left operand's first field here.
    ("\"<\"({a:0,b:9}, {b:5,a:1})", "true"),
    ("\"<\"({a:9,b:0}, {b:5,a:1})", "false"),
    // A field only the left has is compared as NULL, so 1 < NULL holds.
    ("\"<\"({a:1}, {b:0})", "true"),
    // Different names, same first field: the tie is broken by the next compared field.
    ("\"=\"({a:1,b:2}, {a:1,c:1})", "false"),
    ("\"<\"({a:1,b:2}, {a:1,c:1})", "true"),
    // A written NULL equals the missing field.
    ("\"=\"({a:1}, {a:1,b:NULL})", "true"),
    // The infix spelling obeys the same rule.
    ("({a:1,b:2} < {a:1})", "true"),
    // IS [NOT] DISTINCT FROM casts the same way.
    ("\"IS DISTINCT FROM\"({a:1,b:2}, {a:1})", "true"),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(cmp_rule_run(db, "SELECT " + sql), content=expected)
  }
}

///|
/// A struct pair whose name-matched fields have DIFFERENT types keeps its named refusal: DuckDB
/// widens those fields (numeric promotion, VARCHAR absorption) and each of those rules would
/// need its own measurement before this engine could assert it.
test "comparison: struct fields with different types stay refused" {
  let db = Database::new()
  inspect(
    cmp_rule_run(db, "SELECT \"<\"({a:1}, {a:'x'})"),
    content="ERROR[not_supported]",
  )
  inspect(
    cmp_rule_run(db, "SELECT \"=\"({a:1}, {a:1.5})"),
    content="ERROR[not_supported]",
  )
}

///|
/// Two LISTs with different element types compare as TEXT under EQUALITY, and an ORDER comparison
/// of such a pair is DuckDB's Binder rejection.
///
/// Measured on 2.0.1: `"="(['a'], [1])` is false (a numeric comparison would raise a conversion
/// error instead of answering), `"="([1], ['1'])` is true and `"="([1], ['01'])` is FALSE -- the
/// last one is what proves the lists are compared as text rather than as numbers.
test "comparison: list pairs with different element types compare as text" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("\"=\"(['a'], [1])", "false"),
    ("\"!=\"(['a'], [1])", "true"),
    ("\"=\"([1], ['1'])", "true"),
    ("\"=\"([1], ['01'])", "false"),
    ("\"IS NOT DISTINCT FROM\"([1], ['1'])", "true"),
    ("\"IS DISTINCT FROM\"([1], ['1'])", "false"),
    // An ARRAY beside a LIST is DuckDB's ordinary list comparison (the ARRAY is cast to a LIST).
    ("\"=\"([1,2]::INT[2], [1,2])", "true"),
    // Two different lists are NOT DISTINCT.
    ("\"IS NOT DISTINCT FROM\"([1], ['2'])", "false"),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(cmp_rule_run(db, "SELECT " + sql), content=expected)
  }
  // ORDERING such a pair is DuckDB's rejection, not a missing feature: it reports
  // "Cannot compare values of type INTEGER[] and type VARCHAR[] - an explicit cast is required".
  inspect(cmp_rule_run(db, "SELECT [10] < ['2']"), content="ERROR[binder]")
  inspect(
    cmp_rule_run(db, "SELECT \"<\"([10], ['2'])"),
    content="ERROR[binder]",
  )
}

///|
/// The two comparison rows of `test_comparison_function_call_types.test`, pinned together.
///
/// These are the corpus steps that named "comparison function call over different temporal types"
/// and "comparison function call over STRUCTs of different arity"; the expected text is the
/// file's, and each cell was checked against libduckdb 2.0.1 in the tests above.
test "comparison: the quoted-function call rows from the corpus" {
  let db = Database::new()
  inspect(
    cmp_rule_run(
      db, "SELECT \"=\"(1, 1.0), \"<\"(1, 2::BIGINT), \">=\"('b', 'a'), \"<=\"(DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:01'), \"IS NOT DISTINCT FROM\"(NULL, NULL), \"IS DISTINCT FROM\"(1, NULL)",
    ),
    content="true | true | true | true | true | true",
  )
  inspect(
    cmp_rule_run(
      db, "SELECT \"=\"([1,2]::INT[2], [1,2]), \"<\"({a:1,b:2}, {a:1}), \"=\"(['a'], [1]), \"!=\"(['a'], [1])",
    ),
    content="true | true | false | true",
  )
}
