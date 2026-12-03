///|
/// Run one statement and render its result as canonical text, or its error category.
fn divide_mod_run(db : Database, sql : String) -> String {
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
/// `divide`/`mod` on signed integers, pinned against the DuckDB 2.0.1 oracle.
///
/// DuckDB answers integer division here (divide(7,2) is 3, not 3.5), and a zero divisor is an
/// invalid-input error rather than NULL or infinity.
test "divide and mod match DuckDB 2.0.1" {
  let db = Database::new()
  inspect(divide_mod_run(db, "select divide(7, 2), mod(7, 2)"), content="3 | 1")
  inspect(
    divide_mod_run(db, "select divide(-7, 2), mod(-7, 2)"),
    content="-3 | -1",
  )
  inspect(
    divide_mod_run(
      db, "select divide(7::BIGINT, 2::BIGINT), typeof(divide(7::BIGINT, 2::BIGINT))",
    ),
    content="3 | BIGINT",
  )
  inspect(
    divide_mod_run(db, "select typeof(divide(7::TINYINT, 2::TINYINT))"),
    content="TINYINT",
  )
  inspect(divide_mod_run(db, "select divide(NULL, 0)"), content="NULL")
  inspect(divide_mod_run(db, "select mod(7, NULL)"), content="NULL")
  // A zero divisor is a rejection, and INT64_MIN / -1 does not fit BIGINT.
  inspect(
    divide_mod_run(db, "select divide(7, 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(db, "select mod(7, 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(
      db, "select divide(-9223372036854775808::BIGINT, -1::BIGINT)",
    ),
    content="ERROR[conversion]",
  )
  // A non-integer argument is refused by name, not given an approximate answer.
  inspect(
    divide_mod_run(db, "select divide(7.0, 2)"),
    content="ERROR[not_supported]",
  )
  // Edit-distance functions have exactly one arity; anything else is a binder error.
  inspect(
    divide_mod_run(db, "select damerau_levenshtein('one')"),
    content="ERROR[binder]",
  )
  inspect(
    divide_mod_run(db, "select damerau_levenshtein('one', 'two', 'three')"),
    content="ERROR[binder]",
  )
  inspect(
    divide_mod_run(db, "select damerau_levenshtein()"),
    content="ERROR[binder]",
  )
}

///|
/// The floating forms, measured on 2.0.1.
///
/// `mod` over DOUBLE is IEEE fmod (the remainder keeps the DIVIDEND's sign) and its zero
/// divisor answers NaN, while `divide` over DOUBLE keeps the ordinary division and its zero
/// divisor is the division-by-zero rejection. The result keeps FLOAT when both operands are
/// FLOAT and is DOUBLE otherwise.
test "divide and mod over floating values" {
  let db = Database::new()
  inspect(
    divide_mod_run(
      db, "select mod(5.5::DOUBLE, 2.0::DOUBLE), mod(-5.5::DOUBLE, 2.0::DOUBLE)",
    ),
    content="1.5 | -1.5",
  )
  inspect(
    divide_mod_run(db, "select mod(5.5::DOUBLE, -2.0::DOUBLE)"),
    content="1.5",
  )
  inspect(
    divide_mod_run(db, "select mod(1.0::DOUBLE, 0.0::DOUBLE)::VARCHAR"),
    content="nan",
  )
  inspect(divide_mod_run(db, "select divide(7.0::DOUBLE, 2)"), content="3.5")
  inspect(
    divide_mod_run(db, "select divide(1.0::DOUBLE, 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(
      db, "select mod(1.5::FLOAT, 2::FLOAT), typeof(mod(1.5::FLOAT, 2::FLOAT))",
    ),
    content="1.5 | FLOAT",
  )
  // A DECIMAL argument still needs DuckDB's decimal modulo width rule, so it stays refused.
  inspect(
    divide_mod_run(db, "select mod(3::INTEGER, 2.1)"),
    content="ERROR[not_supported]",
  )
}

///|
/// `nextafter`: the next representable value in the second argument's direction.
///
/// Measured on 2.0.1: the FLOAT/DOUBLE forms answer 98.99999999999999 for (99, 1), a pair whose
/// values are equal answers the first argument, and any numeric pair binds to DOUBLE except two
/// INTEGER arguments, whose corpus step expects 99 where the oracle answers
/// 98.99999999999999 (a recorded corpus/oracle divergence, refused rather than answered wrong).
test "nextafter: floating and integer pairs" {
  let db = Database::new()
  inspect(
    divide_mod_run(db, "select nextafter(99.0::DOUBLE, 1.0::DOUBLE)::VARCHAR"),
    content="98.99999999999999",
  )
  inspect(
    divide_mod_run(db, "select nextafter(99.0::DOUBLE, 1.0::DOUBLE) < 99"),
    content="true",
  )
  inspect(
    divide_mod_run(db, "select nextafter(99.0::DOUBLE, 99.0::DOUBLE) = 99"),
    content="true",
  )
  inspect(
    divide_mod_run(db, "select nextafter(99.0::DOUBLE, 100.0::DOUBLE) > 99"),
    content="true",
  )
  inspect(
    divide_mod_run(
      db, "select nextafter(nextafter(99.0::DOUBLE, 100.0::DOUBLE), 0::DOUBLE) = 99",
    ),
    content="true",
  )
  inspect(
    divide_mod_run(db, "select typeof(nextafter(1::INTEGER, 2.0::DOUBLE))"),
    content="DOUBLE",
  )
  inspect(
    divide_mod_run(db, "select typeof(nextafter(1::FLOAT, 2::FLOAT))"),
    content="FLOAT",
  )
  inspect(
    divide_mod_run(db, "select nextafter(99, 1)"),
    content="ERROR[not_supported]",
  )
}
