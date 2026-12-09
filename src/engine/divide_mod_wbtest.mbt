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
  // A DECIMAL argument is TRUE division in DOUBLE (measured on the local CLI v2.0.0:
  // typeof(divide(7.0, 2)) is DOUBLE and the value is 3.5, not the integer overload's 3).
  inspect(
    divide_mod_run(db, "select divide(7.0, 2), typeof(divide(7.0, 2))"),
    content="3.5 | DOUBLE",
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
  // A DECIMAL argument follows `%`'s width rule and value rule; the width rule is pinned in
  // "divide and mod over a DECIMAL follow the measured rules" below.
  inspect(divide_mod_run(db, "select mod(3::INTEGER, 2.1)"), content="0.9")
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
  // A two-integer pair converts to DOUBLE; the corpus's 99 is accepted through ApproxEqual.
  inspect(
    divide_mod_run(db, "select nextafter(99, 1), typeof(nextafter(99, 1))"),
    content="98.99999999999999 | DOUBLE",
  )
}

///|
/// `divide`/`mod` over a DECIMAL: the measured result types and exact values.
///
/// Measured on the local CLI (v2.0.0; the corpus step `select mod(b, 2.1) from modme` is judged
/// by the pinned 2.0.1 recording):
/// - `mod` follows `%`'s DECIMAL width rule -- the larger scale and the larger integer-digit
///   count -- so INTEGER beside DECIMAL(2,1) is DECIMAL(11,1) and DECIMAL(2,1) beside BIGINT is
///   DECIMAL(20,1); a width past 38 digits answers DOUBLE (HUGEINT beside DECIMAL(2,1)).
/// - `divide` over a DECIMAL is TRUE division in DOUBLE (divide(7, 2.1) is 3.333...), unlike the
///   truncating integer overload; a FLOAT beside the DECIMAL keeps FLOAT.
test "divide and mod over a DECIMAL follow the measured rules" {
  let db = Database::new()
  // The corpus step's shape and value.
  inspect(
    divide_mod_run(db, "select typeof(mod(3, 2.1)), mod(3, 2.1)"),
    content="DECIMAL(11,1) | 0.9",
  )
  inspect(
    divide_mod_run(
      db, "select mod(1, 2.1), mod(2, 2.1), mod(4, 2.1), mod(-5, 2.1)",
    ),
    content="1.0 | 2.0 | 1.9 | -0.8",
  )
  // The width is the larger integer-digit count and the larger scale.
  inspect(
    divide_mod_run(db, "select typeof(mod(7::BIGINT, 2.1))"),
    content="DECIMAL(20,1)",
  )
  inspect(
    divide_mod_run(db, "select typeof(mod(2.1, 7))"),
    content="DECIMAL(11,1)",
  )
  inspect(
    divide_mod_run(
      db, "select typeof(mod(1::TINYINT, 2.1)), typeof(mod(1::SMALLINT, 2.1))",
    ),
    content="DECIMAL(4,1) | DECIMAL(6,1)",
  )
  inspect(
    divide_mod_run(
      db, "select typeof(mod(123456789::INTEGER, 2.15::DECIMAL(3,2))), mod(123456789::INTEGER, 2.15::DECIMAL(3,2))",
    ),
    content="DECIMAL(12,2) | 0.70",
  )
  inspect(
    divide_mod_run(
      db, "select typeof(mod(2.1::DECIMAL(2,1), 2.12::DECIMAL(3,2)))",
    ),
    content="DECIMAL(3,2)",
  )
  // A width past 38 digits is DOUBLE in DuckDB, not a clamped DECIMAL.
  inspect(
    divide_mod_run(
      db, "select typeof(mod(1::HUGEINT, 2.1)), mod(1::HUGEINT, 2.1)",
    ),
    content="DOUBLE | 1",
  )
  // Truncation toward zero and the divisor's own sign, exactly like `%`.
  inspect(
    divide_mod_run(
      db, "select mod(-7.5::DECIMAL(3,1), 2), mod(7.5::DECIMAL(3,1), -2)",
    ),
    content="-1.5 | 1.5",
  )
  // A zero divisor is the division-by-zero rejection; TRY turns it into NULL.
  inspect(
    divide_mod_run(db, "select mod(7.5::DECIMAL(3,1), 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(db, "select try(mod(7.5::DECIMAL(3,1), 0))"),
    content="NULL",
  )
  // divide is true division when a DECIMAL is involved, and a FLOAT beside it keeps FLOAT.
  inspect(
    divide_mod_run(db, "select typeof(divide(7, 2.1)), divide(7, 2.1)"),
    content="DOUBLE | 3.333333333333333",
  )
  inspect(
    divide_mod_run(
      db, "select typeof(divide(2.1::DECIMAL(2,1), 2.1::DECIMAL(2,1))), divide(2.1::DECIMAL(2,1), 2.1::DECIMAL(2,1))",
    ),
    content="DOUBLE | 1",
  )
  inspect(
    divide_mod_run(
      db, "select typeof(mod(1.5::FLOAT, 2.1::DECIMAL(2,1))), typeof(divide(1.5::FLOAT, 2.1::DECIMAL(2,1)))",
    ),
    content="FLOAT | FLOAT",
  )
  // NULL keeps the other operand's type and value.
  inspect(
    divide_mod_run(
      db, "select mod(2.1::DECIMAL(2,1), NULL), mod(NULL, 2.1::DECIMAL(2,1))",
    ),
    content="NULL | NULL",
  )
}

///|
/// `//` over non-integer operands: DuckDB defines it for every numeric pair, with ordinary
/// division as the VALUE and `/`'s measured result type, while a zero divisor still raises
/// "Division by zero" for every type (unlike `/`, which answers infinity). Measured on 2.0.1.
test "integer division accepts floating and DECIMAL operands" {
  let db = Database::new()
  inspect(
    divide_mod_run(db, "select 7.5::DOUBLE//2, typeof(7.5::DOUBLE//2)"),
    content="3.75 | DOUBLE",
  )
  inspect(
    divide_mod_run(db, "select 7.5::FLOAT//2, typeof(7.5::FLOAT//2)"),
    content="3.75 | FLOAT",
  )
  inspect(
    divide_mod_run(db, "select 7::DECIMAL(4,1)//2, typeof(7::DECIMAL(4,1)//2)"),
    content="3.5 | DOUBLE",
  )
  // A FLOAT beats a DECIMAL for the result type; a DOUBLE beats a FLOAT.
  inspect(
    divide_mod_run(
      db, "select typeof(7.5::DECIMAL(4,1)//2.5::FLOAT), typeof(7.5::FLOAT//2.0::DOUBLE)",
    ),
    content="FLOAT | DOUBLE",
  )
  // The value is true division, so 2 // 7.5 is not 0.
  inspect(
    divide_mod_run(
      db, "select abs((2//7.5::FLOAT)::DOUBLE - 0.2666666805744171) < 1e-9",
    ),
    content="true",
  )
  // A zero divisor is an error for every type, and TRY turns it into NULL. `/` by zero is
  // still infinity, so the two operators stay distinct.
  for
    sql in [
      "select 7::DECIMAL(4,1)//0::DECIMAL(4,1)", "select 7.5::DOUBLE//0.0", "select 7.5::FLOAT//0",
    ] {
    inspect(divide_mod_run(db, sql), content="ERROR[invalid_input]")
  }
  inspect(divide_mod_run(db, "select try(7.5::DOUBLE//0.0)"), content="NULL")
  inspect(divide_mod_run(db, "select 7.5::DOUBLE/0.0 > 1e307"), content="true")
  // Integer operands are unchanged: truncated toward zero and the promoted integer type.
  inspect(
    divide_mod_run(db, "select 7//2, -7//2, typeof(7::TINYINT//2::TINYINT)"),
    content="3 | -3 | TINYINT",
  )
}
