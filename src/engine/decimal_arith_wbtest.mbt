///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// A local copy of the helper the other engine whitebox tests use: the category is the part of
/// the error contract the differential harness compares.
fn decimal_arith_run(db : Database, sql : String) -> String {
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
/// DECIMAL + - * %: result types follow DuckDB's width/scale rules, including the 64-bit
/// multiplication cap. Every expected value here is DuckDB 2.0.1's, recorded through
/// @duckdb/node-api.
test "decimal arithmetic: result types" {
  let db = Database::new()
  inspect(
    decimal_arith_run(
      db, "select typeof(1.00 + 2.0), typeof(1.00 - 2.0), typeof(1.00 * 2.0)",
    ),
    content="DECIMAL(4,2) | DECIMAL(4,2) | DECIMAL(5,3)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(10.0 % 2.0), typeof(10.0 % 2.0 % 2.0)"),
    content="DECIMAL(3,1) | DECIMAL(3,1)",
  )
  inspect(
    decimal_arith_run(
      db, "select typeof(10 % 2.4), typeof(10.0 % 2.4), typeof(12345678901111111 % 2.0)",
    ),
    content="DECIMAL(11,1) | DECIMAL(3,1) | DECIMAL(20,1)",
  )
  // An integer operand counts as its DECIMAL width: TINYINT 3, SMALLINT 5, INTEGER 10,
  // BIGINT 19, HUGEINT 38, UBIGINT 20.
  inspect(
    decimal_arith_run(
      db, "select typeof('0.5'::DECIMAL(1,1) + 1::TINYINT), typeof('0.5'::DECIMAL(1,1) + 1::HUGEINT), typeof('0.5'::DECIMAL(1,1) + 1::UBIGINT)",
    ),
    content="DECIMAL(5,1) | DECIMAL(38,1) | DECIMAL(22,1)",
  )
  // Modulo's width is max integer digits + max scale, and a result above 38 digits makes the
  // TYPE DOUBLE in DuckDB (a floating fallback, refused at evaluation).
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,1) % 1::DECIMAL(18,18))"),
    content="DECIMAL(35,18)",
  )
  inspect(
    decimal_arith_run(
      db, "select typeof(10000000000000000000000000000000000001::DECIMAL(38,0) % 0.00000000000000000000000000000000004)",
    ),
    content="DOUBLE",
  )
}

///|
/// The multiplication width rule is not the plain width sum. Oracle-checked boundary cases.
test "decimal multiplication: 64-bit width cap" {
  let db = Database::new()
  // Both operands at most 18 digits and a result scale of at most 17: the width is capped at 18.
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,1) * 1::DECIMAL(18,1))"),
    content="DECIMAL(18,2)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,9) * 1::DECIMAL(9,8))"),
    content="DECIMAL(18,17)",
  )
  // A result scale of 18 or more takes the 128-bit path: the full width sum survives.
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,9) * 1::DECIMAL(9,9))"),
    content="DECIMAL(27,18)",
  )
  // One operand wider than 18 digits also keeps the full sum.
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,17) * 1::DECIMAL(2,0))"),
    content="DECIMAL(18,17)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(19,17) * 1::DECIMAL(2,0))"),
    content="DECIMAL(21,17)",
  )
  inspect(
    decimal_arith_run(
      db, "select typeof('0.1'::DECIMAL(2,1) * '10.0'::DECIMAL(3,1))",
    ),
    content="DECIMAL(5,2)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(20,1) * 1::DECIMAL(20,1))"),
    content="DECIMAL(38,2)",
  )
}

///|
/// Values are exact: no digit is ever rounded in +, - or *, and % truncates toward zero.
test "decimal arithmetic: exact values" {
  let db = Database::new()
  inspect(
    decimal_arith_run(db, "select 1.00 + 2.0, 1.00 - 2.0, 1.00 * 2.0"),
    content="3.00 | -1.00 | 2.000",
  )
  inspect(
    decimal_arith_run(
      db, "select ('18.25'::DECIMAL(4,2) * '17.25'::DECIMAL(4,2))::varchar",
    ),
    content="314.8125",
  )
  inspect(
    decimal_arith_run(
      db, "select '0.5'::DECIMAL(4,4) + '0.5'::DECIMAL(4,4), '0.5'::DECIMAL(1,1) + '100.0'::DECIMAL(3,0)",
    ),
    content="1.0000 | 100.5",
  )
  // The scale grows exactly as declared: DECIMAL(35,35) + INTEGER needs three integer digits
  // in DECIMAL(38,35), so the value keeps all 35 fraction digits.
  inspect(
    decimal_arith_run(
      db, "select ('0.54321543215432154321'::DECIMAL(20,20) + 10000)::varchar",
    ),
    content="10000.54321543215432154321",
  )
  // Modulo truncates toward zero, so the remainder takes the dividend's sign.
  inspect(
    decimal_arith_run(db, "select -7.5 % 2.0, 7.5 % -2.0, -7.5 % -2.0"),
    content="-1.5 | 1.5 | -1.5",
  )
  inspect(
    decimal_arith_run(db, "select 10 % 2.4, -10 % 2.4, -12.5 % 2.4"),
    content="0.4 | -0.4 | -0.5",
  )
  inspect(
    decimal_arith_run(db, "select 12345678901111111 % 2.0, 1.0 % 0.3"),
    content="1.0 | 0.1",
  )
}

///|
/// Overflow and a zero divisor are errors, and TRY turns each into NULL. A DECIMAL value is
/// never truncated to fit and never wrapped.
test "decimal arithmetic: overflow and division by zero" {
  let db = Database::new()
  inspect(
    decimal_arith_run(
      db, "select 99999999999999999999999999999999999999::DECIMAL(38,0) + 1",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    decimal_arith_run(
      db, "select 99999999999999999999999999999999999999::DECIMAL(38,0) - -1",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    decimal_arith_run(
      db, "select 99999999999999999999999999999999999999::DECIMAL(38,0) * 100::INTEGER",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    decimal_arith_run(
      db, "select try(99999999999999999999999999999999999999::DECIMAL(38,0) + 1)",
    ),
    content="NULL",
  )
  // An operand that does not fit the result type fails while being CAST, which DuckDB reports
  // as a conversion error rather than an arithmetic overflow.
  inspect(
    decimal_arith_run(
      db, "select '0.54321543215432154321543215432154321'::DECIMAL(35,35) + 10000",
    ),
    content="ERROR[conversion]",
  )
  inspect(
    decimal_arith_run(
      db, "select try('0.54321543215432154321543215432154321'::DECIMAL(35,35) + 10000)",
    ),
    content="NULL",
  )
  // A multiplication scale above 38 is refused while binding, not clamped.
  inspect(
    decimal_arith_run(
      db, "select '0.000000000000000000000000000001'::DECIMAL(38,30) * '0.000000000000000000000000000001'::DECIMAL(38,30)",
    ),
    content="ERROR[invalid_input]",
  )
  // Modulo by zero is invalid input; TRY is NULL.
  inspect(
    decimal_arith_run(db, "select 10.0 % 0.0"),
    content="ERROR[invalid_input]",
  )
  inspect(decimal_arith_run(db, "select try(10.0 % 0.0)"), content="NULL")
}

///|
/// The table shape from DuckDB's decimal_overflow_table.test: a DECIMAL(18,1) column multiplied
/// by the INTEGER literal 2 overflows, because the result type is the 64-bit DECIMAL(18,1).
test "decimal multiplication: table overflow" {
  let db = Database::new()
  let _ = decimal_arith_run(db, "create table decimals(d decimal(18,1))")
  let _ = decimal_arith_run(
    db, "insert into decimals values (99000000000000000.0)",
  )
  inspect(
    decimal_arith_run(db, "select d + 1, d + 1000000000000000.0 from decimals"),
    content="99000000000000001.0 | 100000000000000000.0",
  )
  inspect(
    decimal_arith_run(db, "select typeof(d+1), typeof(-1-d) from decimals"),
    content="DECIMAL(19,1) | DECIMAL(19,1)",
  )
  inspect(
    decimal_arith_run(db, "select 1*d from decimals"),
    content="99000000000000000.0",
  )
  inspect(
    decimal_arith_run(db, "select 2*d from decimals"),
    content="ERROR[invalid_input]",
  )
}

///|
/// A DECIMAL beside a FLOATING value is an ordinary floating modulo: the DECIMAL result type
/// applies only when NEITHER operand floats (oracle-checked: DECIMAL % DOUBLE is DOUBLE and
/// DECIMAL % FLOAT is FLOAT), so these are computed, not refused.
test "decimal: a floating operand keeps the floating modulo" {
  let db = Database::new()
  inspect(
    decimal_arith_run(
      db, "select typeof(1.5::DECIMAL(2,1) % 0.5::DOUBLE), (1.5::DECIMAL(2,1) % 0.5::DOUBLE)",
    ),
    content="DOUBLE | 0",
  )
  inspect(
    decimal_arith_run(
      db, "select typeof(1.5::DECIMAL(2,1) % 2::FLOAT), (1.5::DECIMAL(2,1) % 2::FLOAT)",
    ),
    content="FLOAT | 1.5",
  )
}

///|
/// Decimal division stays a DOUBLE (DuckDB's own rule), and a DECIMAL modulo whose exact result
/// needs more than 38 digits falls back to a DOUBLE computation, as DuckDB does (oracle: that
/// query is 0.0).
test "decimal: division is DOUBLE and the wide modulo falls back to DOUBLE" {
  let db = Database::new()
  inspect(
    decimal_arith_run(db, "select typeof(1.0 / 2.0), 1.0 / 2.0"),
    content="DOUBLE | 0.5",
  )
  inspect(
    decimal_arith_run(
      db, "select 10000000000000000000000000000000000001::DECIMAL(38,0) % 0.00000000000000000000000000000000004",
    ),
    content="0",
  )
}

///|
/// DECIMAL type parameters: DuckDB reads `DECIMAL(n)` as `(n, 0)` and rejects a width outside
/// 1..38 or a scale larger than the width. Oracle-checked against 2.0.1:
/// `typeof(1::DECIMAL(18))` is DECIMAL(18,0), `1::DECIMAL(2,5)` is "Binder Error: DECIMAL type
/// scale cannot be greater than width", and `1::DECIMAL(99,2)` is "Binder Error: DECIMAL type
/// width must be between 1 and 38". Accepting an impossible pair answered a value for a type the
/// oracle refuses, which is the plausible-wrong-answer failure this project refuses by name.
test "decimal: type parameters are validated, not guessed" {
  let db = Database::new()
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18))"),
    content="DECIMAL(18,0)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL(18,3))"),
    content="DECIMAL(18,3)",
  )
  inspect(
    decimal_arith_run(db, "select typeof(1::DECIMAL)"),
    content="DECIMAL(18,3)",
  )
  inspect(
    decimal_arith_run(db, "select 1::DECIMAL(0,0)"),
    content="ERROR[binder]",
  )
  inspect(
    decimal_arith_run(db, "select 1::DECIMAL(39,0)"),
    content="ERROR[binder]",
  )
  inspect(
    decimal_arith_run(db, "select 1::DECIMAL(2,5)"),
    content="ERROR[binder]",
  )
}
