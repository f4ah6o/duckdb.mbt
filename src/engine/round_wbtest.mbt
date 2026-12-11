///|
/// `round`, pinned against libduckdb 2.0.1.

///|
/// Render a registry result, or `ERR` when the call refuses or overflows.
fn round_text(value : Scalar) -> String {
  match value {
    Null => "NULL"
    Double(d) => duckdb_double_string(d)
    Float(f) => duckdb_double_string(Float::to_double(f))
    Int(v) => v.to_string()
    HugeInt(v) => v.to_string()
    Decimal(unscaled, scale) => decimal_canonical_string(unscaled, scale)
    _ => "ERR"
  }
}

///|
/// `round(x)` with the bound result type.
fn round_one(value : Scalar, result_type : LogicalType) -> String {
  round_text(scalar_apply_typed("round", [value], result_type)) catch {
    _ => "ERR"
  }
}

///|
/// `round(x, precision)` with the bound result type.
fn round_two(
  value : Scalar,
  precision : Scalar,
  result_type : LogicalType,
) -> String {
  round_text(scalar_apply_typed("round", [value, precision], result_type)) catch {
    _ => "ERR"
  }
}

///|
/// `ceil`/`floor` over 128-bit integers and BIGNUM convert to DOUBLE, exactly as DuckDB 2.0.1
/// does (`typeof(floor(1::HUGEINT))` is DOUBLE and the 128-bit value is the DOUBLE rounding).
/// The corpus's test_hugeint_functions cells look like exact integers; the SQLLogicTest
/// comparator's ApproxEqual rule is what makes the DOUBLE answer judgeable there.
test "ceil and floor over 128-bit integers convert to DOUBLE" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select floor(1::HUGEINT), typeof(floor(1::HUGEINT)), ceil(1::HUGEINT), typeof(ceil(1::HUGEINT))",
      ),
    ),
    content="1|DOUBLE|1|DOUBLE",
  )
  inspect(
    text_of(
      run(
        db, "select floor(1::UHUGEINT), typeof(floor(1::UHUGEINT)), floor(1::BIGNUM), typeof(floor(1::BIGNUM))",
      ),
    ),
    content="1|DOUBLE|1|DOUBLE",
  )
  // The 128-bit minimum is rounded to DOUBLE, not answered exactly.
  inspect(
    text_of(
      run(
        db, "select floor('-1329227995784915872903807060280344576'::HUGEINT) < -1.3e36, ceil(0::HUGEINT)",
      ),
    ),
    content="true|0",
  )
}

///|
/// The double rules: half away from zero, the exact binary value deciding the tie, the
/// product correction, and NULL for a non-finite input.
test "round: doubles" {
  inspect(round_one(Scalar::Double(2.5), Double), content="3.0")
  inspect(round_one(Scalar::Double(-2.5), Double), content="-3.0")
  inspect(round_one(Scalar::Double(2.4), Double), content="2.0")
  inspect(round_one(Scalar::Double(0.5), Double), content="1.0")
  // A value in (-1, 0) keeps the negative zero truncation produced.
  inspect(round_one(Scalar::Double(-0.4), Double), content="-0.0")
  // Non-finite input is NULL, for both arities.
  inspect(round_one(Scalar::Double(1.0 / 0.0), Double), content="NULL")
  inspect(round_one(Scalar::Double(0.0 / 0.0), Double), content="NULL")
  inspect(
    round_two(Scalar::Double(1.0 / 0.0), Scalar::Int(2L), Double),
    content="NULL",
  )
  // Precision.
  inspect(
    round_two(Scalar::Double(2.5), Scalar::Int(0L), Double),
    content="3.0",
  )
  inspect(
    round_two(Scalar::Double(1.2345), Scalar::Int(2L), Double),
    content="1.23",
  )
  inspect(
    round_two(Scalar::Double(1.2345), Scalar::Int(-1L), Double),
    content="0.0",
  )
  inspect(
    round_two(Scalar::Double(15.0), Scalar::Int(-1L), Double),
    content="20.0",
  )
  inspect(
    round_two(Scalar::Double(25.0), Scalar::Int(-1L), Double),
    content="30.0",
  )
  inspect(
    round_two(Scalar::Double(1234.5), Scalar::Int(-2L), Double),
    content="1200.0",
  )
  inspect(
    round_two(Scalar::Double(1250.0), Scalar::Int(-2L), Double),
    content="1300.0",
  )
  // The stored double decides the midpoint: 2.675 is below 2.675, and 1.005 below 1.005.
  inspect(
    round_two(Scalar::Double(2.675), Scalar::Int(2L), Double),
    content="2.67",
  )
  inspect(
    round_two(Scalar::Double(-2.675), Scalar::Int(2L), Double),
    content="-2.67",
  )
  inspect(
    round_two(Scalar::Double(1.005), Scalar::Int(2L), Double),
    content="1.0",
  )
  inspect(
    round_two(Scalar::Double(0.125), Scalar::Int(2L), Double),
    content="0.13",
  )
  inspect(
    round_two(Scalar::Double(0.135), Scalar::Int(2L), Double),
    content="0.14",
  )
  // A precision past the representable modifier returns the value unchanged.
  inspect(
    round_two(Scalar::Double(1.2345), Scalar::Int(20L), Double),
    content="1.2345",
  )
  inspect(
    round_two(Scalar::Double(1.5), Scalar::Int(1000L), Double),
    content="1.5",
  )
  // A null precision answers NULL.
  inspect(round_two(Scalar::Double(1.5), Scalar::Null, Double), content="NULL")
}

///|
/// The integer rules: a no-op without a precision, exact powers of ten with one, and the
/// overflow check against the type DuckDB computes in.
test "round: integers" {
  inspect(round_one(Scalar::Int(123L), Integer), content="123")
  inspect(
    round_one(Scalar::Int(9007199254740993L), BigInt),
    content="9007199254740993",
  )
  inspect(
    round_two(Scalar::Int(125L), Scalar::Int(-1L), Integer),
    content="130",
  )
  inspect(
    round_two(Scalar::Int(124L), Scalar::Int(-1L), Integer),
    content="120",
  )
  inspect(
    round_two(Scalar::Int(-135L), Scalar::Int(-1L), Integer),
    content="-140",
  )
  inspect(round_two(Scalar::Int(123L), Scalar::Int(1L), Integer), content="123")
  inspect(
    round_two(Scalar::Int(2147483647L), Scalar::Int(-9L), Integer),
    content="2000000000",
  )
  inspect(round_two(Scalar::Int(5L), Scalar::Int(-40L), Integer), content="0")
  // Rounding to a negative precision can overflow the result type.
  inspect(
    round_two(Scalar::Int(127L), Scalar::Int(-1L), TinyInt),
    content="ERR",
  )
  inspect(
    round_two(Scalar::Int(125L), Scalar::Int(-1L), TinyInt),
    content="ERR",
  )
  inspect(
    round_two(Scalar::Int(120L), Scalar::Int(-1L), TinyInt),
    content="120",
  )
  // HUGEINT is rounded in 128-bit arithmetic.
  inspect(
    round_two(
      Scalar::HugeInt(@big.BigInt::from_int(125)),
      Scalar::Int(-1L),
      HugeInt,
    ),
    content="130",
  )
  inspect(round_two(Scalar::Int(123L), Scalar::Null, Integer), content="NULL")
}

///|
/// FLOAT rounds in double precision and narrows back, and its result type stays FLOAT.
test "round: floats" {
  inspect(round_one(Scalar::Float(1.5F), Float), content="2.0")
  inspect(round_one(Scalar::Float(-2.5F), Float), content="-3.0")
  inspect(
    round_two(Scalar::Float(123.456F), Scalar::Int(2L), Float),
    content="123.45999908447266",
  )
}

///|
/// DECIMAL rounds its unscaled integer and keeps the width, with scale 0.
test "round: decimals" {
  inspect(
    round_one(Scalar::Decimal(@big.BigInt::from_int(15), 1), Decimal(2, 0)),
    content="2",
  )
  inspect(
    round_one(Scalar::Decimal(@big.BigInt::from_int(-15), 1), Decimal(2, 0)),
    content="-2",
  )
  // Truncation after adding half must go toward zero, so -1.4 is -1 and not -2.
  inspect(
    round_one(Scalar::Decimal(@big.BigInt::from_int(-14), 1), Decimal(2, 0)),
    content="-1",
  )
  inspect(
    round_one(Scalar::Decimal(@big.BigInt::from_int(12345), 4), Decimal(6, 0)),
    content="1",
  )
}

///|
/// The binder rules: the precision parameter is INTEGER, and a DECIMAL precision is refused
/// by name because its result scale would need the constant value.
fn round_bind_text(types : Array[LogicalType]) -> String {
  let outcome = Some(scalar_type("round", types)) catch { _ => None }
  match outcome {
    Some(t) => t.sql_name()
    None => "ERR"
  }
}

///|
/// The binder rules: the precision parameter is INTEGER, and a DECIMAL precision is refused
/// by name because its result scale would need the constant value.
test "round: binding" {
  inspect(round_bind_text([LogicalType::Double]), content="DOUBLE")
  inspect(
    round_bind_text([LogicalType::Double, LogicalType::Integer]),
    content="DOUBLE",
  )
  inspect(
    round_bind_text([LogicalType::Float, LogicalType::TinyInt]),
    content="FLOAT",
  )
  inspect(round_bind_text([LogicalType::Decimal(6, 4)]), content="DECIMAL(6,0)")
  inspect(
    round_bind_text([LogicalType::Decimal(6, 4), LogicalType::Integer]),
    content="ERR",
  )
  inspect(round_bind_text([LogicalType::Null]), content="BIGINT")
  inspect(
    round_bind_text([LogicalType::Null, LogicalType::Integer]),
    content="BIGINT",
  )
  // A BIGINT precision is not implicitly castable to INTEGER.
  inspect(
    round_bind_text([LogicalType::Double, LogicalType::BigInt]),
    content="ERR",
  )
  inspect(
    round_bind_text([LogicalType::Double, LogicalType::Double]),
    content="ERR",
  )
  inspect(round_bind_text([LogicalType::Varchar]), content="ERR")
  inspect(
    round_bind_text([
      LogicalType::Double,
      LogicalType::Integer,
      LogicalType::Integer,
    ]),
    content="ERR",
  )
}
