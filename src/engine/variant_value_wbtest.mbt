///|
/// The VARIANT VALUE rules, pinned against DuckDB 2.0.1.
///
/// Every expected string below is the oracle's own output for the same expression, read from
/// `@duckdb/node-api` 2.0.1 (`SELECT <expr>::VARCHAR` or a boolean comparison), not derived from
/// this implementation. The order is DuckDB's variant comparator: a type rank first and the
/// value second, which is why `TRUE < 1 < 1::DOUBLE < 'a' < DATE < [1] < {'a': 1}` even though a
/// column's own ORDER BY would never compare those pairs.

///|
/// The named feature a statement is refused by, failing when it executes.
fn variant_refusal(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected a refusal for '" + sql + "', but it executed")
      ""
    }
    Err(NotSupported(feature~, ..)) => feature
    Err(error) => "category:" + error.category().name()
  }
}

///|
/// The category and message of the error a statement is rejected with.
fn variant_error(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected an error for '" + sql + "', but it executed")
      ""
    }
    Err(error) => error.category().name() + ": " + error.message()
  }
}

///|
test "variant: a cast in encodes the value and typeof stays VARIANT" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT typeof(1::VARIANT)")), content="VARIANT")
  inspect(text_of(run(db, "SELECT 1::VARIANT")), content="1")
  inspect(text_of(run(db, "SELECT 1::BIGINT::VARIANT")), content="1")
  // A DECIMAL keeps its scale in the value, so its display does too.
  inspect(text_of(run(db, "SELECT 1.50::VARIANT")), content="1.50")
  inspect(text_of(run(db, "SELECT TRUE::VARIANT")), content="true")
  inspect(text_of(run(db, "SELECT 'a'::VARIANT")), content="a")
  inspect(
    text_of(run(db, "SELECT DATE '2020-01-01'::VARIANT")),
    content="2020-01-01",
  )
  inspect(
    text_of(run(db, "SELECT TIMESTAMP '2020-01-01'::VARIANT")),
    content="2020-01-01 00:00:00",
  )
  inspect(text_of(run(db, "SELECT [1, 2]::VARIANT")), content="[1, 2]")
  inspect(text_of(run(db, "SELECT {'a': 1}::VARIANT")), content="{'a': 1}")
  // An object's keys are SORTED in a variant, whatever order the value was written in.
  inspect(
    text_of(run(db, "SELECT {'b': 10, 'a': 1}::VARIANT")),
    content="{'a': 1, 'b': 10}",
  )
  // A NULL of a declared type is a NULL VARIANT, not a value with a type tag.
  inspect(text_of(run(db, "SELECT NULL::INT::VARIANT")), content="NULL")
  inspect(
    text_of(run(db, "SELECT typeof(NULL::INT::VARIANT)")),
    content="VARIANT",
  )
}

///|
test "variant: a top-level temporal renders bare, a nested one quoted" {
  let db = Database::new()
  // Measured on 2.0.1: only the TOP level drops the quotes; the same value inside a list or an
  // object is quoted exactly as it is inside a column's list. DATE stays bare at both levels.
  inspect(
    text_of(run(db, "SELECT [TIMESTAMP '2020-01-01']::VARIANT")),
    content="['2020-01-01 00:00:00']",
  )
  inspect(
    text_of(run(db, "SELECT {'a': TIMESTAMP '2020-01-01'}::VARIANT")),
    content="{'a': '2020-01-01 00:00:00'}",
  )
  inspect(
    text_of(run(db, "SELECT {'a': DATE '2020-01-01'}::VARIANT")),
    content="{'a': 2020-01-01}",
  )
  inspect(
    text_of(run(db, "SELECT [DATE '2020-01-01']::VARIANT")),
    content="[2020-01-01]",
  )
}

///|
test "variant: a cast out converts the carried value" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT (1::VARIANT)::BIGINT")), content="1")
  inspect(text_of(run(db, "SELECT (1::VARIANT)::TINYINT")), content="1")
  inspect(text_of(run(db, "SELECT (1::VARIANT)::HUGEINT")), content="1")
  inspect(text_of(run(db, "SELECT (1::VARIANT)::UINTEGER")), content="1")
  inspect(text_of(run(db, "SELECT (1::VARIANT)::VARCHAR")), content="1")
  // A DECIMAL rounds half away from zero on the way to an integer (measured: 1.5 -> 2,
  // 2.5 -> 3), which is the same rule a direct DECIMAL-to-integer cast uses.
  inspect(text_of(run(db, "SELECT (1.5::VARIANT)::INTEGER")), content="2")
  inspect(text_of(run(db, "SELECT (2.5::VARIANT)::INTEGER")), content="3")
  inspect(text_of(run(db, "SELECT (1.9::VARIANT)::BIGINT")), content="2")
  // A VARCHAR variant is PARSED by the ordinary cast rules, not passed through.
  inspect(text_of(run(db, "SELECT ('1'::VARIANT)::BIGINT")), content="1")
  inspect(text_of(run(db, "SELECT ('true'::VARIANT)::BOOLEAN")), content="true")
  inspect(text_of(run(db, "SELECT (TRUE::VARIANT)::BOOLEAN")), content="true")
  inspect(
    text_of(run(db, "SELECT (1::VARIANT)::DECIMAL(4,1) = 1.0")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT (1::VARIANT)::DOUBLE = 1.0::DOUBLE")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT (interval 1 day::VARIANT)::INTERVAL")),
    content="1 day",
  )
  inspect(
    text_of(run(db, "SELECT (DATE '2020-01-01'::VARIANT)::VARCHAR")),
    content="2020-01-01",
  )
  // A NULL variant converts to NULL of any target, and a failed conversion is a CONVERSION
  // error, so TRY_CAST answers NULL exactly as the oracle does.
  inspect(
    text_of(run(db, "SELECT (NULL::INT::VARIANT)::BIGINT")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "SELECT (NULL::INT::VARIANT)::VARCHAR")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "SELECT TRY_CAST('abc'::VARIANT AS BIGINT)")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "SELECT TRY_CAST(({'a': 1}::VARIANT) AS BIGINT)")),
    content="NULL",
  )
  inspect(
    variant_refusal(db, "SELECT ('abc'::VARIANT)::BIGINT"),
    content="category:conversion",
  )
  inspect(
    variant_refusal(db, "SELECT ({'a': 1}::VARIANT)::BIGINT"),
    content="category:conversion",
  )
}

///|
test "variant: field access yields a variant at every depth" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT (({'a': 1}::VARIANT).a)::BIGINT")),
    content="1",
  )
  inspect(
    text_of(run(db, "SELECT (({'a': 1}::VARIANT).a)::VARCHAR")),
    content="1",
  )
  // A key the value does not have is NULL, and a field read on a non-object variant is NULL.
  inspect(text_of(run(db, "SELECT (1::VARIANT).a")), content="NULL")
  inspect(
    text_of(run(db, "SELECT (({'a': 1}::VARIANT).zzz)::VARCHAR")),
    content="NULL",
  )
}

///|
test "variant: the type RANK decides the order before the value" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT TRUE::VARIANT < 1::VARIANT")), content="true")
  inspect(text_of(run(db, "SELECT 1::VARIANT < 'a'::VARIANT")), content="true")
  inspect(text_of(run(db, "SELECT 'a'::VARIANT < 1::VARIANT")), content="false")
  inspect(
    text_of(run(db, "SELECT 1::VARIANT < DATE '2020-01-01'::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT [1]::VARIANT < {'a': 1}::VARIANT")),
    content="true",
  )
  // DATE and TIMESTAMP share a rank and compare as the same instant, while TIMESTAMPTZ has its
  // own rank above them.
  inspect(
    text_of(
      run(
        db, "SELECT DATE '2020-01-01'::VARIANT = TIMESTAMP '2020-01-01'::VARIANT",
      ),
    ),
    content="true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT TIMESTAMPTZ '2020-01-01 00:00:00+00'::VARIANT = TIMESTAMP '2020-01-01'::VARIANT",
      ),
    ),
    content="false",
  )
}

///|
test "variant: NUMBER compares by value across every width and DECIMAL" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 1::VARIANT = 1::TINYINT::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 1::VARIANT = 1::BIGINT::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 1::VARIANT = 1::HUGEINT::VARIANT")),
    content="true",
  )
  inspect(text_of(run(db, "SELECT 1::VARIANT = 1.0::VARIANT")), content="true")
  inspect(
    text_of(run(db, "SELECT 1::VARIANT = 1.000::VARIANT")),
    content="true",
  )
  inspect(text_of(run(db, "SELECT 1::VARIANT < 1.5::VARIANT")), content="true")
  // REAL is a DIFFERENT rank from NUMBER: 1::INTEGER and 1::DOUBLE are not equal as variants,
  // even though a SQL `1 = 1.0` would coerce them.
  inspect(
    text_of(run(db, "SELECT 1::VARIANT = 1::DOUBLE::VARIANT")),
    content="false",
  )
  inspect(
    text_of(run(db, "SELECT 1::TINYINT::VARIANT < 1::DOUBLE::VARIANT")),
    content="true",
  )
}

///|
test "variant: REAL compares in IEEE total order, not by equality" {
  let db = Database::new()
  // Measured: the variant comparator's radix order separates -0.0 from 0.0 and puts NaN above
  // +inf, so this is NOT the SQL comparison rule and must not be answered by `==`.
  inspect(
    text_of(run(db, "SELECT -0.0::DOUBLE::VARIANT = 0.0::DOUBLE::VARIANT")),
    content="false",
  )
  inspect(
    text_of(run(db, "SELECT -0.0::DOUBLE::VARIANT < 0.0::DOUBLE::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 1::DOUBLE::VARIANT < 'nan'::DOUBLE::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 'nan'::DOUBLE::VARIANT = 'nan'::DOUBLE::VARIANT")),
    content="true",
  )
}

///|
test "variant: lists and objects order structurally" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT [1]::VARIANT < [2]::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT [1, 2]::VARIANT < [1, 2, 0]::VARIANT")),
    content="true",
  )
  // A nested NULL has the NULL_VALUE rank, which is above every other rank, so it sorts LAST
  // inside a list rather than first as SQL NULLS FIRST would.
  inspect(
    text_of(run(db, "SELECT []::INT[]::VARIANT < [NULL]::INT[]::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT [NULL]::INT[]::VARIANT < [1]::INT[]::VARIANT")),
    content="false",
  )
  inspect(
    text_of(run(db, "SELECT [1, 2]::VARIANT < [1, NULL]::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT {'a': 1}::VARIANT = {'a': 1}::VARIANT")),
    content="true",
  )
  // An object's entries are walked in SORTED key order, so key order is not part of the value,
  // and a shared key is decided by its value before arity is considered.
  inspect(
    text_of(
      run(db, "SELECT {'b': 10, 'a': 1}::VARIANT = {'a': 1, 'b': 10}::VARIANT"),
    ),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT {'a': 1}::VARIANT < {'a': 1, 'b': 2}::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT {'a': 2}::VARIANT < {'a': 1, 'b': 2}::VARIANT")),
    content="false",
  )
  inspect(
    text_of(run(db, "SELECT {'z': 1}::VARIANT < {'a': 1, 'b': 2}::VARIANT")),
    content="false",
  )
}

///|
test "variant: temporal and interval ranks" {
  let db = Database::new()
  // INTERVAL normalizes a month to 30 days before comparing, exactly like a direct interval
  // comparison: 1 month = 30 days, and 1 month < 31 days.
  inspect(
    text_of(
      run(db, "SELECT interval 1 month::VARIANT = interval 30 days::VARIANT"),
    ),
    content="true",
  )
  inspect(
    text_of(
      run(db, "SELECT interval 1 month::VARIANT < interval 31 days::VARIANT"),
    ),
    content="true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT TIME '12:00:00'::VARIANT < TIME '12:00:00.000001'::VARIANT",
      ),
    ),
    content="true",
  )
}

///|
test "variant: unary + and - are BIGINT functions" {
  let db = Database::new()
  // Measured on 2.0.1: typeof(+1::VARIANT), typeof(-1::VARIANT) and typeof(-(1.5::VARIANT))
  // are all BIGINT, and -(TRUE::VARIANT) is -1 -- the operand is converted to BIGINT first.
  inspect(text_of(run(db, "SELECT typeof(-1::VARIANT)")), content="BIGINT")
  inspect(text_of(run(db, "SELECT typeof(+1::VARIANT)")), content="BIGINT")
  inspect(text_of(run(db, "SELECT typeof(-(1.5::VARIANT))")), content="BIGINT")
  inspect(text_of(run(db, "SELECT -1::VARIANT")), content="-1")
  inspect(text_of(run(db, "SELECT -(1.5::VARIANT)")), content="-2")
  inspect(text_of(run(db, "SELECT -(TRUE::VARIANT)")), content="-1")
}

///|
test "variant: IDENTITY comparisons go through the variant order" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 1::VARIANT IS DISTINCT FROM 2::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 1::VARIANT IS NOT DISTINCT FROM 1.0::VARIANT")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT (1::VARIANT) IN (1::VARIANT, 2::VARIANT)")),
    content="true",
  )
}

///|
test "variant: the unimplemented surface stays refused by name" {
  let db = Database::new()
  // DuckDB resolves a variant's run-time numeric type for arithmetic (measured: 1::VARIANT + 1
  // is 2) and casts a variant of a container back into a typed LIST/STRUCT; neither rule is
  // implemented, so both are named instead of approximated.
  inspect(
    variant_refusal(db, "SELECT (1::VARIANT) + 1"),
    content="arithmetic over VARIANT",
  )
  inspect(
    variant_refusal(db, "SELECT (([1, 2]::VARIANT))::INT[]"),
    content="CAST from VARIANT to INTEGER[]",
  )
  inspect(
    variant_refusal(db, "SELECT (([1, 2]::VARIANT))::STRUCT(a INTEGER)"),
    content="CAST from VARIANT to STRUCT(a INTEGER)",
  )
  // A variant holding a TIME WITH TIME ZONE compares by DuckDB's dedicated sort key, whose
  // ranking of two equal local times with different offsets was not pinned here.
  inspect(
    variant_refusal(
      db, "SELECT ('12:00:00+02'::TIMETZ::VARIANT) = ('13:00:00+01'::TIMETZ::VARIANT)",
    ),
    content="comparison over a VARIANT holding a TIME WITH TIME ZONE",
  )
  // DATE -> TIMESTAMP is midnight and IS implemented now, including through a variant; the
  // variant path answers the same instant the direct cast does (measured on 2.0.1).
  inspect(
    text_of(run(db, "SELECT DATE '2020-01-01'::VARIANT::TIMESTAMP")),
    content="2020-01-01 00:00:00",
  )
  // `(v)['a']` is DuckDB's variant_extract(VARIANT, VARCHAR) FIELD overload, a separate rule
  // from the integer element form; it is still named.
  inspect(
    variant_refusal(db, "SELECT ({'a': 1}::VARIANT)['a']"),
    content="scalar function: variant_extract with a field name",
  )
}

///|
/// `variant[index]`: DuckDB's variant_extract(VARIANT, UINTEGER), pinned against 2.0.1.
///
/// It is NOT the plain LIST rule (which counts from the end for a negative index and answers
/// NULL for index 0): the index is a 1-based UINTEGER, must be a constant, 0 is a Binder error,
/// a negative or above-UINTEGER value is an Invalid Input cast error, and the result is a
/// VARIANT. A variant that does not hold an ARRAY answers NULL for every legal index.
test "variant: extracting an element uses the variant index rule" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[1]")), content="10")
  inspect(text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[3]")), content="30")
  // Past the end, and a nullable index, answer NULL.
  inspect(text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[4]")), content="NULL")
  inspect(
    text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[NULL]")),
    content="NULL",
  )
  // Only an ARRAY payload is indexable; every other payload answers NULL, not an error.
  inspect(
    text_of(
      run(
        db, "SELECT (1::VARIANT)[1], ('abc'::VARIANT)[1], ({'a': 1}::VARIANT)[1], (NULL::VARIANT)[1]",
      ),
    ),
    content="NULL|NULL|NULL|NULL",
  )
  inspect(
    text_of(run(db, "SELECT typeof(([10, 20, 30]::VARIANT)[1])")),
    content="VARIANT",
  )
  // A literal wider than INTEGER narrows to UINTEGER, and 2^32-1 is the largest legal index.
  inspect(
    text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[2147483648]")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "SELECT ([10, 20, 30]::VARIANT)[4294967295]")),
    content="NULL",
  )
  // Index 0 is a BINDER error whatever the variant holds, and a negative or too-wide constant
  // is an Invalid Input cast error -- DuckDB's own categories and wording.
  inspect(
    variant_error(db, "SELECT ([1, 2]::VARIANT)[0]"),
    content="binder: Extracting index 0 from VARIANT(ARRAY) is invalid, indexes are 1-based",
  )
  inspect(
    variant_error(db, "SELECT ([1, 2]::VARIANT)[-1]"),
    content="invalid_input: Failed to cast value: Type INT32 with value -1 can't be cast because the value is out of range for the destination type UINT32",
  )
  inspect(
    variant_error(db, "SELECT ([1, 2]::VARIANT)[4294967296]"),
    content="invalid_input: Failed to cast value: Type INT64 with value 4294967296 can't be cast because the value is out of range for the destination type UINT32",
  )
  // A TYPED integer expression has no overload: DuckDB narrows only a bare literal.
  inspect(
    variant_error(db, "SELECT ([1, 2]::VARIANT)[1::BIGINT]"),
    content="binder: No function matches the given name and argument types 'variant_extract(VARIANT, BIGINT)'. You might need to add explicit type casts.",
  )
  inspect(
    variant_error(db, "SELECT ([1, 2]::VARIANT)[true]"),
    content="binder: No function matches the given name and argument types 'variant_extract(VARIANT, BOOLEAN)'. You might need to add explicit type casts.",
  )
  // The index must be constant: a UINTEGER column has no value at bind time.
  ignore(run(db, "CREATE TABLE vi(l VARIANT, i UINTEGER)"))
  inspect(
    variant_error(db, "SELECT l[i] FROM vi"),
    content="binder: The \"index\" argument in function \"variant_extract\" must be a constant expression",
  )
}
