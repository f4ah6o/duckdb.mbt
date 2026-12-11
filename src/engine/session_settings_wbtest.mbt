///|
/// The five session settings that change what a statement returns, each implemented in BOTH
/// states and each measured on the pinned DuckDB 2.0.1 lane.
///
/// Why these are tests and not one snapshot: the DEFAULT behaviour is what the whole corpus
/// depends on, so every test below starts by pinning the default answer and only then switches
/// the setting. A change that leaked a setting into the default state would fail the first
/// assertion of every block.

///|
fn settings_show(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => text_of(output)
    Err(error) => "ERR[" + error.category().name() + "]"
  }
}

///|
test "integer_division changes / to truncating integer division" {
  let db = Database::new()
  // Default: `/` is floating point division, and its type is DOUBLE.
  inspect(settings_show(db, "select 7 / 2"), content="3.5")
  inspect(settings_show(db, "select typeof(7 / 2)"), content="DOUBLE")
  inspect(settings_show(db, "select typeof(NULL / NULL)"), content="DOUBLE")
  // Measured on 2.0.1: with the setting on, two INTEGER operands divide as integers and the
  // result keeps the promoted integer type.
  inspect(settings_show(db, "SET integer_division=true"), content="")
  inspect(settings_show(db, "select 7 / 2, typeof(7 / 2)"), content="3|INTEGER")
  inspect(settings_show(db, "select -7 / 2, 7 / -2"), content="-3|-3")
  inspect(
    settings_show(
      db, "select 7::BIGINT / 2::BIGINT, typeof(7::BIGINT / 2::BIGINT)",
    ),
    content="3|BIGINT",
  )
  inspect(
    settings_show(
      db, "select 7::TINYINT / 2::TINYINT, typeof(7::TINYINT / 2::TINYINT)",
    ),
    content="3|TINYINT",
  )
  inspect(settings_show(db, "select 7::HUGEINT / 2::HUGEINT"), content="3")
  inspect(settings_show(db, "select 7::UHUGEINT / 2::UHUGEINT"), content="3")
  // An untyped NULL beside an untyped NULL is BIGINT in this state, as it is in 2.0.1.
  inspect(settings_show(db, "select typeof(NULL / NULL)"), content="BIGINT")
  // A floating or DECIMAL operand keeps floating point division, measured on 2.0.1.
  inspect(
    settings_show(db, "select 7 / 2.0, typeof(7 / 2.0), 7::DECIMAL(4,1) / 2"),
    content="3.5|DOUBLE|3.5",
  )
  inspect(
    settings_show(db, "select 10::BIGNUM / 3::BIGNUM"),
    content="3.3333333333333335",
  )
  // A zero divisor is an error in this state for EVERY numeric operand: DuckDB routes `/`
  // through the integer division operator, which checks its divisor for floating types too
  // (measured: `7.5::DOUBLE/0` raises there while `7.5::DOUBLE%0` stays NaN).
  inspect(settings_show(db, "select 7 / 0"), content="ERR[invalid_input]")
  inspect(
    settings_show(db, "select 7.5::DOUBLE / 0"),
    content="ERR[invalid_input]",
  )
  inspect(settings_show(db, "select 7.5::DOUBLE % 0"), content="NaN")
  // The column path applies the same rules.
  inspect(
    settings_show(db, "select x / 2 from (values (7), (0)) t(x)"),
    content="3 ; 0",
  )
  // The reference route is an independent witness, so it has to agree.
  match db.execute_reference("select 7 / 2") {
    Ok(output) => inspect(text_of(output), content="3")
    Err(error) =>
      fail("the reference route must implement it too: " + error.message())
  }
  // `error_on_division_by_zero=false` turns the zero into NULL instead of an error.
  ignore(settings_show(db, "SET error_on_division_by_zero=false"))
  inspect(settings_show(db, "select 7 / 0"), content="NULL")
  inspect(
    settings_show(db, "select x / 0 from (values (7)) t(x)"),
    content="NULL",
  )
  ignore(settings_show(db, "RESET error_on_division_by_zero"))
  // RESET restores floating point division.
  inspect(settings_show(db, "RESET integer_division"), content="")
  inspect(settings_show(db, "select 7 / 2"), content="3.5")
  // The value forms are the ones every boolean setting accepts; anything else is refused.
  ignore(settings_show(db, "SET integer_division=1"))
  inspect(settings_show(db, "select 7 / 2"), content="3")
  ignore(settings_show(db, "SET integer_division='false'"))
  inspect(settings_show(db, "select 7 / 2"), content="3.5")
  inspect(
    settings_show(db, "SET integer_division=2"),
    content="ERR[invalid_input]",
  )
}

///|
test "ieee_floating_point_ops=false denies the operations DuckDB guards" {
  let db = Database::new()
  // Default: IEEE 754, so the guarded operations answer an infinity or a NaN.
  inspect(settings_show(db, "select 7.5::DOUBLE / 0"), content="Infinity")
  inspect(settings_show(db, "select isnan(7.5::DOUBLE % 0)"), content="true")
  inspect(
    settings_show(db, "select pow(0.0::float8, -2.0::float8)"),
    content="Infinity",
  )
  inspect(settings_show(db, "select ln(0.0)"), content="-Infinity")
  inspect(settings_show(db, "SET ieee_floating_point_ops=false"), content="")
  // Division and modulo by zero become errors, for FLOAT and for DOUBLE.
  inspect(
    settings_show(db, "select 7.5::FLOAT / 0::FLOAT"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "select 7.5::DOUBLE % 0::DOUBLE"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "select 7.5::FLOAT / i::FLOAT from (values (0)) t(i)"),
    content="ERR[invalid_input]",
  )
  // An INTEGER operand reaches `/` as floating point division, so it is denied too.
  inspect(settings_show(db, "select 4 / 0"), content="ERR[invalid_input]")
  // The exponentiation and logarithm domains DuckDB guards in this state.
  inspect(
    settings_show(db, "select pow(0.0::float8, -2.0::float8)"),
    content="ERR[conversion]",
  )
  inspect(
    settings_show(db, "select 0.0::float8 ^ -1.0::float8"),
    content="ERR[conversion]",
  )
  inspect(
    settings_show(db, "select pow(0.0::float8, 0.0::float8)"),
    content="1",
  )
  inspect(settings_show(db, "select ln(0.0)"), content="ERR[conversion]")
  inspect(settings_show(db, "select log10(-1.0)"), content="ERR[conversion]")
  // The setting is NOT a blanket finite-result check: a multiplication still overflows to
  // infinity, exactly as DuckDB does (measured).
  inspect(settings_show(db, "select 1e308 * 1e308"), content="Infinity")
  inspect(settings_show(db, "select exp(1000.0)"), content="Infinity")
  // `error_on_division_by_zero=false` is the second half of the rule: the same operations
  // answer NULL instead of raising.
  ignore(settings_show(db, "SET error_on_division_by_zero=false"))
  inspect(settings_show(db, "select 7.5::FLOAT / 0::FLOAT"), content="NULL")
  inspect(settings_show(db, "select 7.5::DOUBLE % 0::DOUBLE"), content="NULL")
  inspect(settings_show(db, "select 4 / 0"), content="NULL")
  ignore(settings_show(db, "RESET error_on_division_by_zero"))
  // RESET restores IEEE 754.
  inspect(settings_show(db, "RESET ieee_floating_point_ops"), content="")
  inspect(settings_show(db, "select 7.5::DOUBLE / 0"), content="Infinity")
  inspect(
    settings_show(db, "SET ieee_floating_point_ops=2"),
    content="ERR[invalid_input]",
  )
}

///|
test "error_on_division_by_zero=false turns a zero divisor into NULL" {
  let db = Database::new()
  // Default: the integer forms raise, and `TRY` is what turns that into a value.
  inspect(settings_show(db, "select 7 // 0"), content="ERR[invalid_input]")
  inspect(settings_show(db, "select 7 % 0"), content="ERR[invalid_input]")
  inspect(
    settings_show(db, "select divide(7, 0)"),
    content="ERR[invalid_input]",
  )
  inspect(settings_show(db, "select mod(7, 0)"), content="ERR[invalid_input]")
  inspect(settings_show(db, "select TRY(7 // 0)"), content="NULL")
  // IEEE 754 division by zero is NOT an error in the default state, so it is unaffected.
  inspect(settings_show(db, "select 7.5::DOUBLE / 0"), content="Infinity")
  inspect(settings_show(db, "SET error_on_division_by_zero=false"), content="")
  inspect(settings_show(db, "select 7 // 0, 7 % 0"), content="NULL|NULL")
  inspect(
    settings_show(db, "select divide(7, 0), mod(7, 0)"),
    content="NULL|NULL",
  )
  // Every integer width goes through the same rule.
  inspect(
    settings_show(
      db, "select 7::TINYINT // 0::TINYINT, 7::HUGEINT % 0::HUGEINT",
    ),
    content="NULL|NULL",
  )
  // A column divisor is the columnar fast path, which has to mark the row NULL instead of
  // raising.
  inspect(
    settings_show(db, "select i % 0 from (values (7), (0), (NULL)) t(i)"),
    content="NULL ; NULL ; NULL",
  )
  // A floating point operation still follows IEEE 754, so it keeps answering infinity and NaN.
  inspect(settings_show(db, "select 7.5::DOUBLE / 0"), content="Infinity")
  inspect(settings_show(db, "select isnan(7.5::DOUBLE % 0)"), content="true")
  // The reference route agrees, which is the point of having two evaluators.
  match db.execute_reference("select 7 // 0") {
    Ok(output) => inspect(text_of(output), content="NULL")
    Err(error) =>
      fail("the reference route must answer NULL too: " + error.message())
  }
  // RESET restores the error.
  inspect(settings_show(db, "RESET error_on_division_by_zero"), content="")
  inspect(settings_show(db, "select 7 // 0"), content="ERR[invalid_input]")
  inspect(
    settings_show(db, "SET error_on_division_by_zero=2"),
    content="ERR[invalid_input]",
  )
}

///|
test "default_order changes the direction an ORDER BY key takes" {
  let db = Database::new()
  let ordered = "select a from (values (12), (13), (11)) t(a) order by a"
  // Default: ascending.
  inspect(settings_show(db, ordered), content="11 ; 12 ; 13")
  // Both spellings DuckDB accepts, and the PRAGMA form its own test uses.
  inspect(settings_show(db, "PRAGMA default_order='DESCENDING'"), content="")
  inspect(settings_show(db, ordered), content="13 ; 12 ; 11")
  // An explicit direction always wins over the default.
  inspect(
    settings_show(
      db, "select a from (values (12), (13), (11)) t(a) order by a asc",
    ),
    content="11 ; 12 ; 13",
  )
  inspect(
    settings_show(
      db, "select a from (values (12), (13), (11)) t(a) order by a desc",
    ),
    content="13 ; 12 ; 11",
  )
  // ORDER BY ALL is the same default.
  inspect(
    settings_show(
      db, "select a from (values (12), (13), (11)) t(a) order by all",
    ),
    content="13 ; 12 ; 11",
  )
  // The reference route parses the same direction, so the two routes agree.
  match db.execute_reference(ordered) {
    Ok(output) => inspect(text_of(output), content="13 ; 12 ; 11")
    Err(error) =>
      fail("the reference route must sort the same way: " + error.message())
  }
  // The SET spelling is the same setting, in every value form DuckDB accepts.
  inspect(settings_show(db, "PRAGMA default_order='ASC'"), content="")
  inspect(settings_show(db, ordered), content="11 ; 12 ; 13")
  inspect(settings_show(db, "SET default_order='desc'"), content="")
  inspect(settings_show(db, ordered), content="13 ; 12 ; 11")
  // An unrecognised value is an invalid-input error, not a silently accepted default.
  inspect(
    settings_show(db, "SET default_order='UNKNOWN'"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "PRAGMA default_order='UNKNOWN'"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "SET default_order=1"),
    content="ERR[invalid_input]",
  )
  // RESET restores ascending. The malformed `PRAGMA default_order())` stays a parse error, as
  // it is in DuckDB.
  inspect(settings_show(db, "RESET default_order"), content="")
  inspect(settings_show(db, ordered), content="11 ; 12 ; 13")
  inspect(settings_show(db, "PRAGMA default_order())"), content="ERR[parser]")
}

///|
/// Build `SELECT x + x + ... FROM integers` with `terms` terms, whose expression tree is
/// exactly `terms` levels deep.
fn depth_chain(terms : Int32) -> String {
  let parts : Array[String] = []
  for _ in 0..<terms {
    parts.push("x")
  }
  "select " + parts.join(" + ") + " from integers"
}

///|
test "max_expression_depth bounds the expression tree the parser accepts" {
  let db = Database::new()
  ignore(run(db, "create table integers(x integer)"))
  // A limit small enough to check the boundary exactly, and to stay well inside the depth the
  // binder can walk.
  inspect(settings_show(db, "SET max_expression_depth=5"), content="")
  inspect(settings_show(db, depth_chain(5)), content="")
  inspect(settings_show(db, depth_chain(6)), content="ERR[parser]")
  // The error names the limit that was exceeded, like DuckDB's.
  match db.execute(depth_chain(6)) {
    Ok(_) => fail("a tree deeper than the limit must be rejected")
    Err(error) =>
      inspect(
        error.message().contains("Max expression depth limit of 5 exceeded"),
        content="true",
      )
  }
  // Nesting counts too: a list literal and a nested scalar subquery both get deeper.
  inspect(settings_show(db, "select [[[[[[1]]]]]]"), content="ERR[parser]")
  inspect(settings_show(db, "select [[[[1]]]]"), content="[[[[1]]]]")
  inspect(
    settings_show(db, "select (select (select (select (select (select 1))))))"),
    content="ERR[parser]",
  )
  // A limit that accepts the same statements.
  inspect(settings_show(db, "SET max_expression_depth=20"), content="")
  inspect(settings_show(db, "select (select (select (select 1)))"), content="1")
  inspect(settings_show(db, depth_chain(20)), content="")
  // RESET restores the 1000 DuckDB defaults to. The boundary is checked at the PARSER, because a
  // 1000-level tree is accepted by the limit and then exceeds the depth the binder can walk
  // recursively -- a separate, pre-existing limit that this setting does not raise or lower.
  inspect(settings_show(db, "RESET max_expression_depth"), content="")
  match parse_sql_with(depth_chain(1000), false) {
    Ok(_) => ()
    Err(error) =>
      fail("1000 levels must fit the default limit: " + error.message())
  }
  match parse_sql_with(depth_chain(1001), false) {
    Ok(_) => fail("1001 levels must exceed the default limit")
    Err(error) =>
      inspect(
        error.message().contains("Max expression depth limit of 1000 exceeded"),
        content="true",
      )
  }
  // A value that is not a positive integer is refused instead of clamped.
  inspect(
    settings_show(db, "SET max_expression_depth=0"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "SET max_expression_depth='x'"),
    content="ERR[invalid_input]",
  )
  inspect(
    settings_show(db, "SET max_expression_depth=-1"),
    content="ERR[invalid_input]",
  )
}

///|
test "exec_context: interleaved ChunkStreams keep per-database session settings isolated" {
  let db_int = Database::with_vector_size(1)
  inspect(settings_show(db_int, "SET integer_division=true"), content="")
  ignore(db_int.execute("CREATE TABLE t(a INTEGER)"))
  ignore(db_int.execute("INSERT INTO t VALUES (7), (9)"))

  let db_flt = Database::with_vector_size(1)
  inspect(settings_show(db_flt, "SET integer_division=false"), content="")
  ignore(db_flt.execute("CREATE TABLE t(a INTEGER)"))
  ignore(db_flt.execute("INSERT INTO t VALUES (7), (9)"))

  let s_int = db_int.stream("SELECT a / 2 FROM t").unwrap()
  let s_flt = db_flt.stream("SELECT a / 2 FROM t").unwrap()

  // Interleave pulls across the two databases: each pull must observe its own DB's setting.
  let c1 = s_int.next_chunk().unwrap()
  let c2 = s_flt.next_chunk().unwrap()
  let c3 = s_int.next_chunk().unwrap()
  let c4 = s_flt.next_chunk().unwrap()

  inspect(c1.columns[0].value_at(0).to_duckdb_string(), content="3")
  inspect(c2.columns[0].value_at(0).to_duckdb_string(), content="3.5")
  inspect(c3.columns[0].value_at(0).to_duckdb_string(), content="4")
  inspect(c4.columns[0].value_at(0).to_duckdb_string(), content="4.5")
}

///|
test "exec_context: multi-statement SET and RESET arithmetic settings apply within the same batch" {
  let db = Database::new()
  inspect(
    settings_show(db, "SET integer_division=true; SELECT 7 / 2"),
    content="3",
  )
  inspect(
    settings_show(db, "RESET integer_division; SELECT 7 / 2"),
    content="3.5",
  )
  inspect(
    settings_show(db, "SET error_on_division_by_zero=false; SELECT 7 // 0"),
    content="NULL",
  )
  inspect(
    settings_show(db, "RESET error_on_division_by_zero; SELECT 7 // 0"),
    content="ERR[invalid_input]",
  )
}

///|
test "exec_context: execute and stream restore active_exec_context on exit" {
  let db = Database::new()
  inspect(settings_show(db, "SET integer_division=true"), content="")
  inspect(settings_show(db, "SET default_collation='nocase'"), content="")
  // After execute returns, the module-level active_exec_context must be back at defaults.
  assert_false(active_exec_context.val.integer_division)
  assert_eq(active_exec_context.val.default_collation, "")
  // Even after an erroring statement, active_exec_context must not leak.
  inspect(settings_show(db, "SELECT 7 / 0"), content="ERR[invalid_input]")
  assert_false(active_exec_context.val.integer_division)
  assert_eq(active_exec_context.val.default_collation, "")
  // Blocking stream (ORDER BY) must see default_connection settings and restore on exit.
  ignore(db.execute("CREATE TABLE t(a INTEGER)"))
  ignore(db.execute("INSERT INTO t VALUES (7), (9)"))
  let stream = db.stream("SELECT a / 2 FROM t ORDER BY a").unwrap()
  assert_false(active_exec_context.val.integer_division)
  assert_eq(active_exec_context.val.default_collation, "")
  let chunk = stream.next_chunk().unwrap()
  inspect(chunk.columns[0].value_at(0).to_duckdb_string(), content="3")
  inspect(chunk.columns[0].value_at(1).to_duckdb_string(), content="4")
  assert_false(active_exec_context.val.integer_division)
  assert_eq(active_exec_context.val.default_collation, "")
}

///|
test "exec_context: nested with_connection_runtime restores outer ExecContext" {
  let db = Database::new()
  let conn = db.connect()
  let outer : ExecContext = {
    ..ExecContext::default(),
    integer_division: true,
    default_collation: "nocase",
  }
  let (inner_val, outer_after) = with_exec_context(outer, () => {
    let inner_val = with_connection_runtime(Some(conn), () => {
      (integer_division_enabled(), session_default_collation())
    })
    // Outer context must be restored, not overwritten with conn.db's defaults.
    let outer_after = (integer_division_enabled(), session_default_collation())
    (inner_val, outer_after)
  })
  assert_eq(inner_val, (false, None))
  assert_eq(outer_after, (true, Some("nocase")))
  assert_false(active_exec_context.val.integer_division)
  assert_eq(active_exec_context.val.default_collation, "")
}
