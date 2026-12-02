///|
/// COS, pinned against the libduckdb 2.0.1 oracle.
///
/// COS is one template `(DOUBLE) -> DOUBLE`: DuckDB auto-casts every numeric argument --
/// INTEGER through HUGEINT/UHUGEINT and DECIMAL -- and an untyped NULL, and rejects every
/// other type at bind time. A VARCHAR argument is the one shape DuckDB BINDS and then converts
/// (`cos('a')` is a conversion error), so this engine refuses it by name rather than
/// answering NULL.
///
/// The pinned texts are DuckDB's own `CAST(... AS VARCHAR)`. For cos(100) the upstream
/// `test_hugeint_auto_cast.test` records 0.862318872287684, which is one ulp ABOVE the value
/// the oracle computes; that substitution is audited in
/// tests/sqllogictest/oracle_text_overrides.json, not hidden here.

///|
/// Run one statement and render its result as canonical text, or its error category.
fn cos_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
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
test "cos: the corpus value and the auto-cast sources agree with 2.0.1" {
  let db = Database::new()
  // The three spellings the corpus exercises: DOUBLE, HUGEINT and UHUGEINT. 100 widens to
  // exactly 100.0 in both 128-bit types, so no precision is lost before the call.
  inspect(cos_run(db, "select cos(100)"), content="0.8623188722876839")
  inspect(cos_run(db, "select cos(100::HUGEINT)"), content="0.8623188722876839")
  inspect(
    cos_run(db, "select cos(100::UHUGEINT)"),
    content="0.8623188722876839",
  )
  inspect(cos_run(db, "select cos(0)"), content="1.0")
  inspect(cos_run(db, "select cos(-1)"), content="0.5403023058681398")
  // An untyped NULL is the DOUBLE overload with a NULL value, not a wrong type.
  inspect(cos_run(db, "select cos(NULL)"), content="NULL")
  inspect(cos_run(db, "select typeof(cos(1))"), content="DOUBLE")
  inspect(cos_run(db, "select typeof(cos(NULL))"), content="DOUBLE")
}

///|
test "cos: a wrong arity or a non-numeric type is a BINDER error" {
  let db = Database::new()
  // DuckDB has no overload for either shape; the rejection is the binder's, so a corpus
  // `statement error` step is judged as a pass rather than absorbed as a refusal.
  inspect(cos_run(db, "select cos()"), content="ERROR[binder]")
  inspect(cos_run(db, "select cos(1, 2)"), content="ERROR[binder]")
  inspect(cos_run(db, "select cos(TRUE)"), content="ERROR[binder]")
  inspect(cos_run(db, "select cos(1::DATE)"), content="ERROR[binder]")
  inspect(cos_run(db, "select cos(INTERVAL 1 DAY)"), content="ERROR[binder]")
  // DuckDB binds a VARCHAR argument and then fails the conversion; this engine has no
  // VARCHAR-to-DOUBLE cast, so the call is refused by name instead of answering NULL.
  inspect(cos_run(db, "select cos('a')"), content="ERROR[not_supported]")
}
