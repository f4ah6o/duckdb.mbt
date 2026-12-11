///|
test "classify_sql categorizes session, transaction, temp DDL, and other statements" {
  assert_eq(
    classify_sql("SET integer_division = true").unwrap(),
    SessionControl,
  )
  assert_eq(classify_sql("RESET default_order").unwrap(), SessionControl)
  assert_eq(classify_sql("PRAGMA threads = 4").unwrap(), SessionControl)
  assert_eq(classify_sql("BEGIN TRANSACTION").unwrap(), TransactionControl)
  assert_eq(classify_sql("COMMIT").unwrap(), TransactionControl)
  assert_eq(classify_sql("ROLLBACK").unwrap(), TransactionControl)
  assert_eq(classify_sql("CREATE TEMP TABLE t(a INTEGER)").unwrap(), TempDdl)
  assert_eq(classify_sql("CREATE TEMP VIEW v AS SELECT 1").unwrap(), TempDdl)
  assert_eq(classify_sql("CREATE TABLE t(a INTEGER)").unwrap(), Other)
  assert_eq(classify_sql("CREATE TEMP MACRO m(x) AS x").unwrap(), TempDdl)
  assert_eq(
    classify_sql("CREATE OR REPLACE TEMPORARY MACRO m() AS TABLE SELECT 1").unwrap(),
    TempDdl,
  )
  assert_eq(classify_sql("CREATE MACRO m(x) AS x").unwrap(), Other)
  assert_eq(classify_sql("SELECT 1").unwrap(), Other)
  assert_true(classify_sql("SELECT FROM") is Err(_))
}

///|
test "parse_create_table_schema extracts table name and column types" {
  match
    parse_create_table_schema("CREATE TABLE items(id BIGINT, name VARCHAR)") {
    Ok((name, cols)) => {
      assert_eq(name, "items")
      assert_eq(cols.length(), 2)
      assert_eq(cols[0].0, "id")
      assert_eq(cols[0].1, LogicalType::BigInt)
      assert_eq(cols[1].0, "name")
      assert_eq(cols[1].1, LogicalType::Varchar)
    }
    Err(err) => fail("unexpected error: " + err.message())
  }
  assert_true(parse_create_table_schema("SELECT 1") is Err(_))
}

///|
test "Database::describe_plans reports logical and physical plans without leaking ExecContext" {
  let db = Database::new()
  ignore(db.execute("SET integer_division = true"))
  ignore(db.execute("CREATE TABLE t(a INTEGER)"))
  let (logical, physical) = db.describe_plans("SELECT a / 2 FROM t")
  assert_true(logical.length() > 0)
  assert_true(physical.length() > 0)
  assert_false(active_exec_context.val.integer_division)
  let (ddl_l, ddl_p) = db.describe_plans("CREATE TABLE u(x INTEGER)")
  assert_eq(ddl_l, "DDL / Session Statement")
  assert_eq(ddl_p, "Catalog mutation")
  let (err_l, err_p) = db.describe_plans("SELECT FROM")
  assert_true(err_l.has_prefix("Parse error: "))
  assert_eq(err_p, "")
}

///|
test "describe_plans uses the transaction catalog and reports binding failures without aborting it" {
  let db = Database::new()
  assert_true(db.execute("BEGIN") is Ok(_))
  let sql = "SELECT * FROM planned_temp"
  let (error, physical) = db.describe_plans(sql)
  assert_true(error.has_prefix("Planning error: "))
  assert_true(error.contains("planned_temp"))
  assert_eq(physical, "")
  assert_true(db.execute("CREATE TEMP TABLE planned_temp(x INTEGER)") is Ok(_))
  let (logical, physical) = db.describe_plans(sql)
  assert_true(logical.contains("Scan("))
  assert_true(physical.contains("Scan("))
  assert_true(db.execute(sql) is Ok(_))
  assert_true(db.execute("ROLLBACK") is Ok(_))
}
