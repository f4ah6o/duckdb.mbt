///|
priv struct ExtRowStore {
  columns : Array[String]
  types : Array[LogicalType]
  rows : Array[Array[Scalar]]
  recorded_pushdowns : Array[ScanPushdown]
  mut scan_calls : Int32
}

///|
fn ext_test_eval_filter(row : Array[Scalar], filter : PushdownFilter) -> Bool {
  match filter {
    Compare(col, op, rhs) => {
      let lhs = row[col]
      if lhs.is_null() || rhs.is_null() {
        return false
      }
      let cmp = compare_scalars(lhs, rhs) catch { _ => return false }
      match op {
        Eq => cmp == 0
        Neq => cmp != 0
        Lt => cmp < 0
        Lte => cmp <= 0
        Gt => cmp > 0
        Gte => cmp >= 0
      }
    }
    IsNull(col) => row[col].is_null()
    IsNotNull(col) => !row[col].is_null()
    InList(col, items) => {
      let lhs = row[col]
      if lhs.is_null() {
        return false
      }
      for item in items {
        if !item.is_null() {
          let cmp = compare_scalars(lhs, item) catch { _ => continue }
          if cmp == 0 {
            return true
          }
        }
      }
      false
    }
    And(parts) => {
      for part in parts {
        if !ext_test_eval_filter(row, part) {
          return false
        }
      }
      true
    }
    Or(parts) => {
      for part in parts {
        if ext_test_eval_filter(row, part) {
          return true
        }
      }
      false
    }
  }
}

///|
fn ext_test_build_chunk(
  types : Array[LogicalType],
  rows : Array[Array[Scalar]],
) -> Result[Chunk, EngineError] {
  let cols : Array[Column] = []
  for c = 0; c < types.length(); c = c + 1 {
    let vals : Array[Scalar] = []
    for row in rows {
      vals.push(row[c])
    }
    cols.push(Column::nulls(types[c], 0).append(vals))
  }
  match Chunk::make(types, cols) {
    Ok(chunk) => Ok(chunk)
    Err(msg) => Err(EngineError::Internal(message=msg))
  }
}

///|
fn ext_test_make_table(
  catalog : String,
  schema : String,
  name : String,
  store : ExtRowStore,
  chunk_size~ : Int32 = 100,
  writable~ : Bool = false,
) -> ExternalTable {
  {
    catalog,
    schema,
    name,
    columns: store.columns,
    types: store.types,
    scan: fn(pushdown) {
      store.scan_calls = store.scan_calls + 1
      store.recorded_pushdowns.push(pushdown)
      let matched : Array[Array[Scalar]] = []
      for row in store.rows {
        let mut ok = true
        for filter in pushdown.filters {
          if !ext_test_eval_filter(row, filter) {
            ok = false
            break
          }
        }
        if ok {
          matched.push(row)
          match pushdown.limit {
            Some(lim) => if matched.length() >= lim { break }
            None => ()
          }
        }
      }
      let proj_indices = match pushdown.projected_columns {
        Some(cols) => cols
        None => Array::makei(store.columns.length(), fn(i) { i })
      }
      let proj_types : Array[LogicalType] = []
      for idx in proj_indices {
        proj_types.push(store.types[idx])
      }
      let out : Array[Chunk] = []
      let mut start = 0
      while start < matched.length() {
        let end = if start + chunk_size < matched.length() {
          start + chunk_size
        } else {
          matched.length()
        }
        let slice_rows : Array[Array[Scalar]] = []
        for r = start; r < end; r = r + 1 {
          let projected : Array[Scalar] = []
          for idx in proj_indices {
            projected.push(matched[r][idx])
          }
          slice_rows.push(projected)
        }
        match ext_test_build_chunk(proj_types, slice_rows) {
          Ok(chunk) => out.push(chunk)
          Err(err) => return Err(err)
        }
        start = end
      }
      Ok(out)
    },
    insert: if writable {
      Some(fn(chunks) {
        let mut inserted = 0L
        for chunk in chunks {
          for r = 0; r < chunk.row_count; r = r + 1 {
            let row : Array[Scalar] = []
            for c = 0; c < chunk.columns.length(); c = c + 1 {
              row.push(chunk.columns[c].value_at(r))
            }
            store.rows.push(row)
            inserted = inserted + 1L
          }
        }
        Ok(inserted)
      })
    } else {
      None
    },
  }
}

///|
fn ext_test_rows(output : QueryOutput) -> Array[Array[String]] {
  let out : Array[Array[String]] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let row : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        row.push(chunk.columns[c].value_at(r).to_duckdb_string())
      }
      out.push(row)
    }
  }
  out
}

///|
fn ext_test_assert_opt_eq(
  db : Database,
  sql : String,
) -> QueryOutput raise Error {
  let opt_out = db.with_optimizer(true).execute(sql).unwrap()
  let unopt_out = db.with_optimizer(false).execute(sql).unwrap()
  assert_eq(opt_out.names, unopt_out.names)
  assert_eq(opt_out.types, unopt_out.types)
  assert_eq(ext_test_rows(opt_out), ext_test_rows(unopt_out))
  opt_out
}

///|
fn ext_test_op_name(op : PushdownOp) -> String {
  match op {
    Eq => "Eq"
    Neq => "Neq"
    Lt => "Lt"
    Lte => "Lte"
    Gt => "Gt"
    Gte => "Gte"
  }
}

///|
fn ext_test_assert_catalog_err(
  res : Result[Unit, EngineError],
  context : String,
) -> Unit raise Error {
  match res {
    Err(EngineError::Catalog(_)) => ()
    Err(other) => fail(context + ": got " + other.category().name() + " error")
    Ok(_) => fail(context + ": unexpectedly succeeded")
  }
}

///|
fn ext_test_describe_filter(f : PushdownFilter) -> String {
  match f {
    Compare(c, op, s) =>
      "cmp(" +
      c.to_string() +
      "," +
      ext_test_op_name(op) +
      "," +
      s.to_duckdb_string() +
      ")"
    IsNull(c) => "isnull(" + c.to_string() + ")"
    IsNotNull(c) => "isnotnull(" + c.to_string() + ")"
    InList(c, vs) =>
      "in(" +
      c.to_string() +
      ",[" +
      vs.map(fn(v) { v.to_duckdb_string() }).join(",") +
      "])"
    And(fs) => "and(" + fs.map(ext_test_describe_filter).join(",") + ")"
    Or(fs) => "or(" + fs.map(ext_test_describe_filter).join(",") + ")"
  }
}

///|
fn ext_test_sample_fixture() -> (Database, ExtRowStore, ExtRowStore) {
  let db = Database::new()
  let users_store : ExtRowStore = {
    columns: ["id", "name", "active"],
    types: [LogicalType::Integer, LogicalType::Varchar, LogicalType::Boolean],
    rows: [
      [Scalar::Int(1L), Scalar::String("alice"), Scalar::Bool(true)],
      [Scalar::Int(2L), Scalar::String("bob"), Scalar::Bool(false)],
      [Scalar::Int(3L), Scalar::Null, Scalar::Bool(true)],
    ],
    recorded_pushdowns: [],
    scan_calls: 0,
  }
  let events_store : ExtRowStore = {
    columns: ["id", "user_id", "tag", "score"],
    types: [
      LogicalType::BigInt,
      LogicalType::Integer,
      LogicalType::Varchar,
      LogicalType::Double,
    ],
    rows: [
      [
        Scalar::Int(10L),
        Scalar::Int(1L),
        Scalar::String("click"),
        Scalar::Double(12.5),
      ],
      [Scalar::Int(20L), Scalar::Int(2L), Scalar::Null, Scalar::Double(42.0)],
      [
        Scalar::Int(30L),
        Scalar::Int(1L),
        Scalar::String("buy"),
        Scalar::Double(99.5),
      ],
      [
        Scalar::Int(40L),
        Scalar::Int(3L),
        Scalar::String("signup"),
        Scalar::Double(5.0),
      ],
    ],
    recorded_pushdowns: [],
    scan_calls: 0,
  }
  let users_tbl = ext_test_make_table(
    "remote",
    "main",
    "users",
    users_store,
    writable=true,
  )
  let events_tbl = ext_test_make_table(
    "remote",
    "analytics",
    "events",
    events_store,
    chunk_size=2,
  )
  let catalog : ExternalCatalog = {
    name: "remote",
    list_schemas: fn() { Ok(["main", "analytics"]) },
    list_tables: fn(schema) {
      match schema.to_lower() {
        "main" => Ok([users_tbl])
        "analytics" => Ok([events_tbl])
        _ => Ok([])
      }
    },
    lookup_table: fn(schema, table) {
      match (schema.to_lower(), table.to_lower()) {
        ("main", "users") => Ok(Some(users_tbl))
        ("analytics", "events") => Ok(Some(events_tbl))
        _ => Ok(None)
      }
    },
    on_begin: None,
    on_commit: None,
    on_rollback: None,
    execute_ddl: None,
  }
  ignore(db.attach_catalog(catalog).unwrap())
  (db, users_store, events_store)
}

///|
test "attach_catalog, detach_catalog, and reserved/duplicate catalog checks" {
  let db = Database::new()
  let empty_cat = fn(name : String) -> ExternalCatalog {
    {
      name,
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([]) },
      lookup_table: fn(_, _) { Ok(None) },
      on_begin: None,
      on_commit: None,
      on_rollback: None,
      execute_ddl: None,
    }
  }
  for reserved in ["memory", "TEMP", "System", ""] {
    ext_test_assert_catalog_err(
      db.attach_catalog(empty_cat(reserved)),
      "attach reserved " + reserved,
    )
  }
  assert_true(db.attach_catalog(empty_cat("remote")) is Ok(_))
  ext_test_assert_catalog_err(
    db.attach_catalog(empty_cat("REMOTE")),
    "attach duplicate",
  )
  assert_eq(db.attached_catalogs(), ["remote"])
  assert_true(db.attach_catalog(empty_cat("lake")) is Ok(_))
  assert_eq(db.attached_catalogs(), ["remote", "lake"])
  assert_true(db.detach_catalog("remote") is Ok(_))
  assert_eq(db.attached_catalogs(), ["lake"])
  ext_test_assert_catalog_err(db.detach_catalog("missing"), "detach missing")
}

///|
test "qualified external table resolution in FROM, JOIN, INSERT INTO, and DESCRIBE" {
  let (db, users, events) = ext_test_sample_fixture()
  ignore(
    db
    .execute(
      "CREATE TABLE local_roles (uid INTEGER, role VARCHAR); INSERT INTO local_roles VALUES (1, 'admin'), (3, 'guest')",
    )
    .unwrap(),
  )

  // DESCRIBE must resolve columns & types without scanning external rows.
  let desc = db
    .execute(
      "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM remote.analytics.events)",
    )
    .unwrap()
  assert_eq(events.scan_calls, 0)
  assert_eq(ext_test_rows(desc), [
    ["id", "BIGINT"],
    ["user_id", "INTEGER"],
    ["tag", "VARCHAR"],
    ["score", "DOUBLE"],
  ])

  // 2-part catalog.table defaults schema to main; 3-part uses explicit schema; JOIN mixes local and external.
  let joined = ext_test_assert_opt_eq(
    db, "SELECT u.id, u.name, r.role, e.tag FROM remote.users u JOIN local_roles r ON u.id = r.uid JOIN remote.analytics.events e ON e.user_id = u.id ORDER BY e.id",
  )
  assert_eq(ext_test_rows(joined), [
    ["1", "alice", "admin", "click"],
    ["1", "alice", "admin", "buy"],
    ["3", "NULL", "guest", "signup"],
  ])

  // INSERT INTO writable external table (VALUES, SELECT, BY NAME) + read-only rejection.
  ignore(
    db.execute("INSERT INTO remote.users VALUES (4, 'dave', false)").unwrap(),
  )
  ignore(
    db
    .execute("INSERT INTO remote.main.users (id, name) SELECT 5, 'eve'")
    .unwrap(),
  )
  ignore(
    db
    .execute(
      "INSERT INTO remote.users BY NAME SELECT 'frank' AS name, 6 AS id, true AS active",
    )
    .unwrap(),
  )
  assert_eq(users.rows.length(), 6)
  let tail = db
    .execute(
      "SELECT id, name, active FROM remote.users WHERE id >= 4 ORDER BY id",
    )
    .unwrap()
  assert_eq(ext_test_rows(tail), [
    ["4", "dave", "false"],
    ["5", "eve", "NULL"],
    ["6", "frank", "true"],
  ])
  match
    db.execute(
      "INSERT INTO remote.analytics.events VALUES (50, 1, 'view', 1.0)",
    ) {
    Err(EngineError::NotSupported(_)) => ()
    Err(other) =>
      fail("expected NotSupported error, got " + other.category().name())
    Ok(_) => fail("expected read-only insert error")
  }
}

///|
test "pushdown scan: predicates, flipped comparisons, InList, IsNull, limit, projection, and 0-col count(*)" {
  let (db, users, events) = ext_test_sample_fixture()

  // count(*) and constant SELECT must keep at least 1 projected column (`Chunk::make([], [])` rule).
  users.recorded_pushdowns.clear()
  let cnt = ext_test_assert_opt_eq(db, "SELECT count(*) AS c FROM remote.users")
  assert_eq(ext_test_rows(cnt), [["3"]])
  assert_eq(users.recorded_pushdowns[0].projected_columns, Some([0]))
  assert_eq(users.recorded_pushdowns[1].projected_columns, None)
  users.recorded_pushdowns.clear()
  let ones = ext_test_assert_opt_eq(db, "SELECT 1 AS k FROM remote.users")
  assert_eq(ext_test_rows(ones), [["1"], ["1"], ["1"]])
  assert_eq(users.recorded_pushdowns[0].projected_columns, Some([0]))

  // Flipped comparisons, IS NULL / IS NOT NULL, IN list, AND, plus LIMIT when all filters push down.
  events.recorded_pushdowns.clear()
  let q1 = ext_test_assert_opt_eq(
    db, "SELECT id, tag FROM remote.analytics.events WHERE 10 < id AND tag IS NOT NULL AND id IN (20, 30, 40) AND score >= 10.0 LIMIT 1",
  )
  assert_eq(ext_test_rows(q1), [["30", "buy"]])
  let p1 = events.recorded_pushdowns[0]
  assert_eq(p1.projected_columns, Some([0, 2]))
  assert_eq(p1.limit, Some(1))
  let desc1 = p1.filters.map(ext_test_describe_filter)
  assert_eq(desc1, [
    "cmp(0,Gt,10)", "isnotnull(2)", "in(0,[20,30,40])", "cmp(3,Gte,10.0)",
  ])

  // Mixed pushable + unpushable predicate (`length(tag) > 3`):
  // - pushable parts push down, unpushable stays in residual PhysicalFilter;
  // - limit must NOT be pushed below the unpushable residual filter;
  // - projected columns include `tag` (needed by residual filter) and `score` (needed by output),
  //   remapped cleanly in both PhysicalFilter and PhysicalProject!
  events.recorded_pushdowns.clear()
  let q2 = ext_test_assert_opt_eq(
    db, "SELECT score FROM remote.analytics.events WHERE 10 < id AND length(tag) > 3 LIMIT 1",
  )
  assert_eq(ext_test_rows(q2), [["5.0"]])
  let p2 = events.recorded_pushdowns[0]
  assert_eq(p2.projected_columns, Some([2, 3]))
  assert_eq(p2.limit, None)
  assert_eq(p2.filters.map(ext_test_describe_filter), ["cmp(0,Gt,10)"])

  // IS NULL pushdown + OR pushdown + optimizer=true vs false equality.
  events.recorded_pushdowns.clear()
  let q3 = ext_test_assert_opt_eq(
    db, "SELECT id FROM remote.analytics.events WHERE tag IS NULL OR id = 10 ORDER BY id",
  )
  assert_eq(ext_test_rows(q3), [["10"], ["20"]])
  let p3 = events.recorded_pushdowns[0]
  assert_eq(p3.projected_columns, Some([0]))
  assert_eq(p3.limit, None)
  assert_eq(p3.filters.map(ext_test_describe_filter), [
    "or(isnull(2),cmp(0,Eq,10))",
  ])

  // ORDER BY ... LIMIT must NOT push limit below sort.
  events.recorded_pushdowns.clear()
  let q4 = ext_test_assert_opt_eq(
    db, "SELECT id FROM remote.analytics.events WHERE id <> 20 ORDER BY id DESC LIMIT 2",
  )
  assert_eq(ext_test_rows(q4), [["40"], ["30"]])
  assert_eq(events.recorded_pushdowns[0].limit, None)

  // All PushdownOps including flipped literals (`literal op col`) plus execute_reference parity.
  events.recorded_pushdowns.clear()
  let q5 = ext_test_assert_opt_eq(
    db, "SELECT id FROM remote.analytics.events WHERE 20 <= id AND 40 > id AND 30 = id",
  )
  assert_eq(ext_test_rows(q5), [["30"]])
  assert_eq(
    events.recorded_pushdowns[0].filters.map(ext_test_describe_filter),
    ["cmp(0,Gte,20)", "cmp(0,Lt,40)", "cmp(0,Eq,30)"],
  )
  let q5_ref = db
    .execute_reference(
      "SELECT id FROM remote.analytics.events WHERE 20 <= id AND 40 > id AND 30 = id",
    )
    .unwrap()
  assert_eq(ext_test_rows(q5_ref), [["30"]])
  events.recorded_pushdowns.clear()
  ignore(
    ext_test_assert_opt_eq(
      db, "SELECT id FROM remote.analytics.events WHERE id <= 30 AND 10 <> id AND id < 40",
    ),
  )
  assert_eq(
    events.recorded_pushdowns[0].filters.map(ext_test_describe_filter),
    ["cmp(0,Lte,30)", "cmp(0,Neq,10)", "cmp(0,Lt,40)"],
  )

  // Verify LogicalPlan::describe and PhysicalPlan::describe surface ExternalScan details.
  let logical = plan_select(
    db,
    match
      parse_sql_with(
        "SELECT tag FROM remote.analytics.events WHERE id >= 20 LIMIT 2", false,
      ) {
      Ok(Select(s)) => s
      _ => fail("expected select")
    },
  )
  assert_true(
    logical.describe().contains("ExternalScan(remote.analytics.events"),
  )
  let phys = optimize_physical(compile_physical(logical))
  let pdesc = phys.describe()
  assert_true(pdesc.contains("ExternalScan(remote.analytics.events"))
  assert_true(pdesc.contains("cols=[2]"))
  assert_true(pdesc.contains("limit=2"))
}

///|
test "QueryStream pulls external chunks incrementally and honors CancelToken" {
  let (db, _, _) = ext_test_sample_fixture()
  let cancel = CancelToken::new()
  let stream = db
    .open_query(
      "SELECT id, tag FROM remote.analytics.events ORDER BY id",
      cancel=Some(cancel),
    )
    .unwrap()
  // Note: ORDER BY buffers sorted relation, whereas non-ORDER BY lazy external streams chunk-by-chunk.
  let c0 = stream.next_chunk().unwrap()
  assert_eq(c0.row_count, 4)

  // Direct external scan streams vector_size batches lazily.
  let small_db = Database::with_vector_size(1)
  let (_, _, store2) = ext_test_sample_fixture()
  ignore(
    small_db
    .attach_catalog({
      name: "remote",
      list_schemas: fn() { Ok(["analytics"]) },
      list_tables: fn(_) { Ok([]) },
      lookup_table: fn(_, _) {
        Ok(
          Some(
            ext_test_make_table(
              "remote",
              "analytics",
              "events",
              store2,
              chunk_size=2,
            ),
          ),
        )
      },
      on_begin: None,
      on_commit: None,
      on_rollback: None,
      execute_ddl: None,
    })
    .unwrap(),
  )
  let tok = CancelToken::new()
  let ext_stream = small_db
    .open_query(
      "SELECT id, score FROM remote.analytics.events WHERE id >= 10",
      cancel=Some(tok),
    )
    .unwrap()
  let first = ext_stream.next_chunk().unwrap()
  assert_eq(first.row_count, 1)
  assert_eq(first.columns[0].value_at(0).to_duckdb_string(), "10")
  tok.cancel()
  let interrupted = try {
    ignore(ext_stream.next_chunk())
    false
  } catch {
    EngineError::Interrupted(_) => true
    _ => false
  }
  assert_true(interrupted)
}

///|
test "duckdb_schemas, duckdb_tables, duckdb_views, current_database, and Quack v3 introspection queries" {
  let (db, _, _) = ext_test_sample_fixture()
  ignore(
    db
    .execute(
      "CREATE TABLE items (id INTEGER PRIMARY KEY, label VARCHAR NOT NULL)",
    )
    .unwrap(),
  )
  ignore(
    db
    .execute("CREATE VIEW item_labels AS SELECT id, label FROM items")
    .unwrap(),
  )

  assert_eq(
    ext_test_rows(
      db
      .execute("SELECT current_database(), typeof(current_database())")
      .unwrap(),
    ),
    [["memory", "VARCHAR"]],
  )

  let schemas = db
    .execute(
      "SELECT oid, database_name, schema_name, parent_schema_oid FROM duckdb_schemas() ORDER BY oid",
    )
    .unwrap()
  assert_eq(ext_test_rows(schemas), [
    ["1", "memory", "main", "NULL"],
    ["2", "temp", "main", "NULL"],
    ["3", "remote", "main", "NULL"],
    ["4", "remote", "analytics", "NULL"],
  ])

  // Upstream Quack v3 recursive schema_tree query.
  let schema_tree = db
    .execute(
      "WITH RECURSIVE schema_tree AS (SELECT oid, database_name, [schema_name] AS schema_path FROM duckdb_schemas() WHERE parent_schema_oid IS NULL UNION ALL SELECT child.oid, child.database_name, list_append(tree.schema_path, child.schema_name) FROM duckdb_schemas() child JOIN schema_tree tree ON child.parent_schema_oid = tree.oid) SELECT oid, database_name, schema_path, current_database() AS cur FROM schema_tree ORDER BY oid",
    )
    .unwrap()
  assert_eq(ext_test_rows(schema_tree), [
    ["1", "memory", "[main]", "memory"],
    ["2", "temp", "[main]", "memory"],
    ["3", "remote", "[main]", "memory"],
    ["4", "remote", "[analytics]", "memory"],
  ])

  // Upstream Quack v3 catalog UNION ALL query over duckdb_tables() & duckdb_views().
  let objects = db
    .execute(
      "SELECT schema_oid, sql, 'table' AS kind FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name, 'view' AS kind FROM duckdb_views() ORDER BY kind, schema_oid, sql",
    )
    .unwrap()
  assert_eq(ext_test_rows(objects), [
    [
      "1", "CREATE TABLE items(id INTEGER PRIMARY KEY, label VARCHAR NOT NULL);",
      "table",
    ],
    [
      "3", "CREATE TABLE users(id INTEGER, \"name\" VARCHAR, active BOOLEAN);", "table",
    ],
    [
      "4", "CREATE TABLE events(id BIGINT, user_id INTEGER, tag VARCHAR, score DOUBLE);",
      "table",
    ],
    ["1", "item_labels", "view"],
  ])

  let views = db
    .execute("SELECT schema_oid, view_name, sql FROM duckdb_views()")
    .unwrap()
  assert_eq(views.names, ["schema_oid", "view_name", "sql"])
  assert_eq(views.types, [
    LogicalType::BigInt,
    LogicalType::Varchar,
    LogicalType::Varchar,
  ])
  assert_true(ext_test_rows(views)[0][2].contains("CREATE VIEW item_labels"))
}

///|
test "narrowing cast pushdown does not suppress Conversion errors and widening casts still push down" {
  let db = Database::new()
  let nums_store : ExtRowStore = {
    columns: ["id", "big_i", "small_s"],
    types: [LogicalType::Integer, LogicalType::Integer, LogicalType::SmallInt],
    rows: [
      [Scalar::Int(1L), Scalar::Int(1L), Scalar::Int(10L)],
      [Scalar::Int(2L), Scalar::Int(100000L), Scalar::Int(20L)],
    ],
    recorded_pushdowns: [],
    scan_calls: 0,
  }
  let nums_tbl = ext_test_make_table("ext", "main", "nums", nums_store)
  ignore(
    db
    .attach_catalog({
      name: "ext",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([nums_tbl]) },
      lookup_table: fn(_, _) { Ok(Some(nums_tbl)) },
      on_begin: None,
      on_commit: None,
      on_rollback: None,
      execute_ddl: None,
    })
    .unwrap(),
  )
  // Narrowing cast Integer -> SmallInt must stay in residual filter so 100000 raises Conversion.
  let narrow_sql = "SELECT id FROM ext.nums WHERE CAST(big_i AS SMALLINT) = 1::SMALLINT"
  match db.with_optimizer(true).execute(narrow_sql) {
    Err(EngineError::Conversion(_)) => ()
    Err(other) =>
      fail(
        "expected Conversion error under optimizer=true, got " +
        other.category().name(),
      )
    Ok(_) => fail("narrowing cast suppressed Conversion error under optimizer")
  }
  match db.with_optimizer(false).execute(narrow_sql) {
    Err(EngineError::Conversion(_)) => ()
    Err(other) =>
      fail(
        "expected Conversion error under optimizer=false, got " +
        other.category().name(),
      )
    Ok(_) => fail("expected Conversion error under optimizer=false")
  }
  // Lossless widening cast SmallInt -> Integer DOES push down cleanly.
  nums_store.recorded_pushdowns.clear()
  let wide = ext_test_assert_opt_eq(
    db, "SELECT id FROM ext.nums WHERE CAST(small_s AS INTEGER) = 10",
  )
  assert_eq(ext_test_rows(wide), [["1"]])
  assert_eq(
    nums_store.recorded_pushdowns[0].filters.map(ext_test_describe_filter),
    ["cmp(2,Eq,10)"],
  )
}

///|
test "quoted identifiers with dots, qualified DROP/ALTER routing, and ExternalCatalog.execute_ddl" {
  let db = Database::new()
  // Quoted table/schema/column names containing `.` stay intact without splitting on `.`.
  ignore(
    db
    .execute(
      "CREATE TABLE \"a.b\" (x INT); INSERT INTO \"a.b\" VALUES (42); UPDATE \"a.b\" SET \"a.b\".x = 99; DELETE FROM \"a.b\" WHERE x = 0",
    )
    .unwrap(),
  )
  assert_eq(
    ext_test_rows(db.execute("SELECT \"a.b\".x FROM \"a.b\"").unwrap()),
    [["99"]],
  )
  ignore(db.execute("DROP TABLE \"a.b\"").unwrap())
  match db.execute("SELECT * FROM \"a.b\"") {
    Err(EngineError::Catalog(_)) => ()
    _ => fail("expected Catalog after DROP TABLE \"a.b\"")
  }

  let ddl_calls : Array[String] = []
  let tx_events : Array[String] = []
  let dotted_store : ExtRowStore = {
    columns: ["v"],
    types: [LogicalType::Integer],
    rows: [[Scalar::Int(7L)]],
    recorded_pushdowns: [],
    scan_calls: 0,
  }
  let dotted_tbl = ext_test_make_table("ext", "s.1", "t.2", dotted_store)
  ignore(
    db
    .attach_catalog({
      name: "ext",
      list_schemas: fn() { Ok(["s.1"]) },
      list_tables: fn(_) { Ok([dotted_tbl]) },
      lookup_table: fn(s, t) {
        if s == "s.1" && t == "t.2" {
          Ok(Some(dotted_tbl))
        } else {
          Ok(None)
        }
      },
      on_begin: Some(fn() {
        tx_events.push("begin")
        Ok(())
      }),
      on_commit: Some(fn() {
        tx_events.push("commit")
        Ok(())
      }),
      on_rollback: Some(fn() {
        tx_events.push("rollback")
        Ok(())
      }),
      execute_ddl: Some(fn(sql) {
        ddl_calls.push(sql)
        Ok(())
      }),
    })
    .unwrap(),
  )
  assert_eq(
    ext_test_rows(db.execute("SELECT v FROM ext.\"s.1\".\"t.2\"").unwrap()),
    [["7"]],
  )
  // Qualified ALTER TABLE ... ADD routes cleanly to NotSupported instead of Parse error.
  match db.execute("ALTER TABLE ext.t ADD COLUMN c INTEGER") {
    Err(EngineError::NotSupported(_)) => ()
    Err(other) =>
      fail(
        "expected NotSupported for ALTER TABLE ext.t ADD, got " +
        other.category().name(),
      )
    Ok(_) => fail("expected NotSupported for ALTER TABLE ext.t ADD")
  }
  // Qualified UPDATE/DELETE reject external tables with NotSupported cleanly.
  for
    stmt in [
      "UPDATE ext.\"s.1\".\"t.2\" SET v = 1", "DELETE FROM ext.\"s.1\".\"t.2\"",
    ] {
    match db.execute(stmt) {
      Err(EngineError::NotSupported(_)) => ()
      Err(other) =>
        fail(
          "expected NotSupported for " +
          stmt +
          ", got " +
          other.category().name(),
        )
      Ok(_) => fail("expected NotSupported for " + stmt)
    }
  }
  // DROP TABLE / ALTER COLUMN / DROP VIEW route to ExternalCatalog.execute_ddl inside tx.
  ignore(
    db
    .execute(
      "BEGIN; DROP TABLE IF EXISTS ext.\"s.1\".\"t.2\"; DROP VIEW ext.v; ALTER TABLE ext.t ALTER COLUMN c TYPE BIGINT USING (c::BIGINT); COMMIT",
    )
    .unwrap(),
  )
  assert_eq(tx_events, ["begin", "commit"])
  assert_eq(ddl_calls.length(), 3)
  assert_true(ddl_calls[0].contains("DROP TABLE IF EXISTS"))
  assert_true(ddl_calls[1].contains("DROP VIEW"))
  assert_true(ddl_calls[2].contains("ALTER TABLE"))
  assert_true(ddl_calls[2].contains("USING (c::BIGINT)"))

  // Without execute_ddl, qualified DROP TABLE raises NotSupported (not Parse error).
  ignore(
    db
    .attach_catalog({
      name: "ro",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([]) },
      lookup_table: fn(_, _) { Ok(None) },
      on_begin: None,
      on_commit: None,
      on_rollback: None,
      execute_ddl: None,
    })
    .unwrap(),
  )
  match db.execute("DROP TABLE ro.t") {
    Err(EngineError::NotSupported(_)) => ()
    Err(other) =>
      fail(
        "expected NotSupported for DROP TABLE ro.t, got " +
        other.category().name(),
      )
    Ok(_) => fail("expected NotSupported for DROP TABLE ro.t")
  }
}

///|
test "introspection quoting, TEMP objects, GENERATED ALWAYS AS, view comments, and external validation" {
  let db = Database::new()
  let conn = db.connect()
  ignore(
    conn
    .execute(
      "CREATE TABLE qt(\"user\" INT, \"column\" INT, \"cast\" INT, \"check\" INT, \"index\" INT, \"type\" INT, \"references\" INT, \"order\" INT, \"asc\" INT, \"desc\" INT, \"into\" INT, \"exists\" INT, \"between\" INT, \"like\" INT, \"having\" INT, \"join\" INT, \"window\" INT, \"over\" INT, \"partition\" INT, \"collate\" INT, \"temp\" INT, \"temporary\" INT, \"sequence\" INT, \"enum\" INT)",
    )
    .unwrap(),
  )
  let qt_sql = ext_test_rows(
      conn
      .execute("SELECT sql FROM duckdb_tables() WHERE table_name = 'qt'")
      .unwrap(),
    )[0][0]
  for
    kw in [
      "\"user\"", "\"column\"", "\"cast\"", "\"check\"", "\"index\"", "\"type\"",
      "\"references\"", "\"order\"", "\"asc\"", "\"desc\"", "\"into\"", "\"exists\"",
      "\"between\"", "\"like\"", "\"having\"", "\"join\"", "\"window\"", "\"over\"",
      "\"partition\"", "\"collate\"", "\"temp\"", "\"temporary\"", "\"sequence\"",
      "\"enum\"",
    ] {
    assert_true(qt_sql.contains(kw))
  }

  ignore(
    conn
    .execute(
      "CREATE TABLE pg (a INTEGER, g AS (a + 1)); CREATE TEMP TABLE tt (x INT); CREATE TEMP VIEW tv AS SELECT '-- lit' AS s -- trailing comment",
    )
    .unwrap(),
  )
  let pg_sql = ext_test_rows(
      conn
      .execute("SELECT sql FROM duckdb_tables() WHERE table_name = 'pg'")
      .unwrap(),
    )[0][0]
  assert_true(pg_sql.contains("GENERATED ALWAYS AS"))
  let temp_tbl_row = ext_test_rows(
      conn
      .execute(
        "SELECT database_name, schema_oid, temporary, sql FROM duckdb_tables() WHERE table_name = 'tt'",
      )
      .unwrap(),
    )[0]
  assert_eq(temp_tbl_row, [
    "temp", "2", "true", "CREATE TEMP TABLE tt(x INTEGER);",
  ])
  let temp_view_row = ext_test_rows(
      conn
      .execute(
        "SELECT database_name, schema_oid, temporary, sql FROM duckdb_views() WHERE view_name = 'tv'",
      )
      .unwrap(),
    )[0]
  assert_eq(temp_view_row, [
    "temp", "2", "true", "CREATE TEMP VIEW tv AS SELECT '-- lit' AS s;",
  ])
  // table_oid and view_oid never collide.
  let overlap = ext_test_rows(
    conn
    .execute(
      "SELECT count(*) FROM duckdb_tables() t JOIN duckdb_views() v ON t.table_oid = v.view_oid",
    )
    .unwrap(),
  )
  assert_eq(overlap, [["0"]])

  // Malformed ExternalTable schema (columns/types mismatch) and malformed chunk are rejected cleanly.
  let bad_cols_tbl : ExternalTable = {
    catalog: "bad",
    schema: "main",
    name: "cols_mismatch",
    columns: ["a", "b"],
    types: [LogicalType::Integer],
    scan: fn(_) { Ok([]) },
    insert: None,
  }
  let bad_slice_tbl : ExternalTable = {
    catalog: "bad",
    schema: "main",
    name: "bad_chunk",
    columns: ["a"],
    types: [LogicalType::Integer],
    scan: fn(_) {
      let col = Column::nulls(LogicalType::Integer, 2)
      let malformed : Chunk = {
        types: [LogicalType::Integer],
        columns: [col],
        row_count: 5,
      }
      Ok([malformed])
    },
    insert: None,
  }
  let bad_zero_tbl : ExternalTable = {
    catalog: "bad",
    schema: "main",
    name: "bad_zero_chunk",
    columns: ["a"],
    types: [LogicalType::Integer],
    scan: fn(_) {
      let wrong_col = Column::nulls(LogicalType::Varchar, 0)
      let malformed_zero : Chunk = {
        types: [LogicalType::Varchar],
        columns: [wrong_col],
        row_count: 0,
      }
      Ok([malformed_zero])
    },
    insert: None,
  }
  ignore(
    db
    .attach_catalog({
      name: "bad",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([]) },
      lookup_table: fn(_, t) {
        if t == "cols_mismatch" {
          Ok(Some(bad_cols_tbl))
        } else if t == "bad_chunk" {
          Ok(Some(bad_slice_tbl))
        } else if t == "bad_zero_chunk" {
          Ok(Some(bad_zero_tbl))
        } else {
          Ok(None)
        }
      },
      on_begin: None,
      on_commit: None,
      on_rollback: None,
      execute_ddl: None,
    })
    .unwrap(),
  )
  match db.execute("SELECT * FROM bad.cols_mismatch") {
    Err(EngineError::Internal(_)) => ()
    Err(other) =>
      fail(
        "expected Internal for cols/types mismatch, got " +
        other.category().name(),
      )
    Ok(_) => fail("expected Internal for cols/types mismatch")
  }
  match db.execute("SELECT * FROM bad.bad_chunk") {
    Err(EngineError::Internal(_)) => ()
    Err(other) =>
      fail(
        "expected Internal for bad chunk slice, got " + other.category().name(),
      )
    Ok(_) => fail("expected Internal for bad chunk slice")
  }
  // QueryStream::open_query -> next_chunk() must also validate 0-row and negative-row chunks.
  for tbl_name in ["bad_chunk", "bad_zero_chunk"] {
    let st = db.open_query("SELECT * FROM bad." + tbl_name).unwrap()
    let got_internal = try {
      ignore(st.next_chunk())
      false
    } catch {
      EngineError::Internal(_) => true
      _ => false
    }
    assert_true(got_internal)
  }

  // Nested block comment inside CREATE VIEW preserves valid trailing SQL/comments cleanly.
  ignore(
    conn
    .execute(
      "CREATE VIEW nested_c AS SELECT /* outer /* inner */ -- still inside */ 1 AS v -- end",
    )
    .unwrap(),
  )
  let nested_sql = ext_test_rows(
      conn
      .execute("SELECT sql FROM duckdb_views() WHERE view_name = 'nested_c'")
      .unwrap(),
    )[0][0]
  assert_eq(
    nested_sql, "CREATE VIEW nested_c AS SELECT /* outer /* inner */ -- still inside */ 1 AS v;",
  )
}
