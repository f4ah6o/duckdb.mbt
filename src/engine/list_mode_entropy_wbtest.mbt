///|
/// `list_mode(list)` and `list_entropy(list)`, pinned against the local `duckdb` CLI (v2.0.0).
///
/// The corpus step that needs them (mode_rewrite.test) is the judged authority and reads
/// `list_mode(values)::VARCHAR` and `round(list_entropy(values), 6)::VARCHAR` over
/// `['nan'::DOUBLE, 'nan'::DOUBLE, 'nan'::DOUBLE, 1.0, 1.0]`; the rules below are the wider
/// measurements that shaped the implementation.

///|
/// Run one statement and render its result as canonical text, or its error category.
fn list_mode_run(db : Database, sql : String) -> String {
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
test "list_mode: the most frequent value, first occurrence on a tie, element type" {
  let db = Database::new()
  inspect(list_mode_run(db, "select list_mode([1, 2, 1])"), content="1")
  inspect(
    list_mode_run(db, "select typeof(list_mode([1, 2, 1]))"),
    content="INTEGER",
  )
  // A tie keeps the FIRST occurrence: 2 comes before 3, and 1 comes before 2.
  inspect(list_mode_run(db, "select list_mode([2, 1])"), content="2")
  inspect(list_mode_run(db, "select list_mode([1, 2, 2, 3, 3])"), content="2")
  inspect(list_mode_run(db, "select list_mode([1, 2, 1, 2])"), content="1")
  // The element type is kept, including TINYINT and a decimal list.
  inspect(
    list_mode_run(
      db, "select typeof(list_mode([1::TINYINT, 2::TINYINT, 1::TINYINT]))",
    ),
    content="TINYINT",
  )
  inspect(
    list_mode_run(db, "select list_mode([1.5::DECIMAL(2,1), 2.5, 1.5])"),
    content="1.5",
  )
  // VARCHAR and BOOLEAN lists keep their values.
  inspect(list_mode_run(db, "select list_mode(['a', 'b', 'a'])"), content="a")
  inspect(
    list_mode_run(db, "select list_mode([true, false, true])"),
    content="true",
  )
}

///|
test "list_mode: NULL rules and the empty list" {
  let db = Database::new()
  inspect(list_mode_run(db, "select list_mode([]::INT[])"), content="NULL")
  inspect(
    list_mode_run(db, "select list_mode([NULL::INT, NULL::INT])"),
    content="NULL",
  )
  // NULL elements are ignored, not counted as a value.
  inspect(list_mode_run(db, "select list_mode([NULL::INT, 1, 1])"), content="1")
  // A NULL LIST is NULL; a non-LIST argument is DuckDB's Binder rejection.
  inspect(list_mode_run(db, "select list_mode(NULL)"), content="NULL")
  inspect(list_mode_run(db, "select list_mode(42)"), content="ERROR[binder]")
  inspect(list_mode_run(db, "select list_mode('abc')"), content="ERROR[binder]")
}

///|
/// Every NaN is one bucket and -0.0 shares 0.0's, exactly like the MODE aggregate; the corpus
/// step depends on the first rule (`list_mode(...)` over three NaNs is `nan`).
test "list_mode: the aggregate's bucket rule decides NaN and -0.0" {
  let db = Database::new()
  inspect(
    list_mode_run(
      db, "select list_mode(['nan'::DOUBLE, 'nan'::DOUBLE, 'nan'::DOUBLE, 1.0, 1.0])::VARCHAR",
    ),
    content="nan",
  )
  inspect(
    list_mode_run(
      db, "select list_mode([0.0::DOUBLE, -0.0::DOUBLE, 0.0::DOUBLE])",
    ),
    content="0",
  )
}

///|
test "list_entropy: base-2 Shannon entropy of the element frequencies" {
  let db = Database::new()
  inspect(
    list_mode_run(db, "select typeof(list_entropy([1, 2, 1]))"),
    content="DOUBLE",
  )
  // The measured 2.0.0 values; {3,2} and {2,1} also pin the summation arrangement (the last
  // bit differs from the textbook form).
  inspect(
    list_mode_run(db, "select printf('%.17g', list_entropy([1, 1, 1, 2, 2]))"),
    content="0.97095059445466869",
  )
  inspect(
    list_mode_run(db, "select printf('%.17g', list_entropy([1, 2, 1]))"),
    content="0.91829583405448933",
  )
  // The canonical text of a DOUBLE is its value without a forced fraction (the corpus reads
  // this function through `round(..., 6)`, which does render the fraction).
  inspect(list_mode_run(db, "select list_entropy([1, 2])"), content="1")
  // One value, an empty list and an all-NULL list answer 0.0; a NULL list answers NULL.
  inspect(list_mode_run(db, "select list_entropy([7])"), content="0")
  inspect(list_mode_run(db, "select list_entropy([]::INT[])"), content="0")
  inspect(
    list_mode_run(db, "select list_entropy([NULL::INT, NULL::INT])"),
    content="0",
  )
  inspect(list_mode_run(db, "select list_entropy(NULL)"), content="NULL")
  inspect(list_mode_run(db, "select list_entropy(42)"), content="ERROR[binder]")
}

///|
/// The corpus cells: `nan` and `0.970951`. This is the judged step, so it is pinned as text.
test "list_mode/list_entropy: the corpus mode_rewrite cells" {
  let db = Database::new()
  inspect(
    list_mode_run(
      db, "SELECT list_mode(values)::VARCHAR, round(list_entropy(values), 6)::VARCHAR FROM (VALUES (['nan'::DOUBLE, 'nan'::DOUBLE, 'nan'::DOUBLE, 1.0, 1.0])) t(values)",
    ),
    content="nan | 0.970951",
  )
}

///|
/// Both execution routes answer the same value for a list built by the plan and by the
/// AST-walking reference path.
test "list_mode/list_entropy: both execution routes agree" {
  let db = Database::new()
  for
    sql in [
      "SELECT list_mode([1, 2, 1]), list_entropy([1, 2, 1])", "SELECT list_mode(['nan'::DOUBLE, 'nan'::DOUBLE, 1.0])::VARCHAR, round(list_entropy(['nan'::DOUBLE, 'nan'::DOUBLE, 1.0]), 6)",
    ] {
    let planned = list_mode_run(db, sql)
    let reference = match db.execute_reference(sql) {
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
        rows.join("\n")
      }
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}
