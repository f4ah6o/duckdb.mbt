///|
/// LIST_UNIQUE / ARRAY_UNIQUE, pinned against the libduckdb 2.0.1 oracle.
///
/// The function answers the number of DISTINCT non-NULL elements as UBIGINT: a NULL list is
/// NULL, an empty list and a list of only NULLs are 0, and a NULL element never counts.
/// Distinctness is value equality (NaN equals NaN), the same key DISTINCT and the set
/// operations use.
///
/// A wrong arity and a non-LIST argument are BINDER errors, because DuckDB's binder has no
/// such overload; three `statement error` steps in list_unique.test cover exactly those
/// shapes, so a NotSupported here would turn the refusal they want into an unjudged pass.

///|
/// Run one statement and render its result as canonical text, or its error category.
fn list_unique_run(db : Database, sql : String) -> String {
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
test "list_unique: distinct non-NULL elements, pinned against 2.0.1" {
  let db = Database::new()
  inspect(
    list_unique_run(db, "select list_unique([1, 1, 2, 2, 2, 3])"),
    content="3",
  )
  inspect(
    list_unique_run(
      db, "select list_unique([1, 1, NULL, 2, 2, 2, 3, NULL, NULL])",
    ),
    content="3",
  )
  inspect(
    list_unique_run(db, "select list_unique([1, 1, -5, 10, 10, 2])"),
    content="4",
  )
  inspect(
    list_unique_run(db, "select list_unique(['a', 'b', 'a'])"),
    content="2",
  )
  // A NULL list answers NULL; an empty list, and a list holding only NULLs, answer 0.
  inspect(list_unique_run(db, "select list_unique(NULL)"), content="NULL")
  inspect(list_unique_run(db, "select list_unique([])"), content="0")
  inspect(list_unique_run(db, "select list_unique([NULL])"), content="0")
  // NaN equals NaN for distinctness, so the two NaNs collapse into one element.
  inspect(
    list_unique_run(
      db, "select list_unique([1::double, 'nan'::double, 'nan'::double])",
    ),
    content="2",
  )
  // The declared result type is UBIGINT, not BIGINT (oracle: typeof is UBIGINT).
  inspect(
    list_unique_run(db, "select typeof(list_unique([1, 2]))"),
    content="UBIGINT",
  )
  inspect(
    list_unique_run(db, "select array_unique([1, 2, 2, NULL])"),
    content="2",
  )
}

///|
test "list_unique: a wrong arity or a non-LIST argument is a BINDER error" {
  let db = Database::new()
  // The three shapes list_unique.test marks as `statement error`.
  inspect(list_unique_run(db, "select list_unique()"), content="ERROR[binder]")
  inspect(
    list_unique_run(db, "select list_unique([1, 2], 2)"),
    content="ERROR[binder]",
  )
  inspect(
    list_unique_run(db, "select list_unique(NULL::tinyint)"),
    content="ERROR[binder]",
  )
  inspect(
    list_unique_run(db, "select list_unique('a')"),
    content="ERROR[binder]",
  )
  inspect(list_unique_run(db, "select array_unique()"), content="ERROR[binder]")
}
