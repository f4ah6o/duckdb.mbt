///|
/// Run one statement and render its result as canonical text, or its error category.
fn struct_cast_run(db : Database, sql : String) -> String {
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
/// STRUCT-to-STRUCT casts pair fields BY NAME, measured on 2.0.1.
///
/// The target declares the result's order, a source field the target does not name is dropped,
/// a target field the source does not have is NULL, and a target whose names share NOTHING with
/// the source is DuckDB's Binder error ("must have at least one matching member") rather than an
/// all-NULL struct. Each name-matched field goes through the ordinary scalar cast, so an
/// out-of-range field is the oracle's Conversion error, and TRY_CAST nulls only the failing
/// FIELD (not the whole struct).
test "struct cast: by-name pairing and conversions" {
  let db = Database::new()
  inspect(
    struct_cast_run(db, "SELECT {'a': 1, 'b': 2}::STRUCT(b INTEGER, a INTEGER)"),
    content="{'b': 2, 'a': 1}",
  )
  inspect(
    struct_cast_run(db, "SELECT {'a': 1, 'b': 2}::STRUCT(a INTEGER)"),
    content="{'a': 1}",
  )
  inspect(
    struct_cast_run(db, "SELECT {'a': 1}::STRUCT(a INTEGER, b INTEGER)"),
    content="{'a': 1, 'b': NULL}",
  )
  inspect(
    struct_cast_run(db, "SELECT {'a': 1}::STRUCT(z INTEGER)"),
    content="ERROR[binder]",
  )
  // A field conversion is the ordinary cast: DECIMAL 1.5 rounds to INTEGER 2, and 100000 does
  // not fit SMALLINT.
  inspect(
    struct_cast_run(db, "SELECT {'a': 1.5}::STRUCT(a INTEGER)"),
    content="{'a': 2}",
  )
  inspect(
    struct_cast_run(db, "SELECT {'a': 100000}::STRUCT(a SMALLINT)"),
    content="ERROR[conversion]",
  )
  // A NULL struct stays NULL, and a nested struct is paired by name at every level.
  inspect(
    struct_cast_run(db, "SELECT NULL::STRUCT(a INTEGER)::STRUCT(a BIGINT)"),
    content="NULL",
  )
  inspect(
    struct_cast_run(
      db, "SELECT {'x': {'a': 1, 'b': 2}}::STRUCT(x STRUCT(b INTEGER, a INTEGER))",
    ),
    content="{'x': {'b': 2, 'a': 1}}",
  )
  // TRY_CAST nulls only the field that could not be converted, keeping the others.
  let _ = struct_cast_run(
    db, "CREATE TABLE structs(s STRUCT(a INTEGER, b TINYINT))",
  )
  let _ = struct_cast_run(
    db, "INSERT INTO structs VALUES ({'a': 100000, 'b': 1})",
  )
  inspect(
    struct_cast_run(
      db, "SELECT TRY_CAST(s AS STRUCT(b BIGINT, a SMALLINT)) FROM structs",
    ),
    content="{'b': 1, 'a': NULL}",
  )
  inspect(
    struct_cast_run(db, "SELECT CAST(s AS STRUCT(z INTEGER)) FROM structs"),
    content="ERROR[binder]",
  )
}

///|
/// An untyped NULL in a VALUES row casts to a TUPLE column as SQL NULL, the same rule the LIST, MAP
/// and STRUCT targets already follow.
///
/// Measured on 2.0.1: a VALUES list holding `(1, 'x')` in one row and a bare NULL in another
/// unifies the column to TUPLE(INTEGER, VARCHAR), and the bare row stores NULL of that type.
test "cast: an untyped NULL into a TUPLE column stores NULL" {
  let db = Database::new()
  inspect(
    struct_cast_run(
      db, "SELECT r IS NULL, typeof(r) FROM (VALUES (1, (1, 'x')), (2, NULL)) t(id, r)",
    ),
    content="false | TUPLE(INTEGER, VARCHAR)\ntrue | TUPLE(INTEGER, VARCHAR)",
  )
}
