///|
/// Run one statement and render its result as canonical text, or its error category.
fn collation_run(db : Database, sql : String) -> String {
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
/// COLLATE's measured semantics on 2.0.1: NOCASE is the SIMPLE LOWERCASE mapping the `lower()`
/// table already carries (so it is Unicode-aware, not ASCII-only), NOACCENT strips accents
/// without folding case, NFC composes, chains apply in written order, and the collation
/// propagates through `||` into a comparison. A name the oracle does not have is a Catalog
/// error; a non-VARCHAR operand and two different collations are Binder errors.
test "collate compares and groups with the oracle's fold" {
  let db = Database::new()
  inspect(collation_run(db, "SELECT 'a' COLLATE NOCASE = 'A'"), content="true")
  inspect(
    collation_run(db, "SELECT 'é' COLLATE NOCASE = 'É'"),
    content="true",
  )
  // The oracle's simple mapping: dotted capital I folds to i, capital sharp S to ß, and
  // alpha-sigma is equal to sigma but not to final sigma. Full case folding would differ.
  inspect(
    collation_run(
      db, "SELECT 'İ' COLLATE NOCASE = 'i', 'ẞ' COLLATE NOCASE = 'ß', 'Σ' COLLATE NOCASE = 'ς', 'Σ' COLLATE NOCASE = 'σ'",
    ),
    content="true | true | false | true",
  )
  inspect(
    collation_run(db, "SELECT 'ß' COLLATE NOCASE = 'SS'"),
    content="false",
  )
  inspect(
    collation_run(
      db, "SELECT 'Ä' COLLATE NOACCENT = 'A', 'a' COLLATE NOACCENT = 'A'",
    ),
    content="true | false",
  )
  inspect(
    collation_run(db, "SELECT 'e' || chr(769) COLLATE NFC = 'é'"),
    content="true",
  )
  inspect(
    collation_run(
      db, "SELECT 'e' COLLATE NOACCENT.NFC = 'é', 'é' COLLATE NFC.NOCASE = 'É'",
    ),
    content="true | true",
  )
  inspect(
    collation_run(db, "SELECT 'a' || 'B' COLLATE NOCASE = 'Ab'"),
    content="true",
  )
  inspect(
    collation_run(
      db, "SELECT s COLLATE NOCASE AS s, count(*) FROM (VALUES ('a'), ('A'), ('b')) v(s) GROUP BY ALL ORDER BY 1",
    ),
    content="a | 2\nb | 1",
  )
  inspect(
    collation_run(
      db, "SELECT s FROM (VALUES ('b'),('A'),('a'),('B')) t(s) ORDER BY s COLLATE NOCASE DESC",
    ),
    content="b\nB\nA\na",
  )
  inspect(
    collation_run(db, "SELECT 'a' COLLATE idontexist = 'A'"),
    content="ERROR[catalog]",
  )
  inspect(collation_run(db, "SELECT 1 COLLATE NOCASE"), content="ERROR[binder]")
  inspect(
    collation_run(db, "SELECT 'a' COLLATE NOCASE = 'A' COLLATE NFC"),
    content="ERROR[binder]",
  )
  // DISTINCT over a collated expression would deduplicate differently; it is refused by name
  // rather than answering the binary-collation rows.
  inspect(
    collation_run(
      db, "SELECT DISTINCT s COLLATE NOCASE FROM (VALUES ('A'),('a')) t(s)",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// HAVING filters grouped rows after the aggregate. The first three answers are the ones the
/// upstream group_by_all_having.test records; the fourth is DuckDB's rule that a column HAVING
/// names is ADDED to GROUP BY ALL's inferred set.
test "having filters groups and extends group by all" {
  let db = Database::new()
  inspect(
    collation_run(
      db, "SELECT * FROM (SELECT 1) t0(c0) GROUP BY c0 HAVING c0 > 0",
    ),
    content="1",
  )
  inspect(
    collation_run(
      db, "SELECT c0 FROM (SELECT 1) t0(c0) GROUP BY ALL HAVING c0 > 0",
    ),
    content="1",
  )
  inspect(
    collation_run(
      db, "SELECT c0 FROM (SELECT 1, 1 UNION ALL SELECT 1, 2) t0(c0, c1) GROUP BY ALL HAVING c1 > 0 ORDER BY c0",
    ),
    content="1\n1",
  )
  inspect(collation_run(db, "SELECT 42 HAVING true"), content="42")
  inspect(
    collation_run(
      db, "SELECT g, count(*) FROM (VALUES ('a'),('a'),('b')) t(g) GROUP BY g HAVING count(*) > 1",
    ),
    content="a | 2",
  )
  inspect(
    collation_run(db, "SELECT 42 HAVING unnest([1, 2, 3])"),
    content="ERROR[binder]",
  )
}
