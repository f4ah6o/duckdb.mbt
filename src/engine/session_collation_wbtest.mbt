///|
/// Render one result the way the other whitebox tests do: cells joined by " | ", rows by a
/// newline, and no rows as "(no rows)".
fn session_collation_text(output : QueryOutput) -> String {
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

///|
/// Run one statement through the PLAN route and render its result or its error category.
fn session_collation_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => session_collation_text(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// Run one statement through the REFERENCE route and render its result or its error category.
fn session_collation_reference_run(db : Database, sql : String) -> String {
  match db.execute_reference(sql) {
    Ok(output) => session_collation_text(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `SET default_collation = 'nocase'` makes the session's VARCHAR comparisons use the same
/// SIMPLE LOWERCASE fold an explicit `COLLATE NOCASE` uses, everywhere a comparison happens:
/// the infix operators, the quoted comparison functions, IN (desugared to `=`), BETWEEN
/// (desugared to `>=`/`<=`), LIKE/GLOB (which propagate a collation like `=`) and
/// `IS [NOT] DISTINCT FROM`.
///
/// The answers are the pinned 2.0.1 lane's, measured with the v2.0.1 CLI:
/// `SET default_collation='nocase'; SELECT 'a' = 'A', "="('a','A')` is `true|true`, and
/// `1 = 1` is untouched because the setting is a property of VARCHAR.
test "SET default_collation folds VARCHAR comparisons and comparison calls" {
  let db = Database::new()
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
  inspect(
    session_collation_run(db, "SET default_collation = 'nocase'"),
    content="(no rows)",
  )
  inspect(
    session_collation_run(
      db, "SELECT 'a' = 'A', \"=\"('a', 'A'), 'a' <> 'A', 'a' < 'B'",
    ),
    content="true | true | false | true",
  )
  inspect(
    session_collation_run(
      db, "SELECT 'a' IN ('A'), 'a' BETWEEN 'A' AND 'A', 'a' IS DISTINCT FROM 'A', 'a' IS NOT DISTINCT FROM 'A'",
    ),
    content="true | true | false | true",
  )
  inspect(
    session_collation_run(
      db, "SELECT 'a' LIKE 'A', 'a' ILIKE 'A', 'a' GLOB 'A'",
    ),
    content="true | true | true",
  )
  // NULLIF's equality is the ordinary comparison, so it folds too (oracle-checked: under
  // `default_collation='nocase'`, `NULLIF('a','A')` is NULL while `NULLIF('a','B')` is 'a').
  inspect(
    session_collation_run(db, "SELECT NULLIF('a','A'), NULLIF('a','B')"),
    content="NULL | a",
  )
  // The setting is a property of the VARCHAR type, not a global "be lax" switch: numbers keep
  // their exact comparison, and a non-VARCHAR pair is never folded.
  inspect(
    session_collation_run(db, "SELECT 1 = 1, 2 < 3"),
    content="true | true",
  )
  // The reference route binds through the same comparison rule; the two routes must agree.
  inspect(
    session_collation_reference_run(db, "SELECT 'a' = 'A', 'a' < 'B'"),
    content="true | true",
  )
}

///|
/// The default collation is the GROUP BY key's collation too: `GROUP BY ALL` and a written
/// `GROUP BY s` put 'a' and 'A' in one group, and the projected value is the FIRST INPUT ROW's
/// original spelling -- measured on 2.0.1, `SELECT s, count(*) ... GROUP BY s` over ('A'),('a')
/// answers `A | 2`, not the folded key.
test "the default collation decides GROUP BY keys but not the projected spelling" {
  let db = Database::new()
  ignore(session_collation_run(db, "SET default_collation = 'nocase'"))
  inspect(
    session_collation_run(
      db, "SELECT s, count(*) FROM (VALUES ('a'), ('A'), ('b')) v(s) GROUP BY ALL ORDER BY 1",
    ),
    content="a | 2\nb | 1",
  )
  inspect(
    session_collation_run(
      db, "SELECT s, count(*) FROM (VALUES ('a'), ('A'), ('b')) v(s) GROUP BY s ORDER BY 1",
    ),
    content="a | 2\nb | 1",
  )
  // The first row in scan order supplies the spelling: ('A') comes before ('a') here.
  inspect(
    session_collation_run(
      db, "SELECT s, count(*) FROM (VALUES ('A'), ('a'), ('b')) v(s) GROUP BY s ORDER BY 1",
    ),
    content="A | 2\nb | 1",
  )
  // A select expression that is constant only under the collation is constant for the group.
  inspect(
    session_collation_run(
      db, "SELECT s || 'x', count(*) FROM (VALUES ('a'), ('A')) v(s) GROUP BY ALL",
    ),
    content="ax | 2",
  )
  // HAVING compares under the same collation ('A' matches every row of the folded group).
  inspect(
    session_collation_run(
      db, "SELECT s, count(*) FROM (VALUES ('a'), ('A'), ('b')) v(s) GROUP BY s HAVING s = 'A'",
    ),
    content="a | 2",
  )
  inspect(
    session_collation_reference_run(
      db, "SELECT s, count(*) FROM (VALUES ('a'), ('A'), ('b')) v(s) GROUP BY s ORDER BY 1",
    ),
    content="a | 2\nb | 1",
  )
}

///|
/// ORDER BY compares the normalised text, for a written key and for a positional one, and the
/// sort stays STABLE inside a collation-equal run: measured on 2.0.1 with
/// `default_collation='nocase'`, ('A'),('a'),('b'),('B') sorts as A, a, b, B ascending and
/// b, B, a, A descending. NULLS LAST is unchanged.
test "the default collation decides ORDER BY keys and keeps the sort stable" {
  let db = Database::new()
  ignore(session_collation_run(db, "SET default_collation = 'nocase'"))
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('b'),('A'),('a'),('B')) t(s) ORDER BY s",
    ),
    content="A\na\nb\nB",
  )
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('A'),('a'),('b'),('B')) t(s) ORDER BY s DESC",
    ),
    content="b\nB\nA\na",
  )
  // A positional key names an output column, so it takes the output column's collation too.
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('b'),('A'),('a'),('B')) t(s) ORDER BY 1",
    ),
    content="A\na\nb\nB",
  )
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('a'),(NULL),('A')) t(s) ORDER BY s",
    ),
    content="a\nA\nNULL",
  )
  inspect(
    session_collation_reference_run(
      db, "SELECT s FROM (VALUES ('b'),('A'),('a'),('B')) t(s) ORDER BY s",
    ),
    content="A\na\nb\nB",
  )
}

///|
/// DISTINCT deduplicates by the normalised value and keeps the first occurrence's spelling:
/// measured on 2.0.1 with `default_collation='nocase'`, DISTINCT over ('a'),('A'),('b') is
/// `a | b`, and over ('A'),('a') it is `A`.
test "the default collation decides SELECT DISTINCT" {
  let db = Database::new()
  ignore(session_collation_run(db, "SET default_collation = 'nocase'"))
  inspect(
    session_collation_run(
      db, "SELECT DISTINCT s FROM (VALUES ('a'), ('A'), ('b')) t(s) ORDER BY 1",
    ),
    content="a\nb",
  )
  inspect(
    session_collation_run(
      db, "SELECT DISTINCT s FROM (VALUES ('A'), ('a')) t(s)",
    ),
    content="A",
  )
}

///|
/// The setting is a SESSION value, never a rewrite of stored rows: the same stored 'a' and 'A'
/// compare binary before the SET, folded after it, and binary again after `RESET`, while the
/// stored spellings never change.
test "setting and resetting the default collation never changes stored data" {
  let db = Database::new()
  ignore(session_collation_run(db, "CREATE TABLE stored (s VARCHAR)"))
  ignore(session_collation_run(db, "INSERT INTO stored VALUES ('a'), ('A')"))
  inspect(
    session_collation_run(db, "SELECT count(*) FROM stored WHERE s = 'A'"),
    content="1",
  )
  ignore(session_collation_run(db, "SET default_collation = 'nocase'"))
  inspect(
    session_collation_run(db, "SELECT count(*) FROM stored WHERE s = 'A'"),
    content="2",
  )
  // The rows themselves are untouched: their original spellings are still there. The fold
  // makes the two equal for the sort, so the stable order is the insertion order.
  inspect(
    session_collation_run(db, "SELECT s FROM stored ORDER BY 1"),
    content="a\nA",
  )
  ignore(session_collation_run(db, "RESET default_collation"))
  inspect(
    session_collation_run(db, "SELECT count(*) FROM stored WHERE s = 'A'"),
    content="1",
  )
  // `RESET` really restored the binary default: the folded comparison is gone.
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
}

///|
/// The value forms the pinned 2.0.1 lane accepts, all measured with the v2.0.1 CLI:
/// * a string literal, a bare identifier and a dotted bare name (`nocase.nfc`);
/// * the empty string and the whole name `BINARY` select the binary default;
/// * `PRAGMA default_collation = ...` is the deprecated spelling of the same value;
/// * an unknown name is the Catalog error raised by the SET itself ("Collation with name ...
///   does not exist!"), and it leaves the session value unchanged.
test "SET default_collation value forms, the PRAGMA spelling and RESET" {
  let db = Database::new()
  // A bare identifier, as DuckDB accepts it.
  ignore(session_collation_run(db, "SET default_collation = nocase"))
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="true")
  // A dotted bare name parses as a qualified identifier; the chain applies in written order.
  ignore(session_collation_run(db, "SET default_collation = NOCASE.NFC"))
  inspect(
    session_collation_run(db, "SELECT 'e' = 'é', 'a' = 'A'"),
    content="false | true",
  )
  // NOACCENT folds accents without folding case.
  ignore(session_collation_run(db, "SET default_collation = 'noaccent'"))
  inspect(
    session_collation_run(db, "SELECT 'Ä' = 'A', 'a' = 'A'"),
    content="true | false",
  )
  // The empty string and the whole name BINARY both mean the binary default.
  ignore(session_collation_run(db, "SET default_collation = 'BINARY'"))
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
  ignore(session_collation_run(db, "SET default_collation = ''"))
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
  // The PRAGMA spelling changes the same session value.
  ignore(session_collation_run(db, "PRAGMA default_collation = 'nocase'"))
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="true")
  ignore(session_collation_run(db, "RESET default_collation"))
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
  // An unknown name is the oracle's Catalog error, and it does not change the value.
  inspect(
    session_collation_run(db, "SET default_collation = 'idontexist'"),
    content="ERROR[catalog]",
  )
  inspect(session_collation_run(db, "SELECT 'a' = 'A'"), content="false")
  // The SET and the next query in ONE command: the statement entry point installed the old
  // value, so the SET re-installs its own before the following statement runs.
  inspect(
    session_collation_run(
      db, "SET default_collation = 'nocase'; SELECT 'a' = 'A'",
    ),
    content="true",
  )
}

///|
/// The surfaces this engine cannot honour under a session default collation are REFUSED BY NAME,
/// never answered with the binary rule:
/// * HASH (2.0.1 hashes the normalised text),
/// * the aggregates whose value is decided by equality or ordering over VARCHAR
///   (DISTINCT, MIN/MAX, HISTOGRAM, MODE, APPROX_TOP_K, ARG_MIN/ARG_MAX),
/// * a comparison/group/order over a NESTED VARCHAR,
/// * a distinct set operation (its representative spelling comes from DuckDB's hash table),
/// * an explicit COLLATE in an ORDER BY key (the rewrite loses the marker the session default
///   checks for), and an ORDER BY over a select item that carries its own explicit COLLATE (that
///   collation, not the session default, decides how the projected column sorts),
/// * the list-membership scalars whose equality happens inside the function
///   (`list_contains(['a'],'A')` is TRUE on 2.0.1, which this engine cannot reproduce without
///   folding the VALUE).
///
/// The last two assertions pin the boundary: a comparison with an explicit COLLATE still works
/// (the explicit collation wins over the session default), and UNION ALL removes nothing so it
/// is still implemented.
test "a session default collation refuses the surfaces it cannot honour" {
  let db = Database::new()
  ignore(session_collation_run(db, "SET default_collation = 'nocase'"))
  // HASH under the session default IS implemented now: it hashes the normalised text, which is
  // what 2.0.1 does (measured: hash('A') = hash('a') is true under default_collation='nocase',
  // and so is the struct form).
  inspect(
    session_collation_run(
      db, "SELECT hash('A') = hash('a'), hash({'s': 'A'}) = hash({'s': 'a'})",
    ),
    content="true | true",
  )
  inspect(
    session_collation_run(db, "SELECT min(s) FROM (VALUES ('a'),('A')) t(s)"),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(
      db, "SELECT count(DISTINCT s) FROM (VALUES ('a'),('A')) t(s)",
    ),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(db, "SELECT ['a'] = ['A']"),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(db, "SELECT list_contains(['a'], 'A')"),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('a')) t(s) UNION SELECT s FROM (VALUES ('A')) u(s)",
    ),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('a')) t(s) ORDER BY s COLLATE NOCASE",
    ),
    content="ERROR[not_supported]",
  )
  inspect(
    session_collation_run(
      db, "SELECT s COLLATE NFC AS s FROM (VALUES ('a'),('A')) t(s) ORDER BY 1",
    ),
    content="ERROR[not_supported]",
  )
  // An explicit collation on a COMPARISON still wins over the session default.
  inspect(
    session_collation_run(db, "SELECT 'a' COLLATE NFC = 'A'"),
    content="false",
  )
  // UNION ALL is concatenation: it removes nothing, so nothing collation-dependent happens.
  inspect(
    session_collation_run(
      db, "SELECT s FROM (VALUES ('a')) t(s) UNION ALL SELECT s FROM (VALUES ('A')) u(s)",
    ),
    content="a\nA",
  )
}

///|
/// A column's `COLLATE` is stored beside the column and applied by the readers that have a
/// measured rule: a comparison normalises both sides, a projection answers the STORED text, and
/// `hash(s)` hashes the normalised text. A position with no measured rule (`upper(s)`, an
/// aggregate other than COUNT(DISTINCT) ...) refuses by name instead of using the binary rule.
test "a collated column compares, projects and hashes through its collation" {
  let db = Database::new()
  ignore(
    session_collation_run(db, "CREATE TABLE names (s VARCHAR COLLATE NOCASE)"),
  )
  ignore(session_collation_run(db, "INSERT INTO names VALUES ('A'), ('b')"))
  inspect(
    session_collation_run(db, "SELECT s FROM names ORDER BY s"),
    content="A\nb",
  )
  // The comparison joins the column's collation, so 'A' matches 'a'.
  inspect(
    session_collation_run(db, "SELECT s FROM names WHERE s = 'a'"),
    content="A",
  )
  // HASH hashes the normalised text, which is what DuckDB's index on hash(s) relies on.
  inspect(
    session_collation_run(db, "SELECT s FROM names WHERE hash(s) = hash('a')"),
    content="A",
  )
  // A position with no measured rule is a named refusal, never the binary answer.
  inspect(
    session_collation_run(db, "SELECT upper(s) FROM names"),
    content="ERROR[not_supported]",
  )
  // COUNT(DISTINCT ...) has a measured rule: it deduplicates through the normalised text, so the
  // two rows ('A', 'b') are 2 distinct values here and `count(DISTINCT hash(s))` likewise.
  inspect(
    session_collation_run(db, "SELECT count(DISTINCT s) FROM names"),
    content="2",
  )
  inspect(
    session_collation_run(db, "SELECT count(DISTINCT hash(s)) FROM names"),
    content="2",
  )
  // GROUP BY would have to group by the normalised text while projecting the row's own
  // spelling, which this engine's grouped projection cannot express, so it refuses by name.
  inspect(
    session_collation_run(db, "SELECT s, count(*) FROM names GROUP BY s"),
    content="ERROR[not_supported]",
  )
}
