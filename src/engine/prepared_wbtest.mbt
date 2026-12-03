///|
/// Run one statement and render its outcome the way the pins below read it: rows as canonical
/// text, a refusal by FEATURE NAME, and any other failure by category.
///
/// A refusal is rendered by name because that is the contract this layer states: DuckDB has a
/// construct here and this engine declines it, so the test must assert WHICH construct. Parse
/// errors drop their message (it carries an offset into the test's own SQL, which would pin
/// nothing about behaviour); the other categories keep theirs, because the arity rules are
/// DuckDB's own wording and a wrong one would be a different contract.
fn prep_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
          rows.push(cells.join("|"))
        }
      }
      if rows.length() == 0 {
        "(ok)"
      } else {
        rows.join(" ; ")
      }
    }
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => "REFUSED[" + feature + "]"
        Parse(..) => "ERROR[parser]"
        _ => "ERROR[" + error.category().name() + "] " + error.message()
      }
  }
}

///|
/// Parameter numbering is the ORACLE's, not the written order: `?` takes the next number after
/// the highest one seen, `?N` and `$N` write the number out, and an argument binds to its
/// NUMBER, so `SELECT $2, $1` swaps the first two values.
test "prepared statement: parameter numbers" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE swapped AS SELECT $2, $1"), content="(ok)")
  inspect(prep_run(db, "EXECUTE swapped(10, 20)"), content="20|10")
  inspect(prep_run(db, "PREPARE written AS SELECT ?1, ?2"), content="(ok)")
  inspect(prep_run(db, "EXECUTE written(7, 8)"), content="7|8")
  // A bare `?` after `$1` is number 2 (measured on 2.0.1: EXECUTE answers 10, 20).
  inspect(prep_run(db, "PREPARE auto AS SELECT $1, ?"), content="(ok)")
  inspect(prep_run(db, "EXECUTE auto(10, 20)"), content="10|20")
  // `?` FIRST and `$1` after it are the SAME parameter, so a second argument is an excess one.
  inspect(prep_run(db, "PREPARE collide AS SELECT ?, $1"), content="(ok)")
  inspect(
    prep_run(db, "EXECUTE collide(10, 20)"),
    content="ERROR[invalid_input] Parameter argument/count mismatch, identifiers of the excess parameters: 2",
  )
  inspect(prep_run(db, "PREPARE zero AS SELECT $0"), content="ERROR[parser]")
  inspect(prep_run(db, "PREPARE zero2 AS SELECT ?0"), content="ERROR[parser]")
}

///|
/// An unresolved parameter's TYPE is deferred to EXECUTE (measured on 2.0.1: `typeof(?)` is
/// INTEGER for 1 and VARCHAR for 'a'), which is why the body is stored as text and re-bound with
/// the argument substituted in.
test "prepared statement: parameter types are deferred to execute" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE typed AS SELECT typeof(?)"), content="(ok)")
  inspect(prep_run(db, "EXECUTE typed(1)"), content="INTEGER")
  inspect(prep_run(db, "EXECUTE typed('a')"), content="VARCHAR")
  inspect(prep_run(db, "PREPARE cast AS SELECT ?::INT"), content="(ok)")
  // DECIMAL 1.9 to INTEGER rounds half away from zero, which is the CAST rule the oracle uses.
  inspect(prep_run(db, "EXECUTE cast(1.9)"), content="2")
  // DuckDB's own conversion message for this cast ("Could not convert string 'abc' to INT32")
  // is worded differently here; the CATEGORY is what the corpus compares, so it is what is pinned.
  inspect(
    prep_run(db, "EXECUTE cast('abc')"),
    content="ERROR[conversion] could not cast 'abc' to BIGINT",
  )
}

///|
/// Arity and existence rules, with DuckDB's own wording: a value the body never uses is an
/// "excess" parameter, a used number with no value is "not provided", and an unknown name is a
/// binder error.
test "prepared statement: arity and unknown names" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE none AS SELECT 1"), content="(ok)")
  inspect(prep_run(db, "EXECUTE none"), content="1")
  inspect(prep_run(db, "EXECUTE none()"), content="1")
  inspect(
    prep_run(db, "EXECUTE none(1)"),
    content="ERROR[invalid_input] Parameter argument/count mismatch, identifiers of the excess parameters: 1",
  )
  inspect(
    prep_run(db, "EXECUTE missing"),
    content="ERROR[binder] Prepared statement \"missing\" does not exist",
  )
  inspect(prep_run(db, "PREPARE one AS SELECT ?"), content="(ok)")
  inspect(
    prep_run(db, "EXECUTE one()"),
    content="ERROR[invalid_input] Values were not provided for the following parameters: 1",
  )
  inspect(
    prep_run(db, "EXECUTE one(1, 2)"),
    content="ERROR[invalid_input] Parameter argument/count mismatch, identifiers of the excess parameters: 2",
  )
  // A value with no parameter to bind to is refused the same way for a zero-parameter body.
  inspect(prep_run(db, "PREPARE two AS SELECT $1 + $2"), content="(ok)")
  inspect(
    prep_run(db, "EXECUTE two(1)"),
    content="ERROR[invalid_input] Values were not provided for the following parameters: 2",
  )
}

///|
/// DEALLOCATE: the long `PREPARE` spelling, the no-op for an unknown name, and the Parser Error
/// for `ALL` are the three answers the oracle gives (measured on 2.0.1).
test "prepared statement: deallocate" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE gone AS SELECT 1"), content="(ok)")
  inspect(prep_run(db, "EXECUTE gone"), content="1")
  inspect(prep_run(db, "DEALLOCATE gone"), content="(ok)")
  inspect(
    prep_run(db, "EXECUTE gone"),
    content="ERROR[binder] Prepared statement \"gone\" does not exist",
  )
  // A name that does not exist is a NO-OP, not an error.
  inspect(prep_run(db, "DEALLOCATE never_used"), content="(ok)")
  inspect(prep_run(db, "DEALLOCATE PREPARE never_used_either"), content="(ok)")
  inspect(prep_run(db, "DEALLOCATE ALL"), content="ERROR[parser]")
}

///|
/// Names are case-insensitive and re-preparing a name REPLACES it (both measured on 2.0.1).
test "prepared statement: names are case-insensitive and replace" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE Foo AS SELECT 1"), content="(ok)")
  inspect(prep_run(db, "EXECUTE foo"), content="1")
  inspect(prep_run(db, "PREPARE foo AS SELECT 2"), content="(ok)")
  inspect(prep_run(db, "EXECUTE FOO"), content="2")
}

///|
/// `LIMIT ?` and `OFFSET ?` are allowed -- the value is read at EXECUTE -- including a NULL,
/// which means "no limit" for LIMIT and "skip nothing" for OFFSET (measured on 2.0.1).
test "prepared statement: limit and offset parameters" {
  let db = Database::new()
  inspect(
    prep_run(db, "PREPARE lim AS SELECT * FROM range(5) t(i) LIMIT ? OFFSET ?"),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE lim(2, 1)"), content="1 ; 2")
  inspect(prep_run(db, "EXECUTE lim(NULL, 2)"), content="2 ; 3 ; 4")
  inspect(prep_run(db, "EXECUTE lim(2, NULL)"), content="0 ; 1")
  // A LIMIT above the row budget keeps every row; it must not wrap through Int32.
  inspect(
    prep_run(db, "EXECUTE lim(9223372036854775807, NULL)"),
    content="0 ; 1 ; 2 ; 3 ; 4",
  )
  inspect(
    prep_run(db, "EXECUTE lim(NULL, 9223372036854775807)"),
    content="(ok)",
  )
  // The parameter may sit inside a scalar subquery in the LIMIT clause, as the corpus writes it.
  inspect(
    prep_run(
      db, "PREPARE sub AS SELECT * FROM range(5) t(i) LIMIT (SELECT ?::INT)",
    ),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE sub(3)"), content="0 ; 1 ; 2")
}

///|
/// A parameterized pattern keeps working through the ILIKE matcher: the pattern is built at
/// EXECUTE, so it is no longer the constant the fast path sees.
test "prepared statement: parameter inside an ILIKE pattern" {
  let db = Database::new()
  inspect(prep_run(db, "CREATE TABLE t(id INTEGER, s VARCHAR)"), content="(ok)")
  inspect(
    prep_run(
      db, "INSERT INTO t VALUES (1, 'café Hello World'), (2, 'DuckDB is FAST'), (7, NULL), (8, '')",
    ),
    content="(ok)",
  )
  inspect(
    prep_run(
      db, "PREPARE ip AS SELECT id FROM t WHERE s ILIKE '%' || ? || '%' ORDER BY id",
    ),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE ip('hello')"), content="1")
  inspect(prep_run(db, "EXECUTE ip('CAFÉ')"), content="1")
  inspect(prep_run(db, "EXECUTE ip('zznotfound')"), content="(ok)")
}

///|
/// A parameter in a position the binder needs a constant in is a PREPARE-time REJECTION in the
/// oracle ("Parameter Not Allowed Error"), so it is one here too: `LIMIT`/`OFFSET` read their
/// value at EXECUTE and are allowed, `ORDER BY`/`GROUP BY` do not.
test "prepared statement: a parameter in order by or group by is rejected at prepare" {
  let db = Database::new()
  inspect(
    prep_run(db, "PREPARE ordered AS SELECT i FROM range(3) t(i) ORDER BY ?"),
    content="ERROR[binder] Parameter not supported in ORDER BY clause",
  )
  inspect(
    prep_run(
      db, "PREPARE grouped AS SELECT i, count(*) FROM range(3) t(i) GROUP BY ?",
    ),
    content="ERROR[binder] Parameter not supported in GROUP BY clause",
  )
  // The same query with the parameter where a value is allowed still prepares.
  inspect(
    prep_run(
      db, "PREPARE fine AS SELECT i FROM range(3) t(i) ORDER BY i LIMIT ?",
    ),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE fine(2)"), content="0 ; 1")
}

///|
/// Every subset this layer does not implement is refused BY NAME, and the name says what is
/// missing. Nothing here answers a value.
test "prepared statement: what is refused, by name" {
  let db = Database::new()
  // `$name` parameters are supplied BY NAME at EXECUTE; there is no positional binding for them.
  inspect(
    prep_run(db, "PREPARE named AS SELECT $x"),
    content="REFUSED[named prepared statement parameters]",
  )
  // DuckDB prepares INSERT/UPDATE/DELETE; this engine stores a body as text for a SELECT only.
  inspect(prep_run(db, "CREATE TABLE target(i INTEGER)"), content="(ok)")
  inspect(
    prep_run(db, "PREPARE ins AS INSERT INTO target VALUES (1)"),
    content="REFUSED[prepared statement over a non-SELECT statement]",
  )
  // A percentage LIMIT is implemented now, including through a prepared body: the percentage is
  // read at EXECUTE and applies to the row count the body produces. The refusals this test
  // protects (a named refusal, never a value) stay covered by the other cases around it.
  inspect(
    prep_run(
      db, "PREPARE pct AS SELECT * FROM range(10) t(i) LIMIT ?::VARCHAR %",
    ),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE pct('50')"), content="0 ; 1 ; 2 ; 3 ; 4")
  // DuckDB evaluates an arbitrary constant argument once; splicing one that is not a foldable
  // literal would evaluate it once per row.
  inspect(prep_run(db, "PREPARE arg AS SELECT ?"), content="(ok)")
  inspect(
    prep_run(db, "EXECUTE arg(abs(-3))"),
    content="REFUSED[EXECUTE argument that is not a literal constant]",
  )
  // DuckDB also accepts a constant EXPRESSION such as `1 + 2`; this engine splices the argument
  // text into the body, and a non-literal expression is only safe to splice if it is evaluated
  // once, which the constant-folding subset above cannot promise, so it is refused too.
  inspect(
    prep_run(db, "EXECUTE arg(1 + 2)"),
    content="REFUSED[EXECUTE argument that is not a literal constant]",
  )
  // A column reference in an argument is the oracle's "Only scalar parameters..." error: a
  // binder rejection, not a value.
  inspect(
    prep_run(db, "PREPARE col AS SELECT i + ? FROM range(3) t(i)"),
    content="(ok)",
  )
  inspect(
    prep_run(db, "EXECUTE col(i)"),
    content="ERROR[binder] column 'i' does not exist in the current scope",
  )
  // A DuckDB function argument takes its DECLARED type at PREPARE, so the oracle casts 1.4 to
  // UINT64 and pads to one element. `list_resize`'s declaration is modelled
  // (`function_parameters.mbt`), so the same cast happens here.
  inspect(
    prep_run(db, "PREPARE resize AS SELECT list_resize(?, ?)"),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE resize([1, 2, 3], 2)"), content="[1, 2]")
  inspect(prep_run(db, "EXECUTE resize([1, 2, 3], 1.4)"), content="[1]")
  // The declaration table holds only the measured function. Another function's parameter is
  // still not inferred: the argument type that fails is refused BY NAME rather than cast to a
  // guessed type. (The oracle rejects this particular argument too; the point pinned here is
  // that the mechanism does not generalize into a guess.)
  inspect(prep_run(db, "PREPARE rpt AS SELECT repeat('a', ?)"), content="(ok)")
  inspect(prep_run(db, "EXECUTE rpt(2)"), content="aa")
  inspect(
    prep_run(db, "EXECUTE rpt(1.4)"),
    content="REFUSED[prepared statement parameter type inference for a function argument]",
  )
  // The refusal sticks to the NAME: a re-PREPARE that fails must not leave the old body running
  // under the same name, because DuckDB would have replaced it.
  inspect(
    prep_run(db, "PREPARE pct AS SELECT * FROM range(10) t(i) LIMIT 3"),
    content="(ok)",
  )
  inspect(prep_run(db, "EXECUTE pct"), content="0 ; 1 ; 2")
  inspect(
    // The refused re-PREPARE is a body this layer still does not store. A percentage LIMIT used to
    // play this part and is implemented now, so the property this test pins -- the refusal sticks
    // to the NAME, and the earlier definition must not keep running under it -- moves to a
    // construct that is still refused.
    prep_run(db, "PREPARE pct AS INSERT INTO target VALUES (1)"),
    content="REFUSED[prepared statement over a non-SELECT statement]",
  )
  inspect(
    prep_run(db, "EXECUTE pct"),
    content="REFUSED[prepared statement over a non-SELECT statement]",
  )
}

///|
/// A `PREPARE` body is validated at the level the oracle validates it: PARSER errors (including
/// the expression-depth limit, which the oracle also reports while parsing) are reported, and a
/// parameter-free body is read exactly as written.
test "prepared statement: prepare validates the body's grammar" {
  let db = Database::new()
  inspect(prep_run(db, "PREPARE bad AS SELECT 1 +"), content="ERROR[parser]")
  // The depth limit is a PARSER error in the oracle, so the same statement form reports it here.
  inspect(prep_run(db, "SET max_expression_depth=100"), content="(ok)")
  let deep = StringBuilder()
  deep.write_string("PREPARE deep AS SELECT ")
  for i = 0; i < 120; i = i + 1 {
    deep.write_string("abs(")
  }
  deep.write_string("1")
  for i = 0; i < 120; i = i + 1 {
    deep.write_string(")")
  }
  // The parser's depth limit refuses it, which is the rejection the oracle reports as well.
  inspect(prep_run(db, deep.to_string()), content="ERROR[parser]")
}
