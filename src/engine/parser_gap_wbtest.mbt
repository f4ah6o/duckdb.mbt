///|
/// Parser-grammar gap tests: OVERLAY, SUBSTRING ... FROM ... FOR, `||`, the bitwise
/// operators, and the LIST containment operators. Every expected value is oracle-checked
/// against libduckdb 2.0.1 (the corpus record) or the pinned SQLLogicTest files.

///|
/// The engine's refusal message for a statement, failing when it succeeds.
fn grammar_refusal(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected a refusal for '" + sql + "', but it executed")
      ""
    }
    Err(error) => error.message()
  }
}

///|
/// The error CATEGORY of a statement, or "ok" when it executed. The category is the part of the
/// rejection contract the differential harness compares, so a test asserts on it rather than on
/// message wording.
fn named_arg_category(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "ok"
    Err(error) => error.category().name()
  }
}

///|
/// Named arguments: `struct_insert`'s names are DATA (result field names), an aggregate's name
/// is its PARAMETER (`avg` uses x, `sum` uses arg), and a positional argument after a named one
/// is DuckDB's binder error. A function whose parameter names this registry does not know is
/// refused by name instead of being bound by guesswork.
test "named arguments: parameter names, data names, and rejection categories" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT typeof(struct_insert(NULL::STRUCT(x INT), a := 'a'))"),
    ),
    content="STRUCT(x INTEGER, a VARCHAR)",
  )
  inspect(
    text_of(run(db, "SELECT struct_insert({'x': 1}, y := 2)::VARCHAR")),
    content="{'x': 1, 'y': 2}",
  )
  // struct_insert on a NULL struct answers NULL fields for the existing ones.
  inspect(
    text_of(
      run(db, "SELECT struct_insert(NULL::STRUCT(x INT), a := 'a')::VARCHAR"),
    ),
    content="{'x': NULL, 'a': a}",
  )
  // The measured parameter names: avg(x), sum(arg), count(arg), min/max(arg).
  inspect(
    text_of(
      run(
        db, "SELECT typeof(avg(x := 1)), sum(arg := 1), count(arg := 1) FROM range(3) t(i)",
      ),
    ),
    content="DOUBLE|3|3",
  )
  // A name that is not the function's parameter is DuckDB's BINDER error.
  inspect(
    named_arg_category(db, "SELECT avg(arg := 1) FROM range(3) t(i)"),
    content="binder",
  )
  inspect(
    named_arg_category(db, "SELECT struct_insert({'x': 1}, x := 2)"),
    content="binder",
  )
  inspect(
    named_arg_category(db, "SELECT struct_insert({'x': 1}, a := 2, a := 3)"),
    content="binder",
  )
  // `abs(x := 3)` is valid DuckDB; this registry has no parameter names, so it is refused by
  // name rather than bound to the first position.
  inspect(named_arg_category(db, "SELECT abs(x := 3)"), content="not_supported")
  // A positional argument after a named one is a BINDER error, as in DuckDB.
  inspect(
    named_arg_category(db, "SELECT substr('abc', start := 2, 1)"),
    content="binder",
  )
}

///|
test "overlay: keyword form, comma form, and the oracle's character rules" {
  let db = Database::new()
  // The keyword spelling and the comma spelling are the same call.
  inspect(
    text_of(run(db, "SELECT OVERLAY('abcdef' PLACING 'XX' FROM 3)")),
    content="abXXef",
  )
  inspect(
    text_of(run(db, "SELECT overlay('abcdef', 'XX', 3)")),
    content="abXXef",
  )
  inspect(
    text_of(run(db, "SELECT overlay('abcdef' PLACING 'XX' FROM 3 FOR 2)")),
    content="abXXef",
  )
  // FOR 0 inserts instead of replacing, and a count past the end clamps.
  inspect(
    text_of(run(db, "SELECT overlay('abcdef', 'XX', 3, 0)")),
    content="abXXcdef",
  )
  inspect(
    text_of(run(db, "SELECT overlay('abcdef' PLACING 'Z' FROM 3 FOR 10)")),
    content="abZ",
  )
  // A start below 1 prepends: only real characters are consumed.
  inspect(
    text_of(run(db, "SELECT overlay('33333rce' placing 'resou' from 0)")),
    content="resou3rce",
  )
  inspect(
    text_of(run(db, "SELECT overlay('33333rce' placing 'resou' from -1)")),
    content="resou33rce",
  )
  inspect(
    text_of(run(db, "SELECT overlay('33333rce' placing 'resou' from -100)")),
    content="resou33333rce",
  )
  inspect(
    text_of(run(db, "SELECT overlay('abcdef' placing 'XY' from 0 for 2)")),
    content="XYbcdef",
  )
  inspect(
    text_of(run(db, "SELECT overlay('abcdef' placing 'XY' from -1 for 2)")),
    content="XYabcdef",
  )
  // A negative count means `length(replacement)`, not 0 and not an error.
  inspect(
    text_of(run(db, "SELECT overlay('33333rce' placing 'resou' from 1 FOR -1)")),
    content="resource",
  )
  inspect(
    text_of(
      run(db, "SELECT overlay('33333rce' placing 'resou' from 1 FOR -100)"),
    ),
    content="resource",
  )
  // A start past the end appends.
  inspect(
    text_of(run(db, "SELECT overlay('abc' placing 'X' from 10)")),
    content="abcX",
  )
  // Positions are Unicode code points, not bytes.
  inspect(
    text_of(run(db, "SELECT overlay('café' placing 'X' from 4)")),
    content="cafX",
  )
  inspect(
    text_of(run(db, "SELECT overlay('hello🌍world' placing 'X' from 6)")),
    content="helloXworld",
  )
  inspect(
    text_of(run(db, "SELECT overlay('日本語テスト' placing 'XX' from 3)")),
    content="日本XXスト",
  )
  // Empty inputs keep the concatenation identity.
  inspect(
    text_of(
      run(
        db, "SELECT overlay('' placing 'abc' from 1), overlay('hello' placing '' from 3)",
      ),
    ),
    content="abc|hello",
  )
  // NULL anywhere makes the answer NULL.
  inspect(
    text_of(
      run(
        db, "SELECT overlay(NULL PLACING 'XX' FROM 2), overlay('abcdef' PLACING NULL FROM 2)",
      ),
    ),
    content="NULL|NULL",
  )
  inspect(
    text_of(
      run(
        db, "SELECT overlay('abc' placing 'X' from 2 for cast(null as bigint))",
      ),
    ),
    content="NULL",
  )
}

///|
test "overlay over a column keeps the per-row values" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE t(s STRING)"))
  ignore(run(db, "INSERT INTO t VALUES ('abcdef'), ('hello'), ('xy'), (NULL)"))
  inspect(
    text_of(run(db, "SELECT overlay(s PLACING '__' FROM 2 FOR 2) FROM t")),
    content="a__def ; h__lo ; x__ ; NULL",
  )
}

///|
test "substring FROM/FOR spelling matches the comma form" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE strings(s VARCHAR)"))
  ignore(run(db, "INSERT INTO strings VALUES ('twoñthree₡four🦆end')"))
  inspect(
    text_of(run(db, "SELECT substring(s from 1 for 7) FROM strings")),
    content="twoñthr",
  )
  inspect(
    text_of(run(db, "SELECT substring(s from 10 for 7) FROM strings")),
    content="₡four🦆e",
  )
  inspect(
    text_of(run(db, "SELECT substring(s from 15 for 7) FROM strings")),
    content="🦆end",
  )
  inspect(
    text_of(
      run(db, "SELECT substring('abcdef' from 2), substring('abcdef', 2, 3)"),
    ),
    content="bcdef|bcd",
  )
}

///|
test "substring: the oracle's interval rules" {
  let db = Database::new()
  // A start of 0 starts before the string, so the interval is clipped and loses one character.
  inspect(
    text_of(
      run(db, "SELECT substring('abcdef', 0, 2), substring('abcdef', 0, 5)"),
    ),
    content="a|abcd",
  )
  // A negative start counts from the end, and a negative count takes characters to its LEFT.
  inspect(
    text_of(
      run(
        db, "SELECT substring('abcdef', 3, -2), substring('abcdef', 6, -2), substring('abcdef', 7, -2)",
      ),
    ),
    content="ab|de|ef",
  )
  inspect(
    text_of(
      run(
        db, "SELECT substring('abcdef', -1, -4), substring('abcdef', 1, -2), substring('abcdef', 0, -2)",
      ),
    ),
    content="bcde||",
  )
  inspect(
    text_of(
      run(
        db, "SELECT substring('abcdef', -2), substring('abcdef', 0), substring('abcdef', 100), substring('abcdef', -100)",
      ),
    ),
    content="ef|abcdef||abcdef",
  )
  inspect(
    text_of(
      run(
        db, "SELECT substring('abcdef', 3, 0), substring('abcdef', 3, 100), substring('a🦆cdef', 2, 2)",
      ),
    ),
    content="|cdef|🦆c",
  )
}

///|
test "concat operator: strings, scalars, NULL, and lists" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 'abc' || 'def', 1 || 2, 'n=' || 1.5, 'b=' || true")),
    content="abcdef|12|n=1.5|b=true",
  )
  inspect(
    text_of(run(db, "SELECT 'a' || NULL, NULL || 'a', '' || ''")),
    content="NULL|NULL|",
  )
  // `||` binds looser than arithmetic and tighter than `=`, as the oracle groups it.
  inspect(
    text_of(run(db, "SELECT 1 + 2 || 'x', 'a' || 'b' = 'ab', 1 & 2 || 'x'")),
    content="3x|true|0x",
  )
  // Two LISTs concatenate; a NULL list answers NULL.
  inspect(
    text_of(run(db, "SELECT [1,2] || [3], typeof([1,2] || [3]), [1] || NULL")),
    content="[1, 2, 3]|INTEGER[]|NULL",
  )
  // An UNTYPED NULL beside any operand makes the result untyped. Measured on 2.0.1:
  // typeof(NULL || 'z'), typeof([1] || NULL) and typeof(NULL || NULL) are all the NULL type,
  // while a TYPED null keeps the other side's type.
  inspect(
    text_of(
      run(
        db, "SELECT typeof(NULL || 'z') = 'NULL', typeof([1] || NULL) = 'NULL', typeof(NULL || NULL) = 'NULL'",
      ),
    ),
    content="true|true|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT typeof(NULL::VARCHAR || 'z'), typeof([1] || NULL::INT[]), typeof('z'::BLOB || NULL) = 'NULL'",
      ),
    ),
    content="VARCHAR|INTEGER[]|true",
  )
  inspect(
    text_of(run(db, "SELECT NULL || 'z', 1 || NULL, [1] || NULL")),
    content="NULL|NULL|NULL",
  )
  // A LIST against a non-LIST is DuckDB's BINDER rejection, with its own message: there is no
  // query in which that concatenation has a value, and the corpus records the statement as a
  // `statement error`, so a refusal by feature name would be the wrong classification.
  inspect(named_arg_category(db, "SELECT 'x' || [1]"), content="binder")
  inspect(
    grammar_refusal(db, "SELECT [1] || NULL::VARCHAR"),
    content="Cannot concatenate types INTEGER[] and VARCHAR - an explicit cast is required",
  )
  // An ARRAY is the fixed-size spelling of a list: it concatenates with a LIST or another ARRAY
  // and the answer is always a LIST (measured on 2.0.1).
  inspect(
    text_of(
      run(
        db, "SELECT typeof([1] || NULL::BIGINT[]), typeof(NULL::INT[3] || [2]), typeof(NULL::INT[3] || NULL::INT[2])",
      ),
    ),
    content="BIGINT[]|INTEGER[]|INTEGER[]",
  )
}

///|
test "bitwise operators: values, widths, and grouping" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 1 & 3, 1 | 2, ~5, ~0::TINYINT")),
    content="1|3|-6|-1",
  )
  // DuckDB gives `&` and `|` the same precedence, left-associative, under arithmetic.
  inspect(
    text_of(run(db, "SELECT 4 | 1 & 3, 5 - 1 & 3, 1 | 2 = 3")),
    content="1|0|true",
  )
  // An integer literal adopts the other operand's width.
  inspect(
    text_of(
      run(
        db, "SELECT typeof(1::TINYINT | 1), typeof(1::SMALLINT << 1), typeof(~1::BIGINT)",
      ),
    ),
    content="TINYINT|SMALLINT|BIGINT",
  )
  // HUGEINT is exact and keeps its 128-bit range.
  inspect(
    text_of(
      run(db, "SELECT 1::HUGEINT << 50, 1::HUGEINT << 64, 1::HUGEINT << 100"),
    ),
    content="1125899906842624|18446744073709551616|1267650600228229401496703205376",
  )
  inspect(
    text_of(run(db, "SELECT (((((1::HUGEINT << 50) << 50) << 2) << 3) << 8)")),
    content="10384593717069655257060992658440192",
  )
  // Shift grouping: a shift binds looser than arithmetic and tighter than the bitwise pair.
  inspect(
    text_of(run(db, "SELECT 8 >> 1 + 1, 1 << 2 + 3, 1 << 2 & 3, 1 & 2 << 3")),
    content="2|32|0|0",
  )
  // Right shift is arithmetic, and a count at or past the width answers 0, as DuckDB does.
  inspect(
    text_of(
      run(db, "SELECT -27::HUGEINT >> 1, 27::HUGEINT >> -1, 1::HUGEINT >> 1000"),
    ),
    content="-14|0|0",
  )
  inspect(
    text_of(
      run(db, "SELECT '1329227995784915872903807060280344576'::HUGEINT >> 200"),
    ),
    content="0",
  )
  inspect(
    text_of(
      run(db, "SELECT '1329227995784915872903807060280344576'::HUGEINT >> 64"),
    ),
    content="72057594037927936",
  )
  inspect(
    text_of(run(db, "SELECT -11367237885269962203896920952509169001 >> 64")),
    content="-616219200518461212",
  )
  inspect(
    text_of(
      run(
        db, "SELECT ~(1::HUGEINT), ~(4923847238975289723895239078235::HUGEINT)",
      ),
    ),
    content="-2|-4923847238975289723895239078236",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 51290852742897895128414::HUGEINT & 4923847238975289723895239078235::HUGEINT",
      ),
    ),
    content="40291148384447586808154",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 51290852742897895128414::HUGEINT | 4923847238975289723895239078235::HUGEINT",
      ),
    ),
    content="4923847249974994082345547398495",
  )
}

///|
test "bitwise operators: the refusals DuckDB makes" {
  let db = Database::new()
  // A negative left operand and an over-wide count are errors, not zero and not wrapping.
  inspect(
    grammar_refusal(db, "SELECT -1 << 3").contains(
      "Cannot left-shift negative number",
    ),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT 1 << 63").contains("out of range"),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT 1::BIGINT << 63").contains(
      "Overflow in left shift",
    ),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT 1::TINYINT << 7").contains(
      "Overflow in left shift",
    ),
    content="true",
  )
  // A non-integer operand has no bitwise representation; the refusal says so BY NAME.
  inspect(
    grammar_refusal(db, "SELECT 1.5 & 1").contains(
      "bitwise operator over a non-integer",
    ),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT ~'a'").contains(
      "bitwise NOT over a non-integer",
    ),
    content="true",
  )
}

///|
test "list containment operators: @>, <@ and &&" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT [1,2,3] @> [2,3], [1,2,3] @> [4], [1,2,3] <@ [1,2,3,4], [1,2] <@ [1]",
      ),
    ),
    content="true|false|true|false",
  )
  inspect(
    text_of(run(db, "SELECT [1,2] && [2,3], [1,2] && [3], [] && [1]")),
    content="true|false|false",
  )
  // A NULL list answers NULL; a NULL element never matches, and a NULL required element is
  // skipped, exactly like list_has_all/list_has_any.
  inspect(
    text_of(
      run(
        db, "SELECT [1,2] @> NULL, NULL @> [1], [1] && NULL, [1,NULL] @> [NULL], [1,2] @> [NULL], [1,NULL] && [NULL]",
      ),
    ),
    content="NULL|NULL|NULL|true|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT [1,2] @> [2::BIGINT], [[1,2],[3]] @> [[1,2]], [1,2] || [3] @> [3]",
      ),
    ),
    content="true|true|true",
  )
  // A non-LIST operand is invalid SQL in DuckDB too, not a missing feature: measured on 2.0.1,
  // `SELECT 'hello' && [1,2,3]` is a CONVERSION error ("Type VARCHAR with value 'hello' can't
  // be cast to the destination type INTEGER[]") and `SELECT 1 && [2]` is a BINDER error. Both
  // categories are rejections, which is what makes the corpus's `select 'hello' && l1` a
  // `statement error` step.
  inspect(
    match db.execute("SELECT 'hello' && [1, 2, 3]") {
      Ok(_) => "executed"
      Err(error) => error.category().name()
    },
    content="conversion",
  )
  inspect(
    grammar_refusal(db, "SELECT 1 && [2]"),
    content="No function matches the given name and argument types '&&(INTEGER, INTEGER[])'",
  )
  inspect(
    grammar_refusal(db, "SELECT 1 @> 2"),
    content="No function matches the given name and argument types '@>(INTEGER, INTEGER)'",
  )
}

///|
test "regex operators evaluate and JSON operators are refused by name" {
  let db = Database::new()
  // Oracle-checked against 2.0.1: ~ is a partial match, the ! forms negate it, and ~* folds
  // ASCII case.
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' ~ 'b', 'abc' ~* 'B', 'abc' !~ 'b', 'abc' !~* 'B', 'abc' ~ '^b'",
      ),
    ),
    content="true|true|false|false|false",
  )
  inspect(
    grammar_refusal(db, "SELECT '{\"a\":1}' -> 'a'").contains(
      "operator: JSON extraction",
    ),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT '{\"a\":1}' ->> 'a'").contains(
      "operator: JSON extraction",
    ),
    content="true",
  )
}

///|
/// An unknown DuckDB type name is a REFUSAL, not a syntax error: the SQL is valid in the
/// oracle, so a `statement error` step that used one must not be scored as a correct rejection.
/// A name the oracle rejects itself stays a parse error, because calling it "not supported"
/// would claim a capability DuckDB does not have.
test "type names: DuckDB types are refused by name, non-types stay parse errors" {
  let db = Database::new()
  let refused : Array[(String, String)] = [
    // UUID used to head this list and VARIANT came after it; both are implemented now (see
    // uuid_wbtest.mbt and variant_value_wbtest.mbt), so the unimplemented-type list keeps only
    // types this engine still refuses by name. GEOMETRY takes the retired VARIANT row: it is a
    // type the pinned oracle accepts, which is why the refusal is NotSupported and not a parse
    // error.
    ("select null::geometry", "type: GEOMETRY"),
    ("select null::JSON", "type: JSON"),
  ]
  for entry in refused {
    let (sql, feature) = entry
    match db.execute(sql) {
      Ok(_) => fail(sql + " was accepted")
      Err(error) =>
        match error {
          NotSupported(..) =>
            inspect(error.message().contains(feature), content="true")
          _ => fail(sql + " was classified as " + error.category().name())
        }
    }
  }
  // Oracle-checked: DuckDB rejects these casts itself -- a catalog error for POINTER and HASH
  // and a syntax error for ANY -- so they must stay parse errors rather than become refusals.
  for
    sql in [
      "select null::pointer", "select null::hash", "select null::any", "select null::not_a_type",
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " was accepted")
      Err(error) => inspect(error.category() is Parser, content="true")
    }
  }
  // The temporal family LEFT this refusal list when its casts landed: the unit-specific and
  // zone-aware spellings now name real types, and the multi-word spellings fold onto the same
  // logical type as TIMESTAMPTZ/TIMETZ instead of surfacing as Parser errors.
  for
    (sql, expected) in [
      ("select typeof(null::TIMESTAMP_MS)", "TIMESTAMP_MS"),
      ("select typeof(null::timetz)", "TIME WITH TIME ZONE"),
      ("select typeof(null::timestamptz)", "TIMESTAMP WITH TIME ZONE"),
      ("select typeof(null::time_ns)", "TIME_NS"),
      (
        "select typeof(cast(null as timestamp with time zone))", "TIMESTAMP WITH TIME ZONE",
      ),
      (
        "select typeof(cast(null as time with time zone))", "TIME WITH TIME ZONE",
      ),
    ] {
    inspect(text_of(run(db, sql)), content=expected)
  }
  // A well-formed type with a broken tail is still a syntax error.
  match db.execute("select 1::integer(") {
    Ok(_) => fail("a malformed type was accepted")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
}

///|
/// `f(name := value)` is DuckDB's named-argument syntax. The names of `unnest`, `struct_insert`
/// and the one-argument aggregates are measured and bound; any other function still has no
/// parameter names in this registry, so the form is refused BY NAME (naming the function)
/// instead of being bound by guesswork.
test "named arguments: refused by name" {
  let db = Database::new()
  inspect(
    grammar_refusal(db, "SELECT histogram(1, bin_count := 2)"),
    content="named arguments for histogram is not supported: f(name := value) names a function parameter; this engine's functions have no parameter names to bind it to",
  )
}

///|
/// Three spellings DuckDB 2.0.1 accepts that the grammar used to reject, each measured
/// against the pinned library: `COUNT()` with no argument, an unquoted STRUCT field name,
/// and the `label: expr` select item.
test "count(), unquoted struct fields and label: expr" {
  let db = Database::new()
  // COUNT() counts rows exactly like COUNT(*): 3 rows, then 1 and 2 in the two groups.
  inspect(
    text_of(run(db, "SELECT COUNT() FROM (VALUES (1), (2), (3)) t(i)")),
    content="3",
  )
  inspect(
    text_of(
      run(
        db, "SELECT i, COUNT() FROM (VALUES (2), (3), (3)) t(i) GROUP BY i ORDER BY i",
      ),
    ),
    content="2|1 ; 3|2",
  )
  // COUNT(DISTINCT) stays a parse error, as it is in DuckDB ("DISTINCT requires at
  // least one argument").
  match db.execute("SELECT COUNT(DISTINCT)") {
    Ok(_) => fail("COUNT(DISTINCT) with no argument was accepted")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
  // {a: 1} and {'a': 1} are the same struct, in the written field order.
  inspect(
    text_of(run(db, "SELECT {a: 1, b: 2, 'c': 3}")),
    content="{'a': 1, 'b': 2, 'c': 3}",
  )
  inspect(
    text_of(run(db, "SELECT typeof({a: 1})")),
    content="STRUCT(a INTEGER)",
  )
  // A reserved word is not a field name in either spelling; DuckDB rejects `{select: 1}`.
  match db.execute("SELECT {select: 1}") {
    Ok(_) => fail("a reserved word was accepted as a struct field name")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
  // `label: expr` names the column and covers the whole expression to its right.
  inspect(text_of(run(db, "SELECT A:'a', B:'b'")), content="a|b")
  inspect(text_of(run(db, "SELECT A:'a' || 'b'")), content="ab")
  inspect(
    run(
      db, "SELECT path_join(A, B, C, B, A) FROM (SELECT A:'a', B: 'b', C: 'c')",
    )
    |> text_of,
    content="a/b/c/b/a",
  )
}

///|
/// ENUM and non-ENUM CREATE TYPE are both implemented now (the non-ENUM form is an ALIAS type, see
/// type_alias_wbtest.mbt), so the still-refused user-type form is CREATE DOMAIN, which adds
/// constraints and cast rules the engine does not model. A qualified star LEFT this list when
/// #283 implemented it, so the shape DuckDB still rejects -- a star nested inside an expression
/// -- replaces that assertion instead of being deleted; it is a binder error in DuckDB, and one
/// here too.
test "nested star is a binder error and CREATE DOMAIN is refused by name" {
  let db = Database::new()
  inspect(
    grammar_refusal(db, "SELECT 1 + t1.*").contains(
      "STAR expression is only allowed as the root element of an expression",
    ),
    content="true",
  )
  inspect(
    grammar_refusal(db, "CREATE DOMAIN num AS INTEGER").contains(
      "CREATE DOMAIN",
    ),
    content="true",
  )
}

///|
/// `==` is DuckDB's second spelling of the equality operator, not two `=` tokens.
///
/// The lexer used to read it as two, and the second one then began an operand -- which surfaced
/// as "expected an expression" and was the headline of the whole ~1690-case parse bucket.
/// Measured on 2.0.1: `1 == 1` is true, `1 == 2` is false, `'a' == 'A'` is false, and a chained
/// `1 == 1 == true` is rejected there as "Chained comparisons are not supported".
test "the == operator is equality" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 1 == 1, 1 == 2, 'a' == 'a', NULL == 1, 1 = 1")),
    content="true|false|true|NULL|true",
  )
  inspect(text_of(run(db, "SELECT typeof(1 == 1)")), content="BOOLEAN")
  inspect(
    match db.execute("SELECT 1 == 1 == true") {
      Ok(_) => "ok"
      Err(error) => error.category().name()
    },
    content="parser",
  )
}

///|
/// `<->` and `<=>` are `list_distance` and `list_cosine_distance`. They desugar to those
/// scalar functions and bind tighter than a comparison but looser than `+`: measured on 2.0.1,
/// `[0.0, 0.0] <-> [3.0, 4.0] = 5.0` is true, while `[1.0, 2.0] <-> [2.0, 4.0] + 1` groups as
/// `[1.0, 2.0] <-> ([2.0, 4.0] + 1)` and is a Binder error over a list and an integer.
test "list distance operators desugar to the distance functions" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT [1.0, 2.0] <-> [2.0, 4.0]")),
    content="2.23606797749979",
  )
  // No whitespace around the operator is the same token.
  inspect(
    text_of(run(db, "SELECT [1.0, 2.0]<->[2.0, 4.0]")),
    content="2.23606797749979",
  )
  inspect(text_of(run(db, "SELECT [1.0, 2.0] <=> [2.0, 4.0]")), content="0")
  // Precedence: comparison is looser, `+` is tighter.
  inspect(
    text_of(run(db, "SELECT [0.0, 0.0] <-> [3.0, 4.0] = 5.0")),
    content="true",
  )
  match db.execute("SELECT [1.0, 2.0] <-> [2.0, 4.0] + 1") {
    Ok(_) => fail("`+` must bind tighter than the distance operator")
    Err(error) =>
      inspect(
        error.message().contains("+(DECIMAL(2,1)[], INTEGER)"),
        content="true",
      )
  }
  // `<-` without the closing `>` is still less-than applied to a negation, and `<=` without it
  // is still less-than-or-equal: the tokens must swallow neither.
  inspect(
    text_of(run(db, "SELECT 1 < -1, 1<-1, 1 <= -1, 1<=-1")),
    content="false|false|false|false",
  )
}

///|
/// A COLUMNS star expression is legal as a function ARGUMENT in DuckDB --
/// `COALESCE(*COLUMNS(lambda c: ...))` expands the star into the argument list -- and that
/// expansion is implemented here by `expand_star_items`, which splices the selected columns into
/// the call's argument list (`UnpackStar`). The forms that CANNOT be expanded keep the named
/// refusal: an expansion followed by an OPERATOR (DuckDB desugars `+` into a CALL, while this
/// engine's `+` is its own node, so there is no argument list to fill) and a marker written
/// outside a select item's own expression. A BARE `*` argument is left as a rejection, because
/// DuckDB rejects `upper(*)` and `corr(*)` at bind time as well; only the COLUMNS form is valid
/// SQL in that position.
test "columns star arguments expand, and the unexpandable ones are refused by name" {
  let db = Database::new()
  // Expanded: the lambda selects the column named `a`, and COALESCE receives it.
  inspect(
    text_of(
      run(
        db, "SELECT COALESCE(*COLUMNS(lambda c: c = 'a')) FROM (SELECT 1 AS a) t",
      ),
    ),
    content="1",
  )
  // Still refused by name: an expansion followed by an operator has no call to fill.
  inspect(
    grammar_refusal(
      db, "SELECT COALESCE(*COLUMNS(*) + 1) FROM (SELECT 1 AS a) t",
    ).contains("star expression as a function argument"),
    content="true",
  )
  inspect(text_of(run(db, "SELECT count(*) FROM (SELECT 1) t")), content="1")
  inspect(
    match db.execute("SELECT upper(*)") {
      Ok(_) => "ok"
      Err(error) => error.category().name()
    },
    content="parser",
  )
}

///|
/// `QUALIFY` is a parsed clause, not trailing input.
///
/// Measured on 2.0.1: QUALIFY filters the rows AFTER the window stage, and the clause needs at
/// least one window function in the same SELECT ("Binder Error: at least one window function must
/// appear in the SELECT column or QUALIFY clause"). A predicate with no window anywhere is that
/// Binder error; the shapes DuckDB itself REJECTS keep their own rejections: an UNNEST inside
/// QUALIFY is the Binder error "UNNEST not supported here", and `SELECT 1 AS qualify` stays a
/// valid alias (the reserved word is only consulted in the bare-alias position).
test "parse: QUALIFY is a clause, not trailing input" {
  let db = Database::new()
  // Parsed and planned: no window anywhere in the statement is DuckDB's own Binder error.
  inspect(
    named_arg_category(db, "SELECT i FROM range(3) t(i) QUALIFY i = 1"),
    content="binder",
  )
  inspect(
    grammar_refusal(db, "SELECT i FROM range(3) t(i) QUALIFY i = 1").contains(
      "at least one window function must appear in the SELECT column or QUALIFY clause",
    ),
    content="true",
  )
  // DuckDB's own rejection of UNNEST in QUALIFY is a Binder error, and so is this engine's.
  inspect(
    named_arg_category(
      db, "select row_number() over () qualify unnest([1,2,3])",
    ),
    content="binder",
  )
  inspect(
    grammar_refusal(db, "select row_number() over () qualify unnest([1,2,3])"),
    content="UNNEST not supported here",
  )
  // The reserved word does not break the alias position after AS.
  inspect(text_of(run(db, "SELECT 1 AS qualify")), content="1")
}
