///|
/// Render one MAP query's rows as canonical text, one row per line, or the error category.
///
/// The canonical form of a MAP is its DuckDB display text, so this helper doubles as the
/// rendering assertion: every expected string below was measured on the pinned 2.0.1 oracle.
fn map_test_render(output : QueryOutput) -> String {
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
/// `MAP_FROM_ENTRIES(list)`: positional pairs from two-field structs or tuples, with MAP's own
/// key validation. Measured on 2.0.1: LIST_ZIP's unnamed tuples work, a one-field struct has no
/// overload, and a NULL key is the Invalid Input error MAP literals raise.
test "map_from_entries builds a MAP from list pairs" {
  let db = Database::new()
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(
    read(
      "select MAP_FROM_ENTRIES(LIST_ZIP(CAST(['123'] AS VARIANT[]), CAST([] AS VARIANT[])))",
    ),
    content="{123=NULL}",
  )
  inspect(
    read(
      "select MAP_FROM_ENTRIES([{'a':1,'b':2}]), typeof(MAP_FROM_ENTRIES([{'a':1,'b':2}]))",
    ),
    content="{1=2}|MAP(INTEGER, INTEGER)",
  )
  inspect(read("select MAP_FROM_ENTRIES(NULL)"), content="NULL")
  inspect(
    read("select MAP_FROM_ENTRIES([{'a':NULL,'b':2}])"),
    content="ERROR[invalid_input] Map keys can not be NULL.",
  )
  inspect(
    read("select MAP_FROM_ENTRIES([{'a':1}])"),
    content="ERROR[binder] No function matches the given name and argument types 'map_from_entries(STRUCT(a INTEGER)[])'. You might need to add explicit type casts.",
  )
}

///|
fn map_test_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => map_test_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The MAP type: typeof spelling, VARCHAR text casts, display rendering and quoting.
///
/// Every expectation is measured on the pinned 2.0.1 oracle. The display form is
/// `{key=value, ...}` in INSERTION order (not sorted); a key or value is single-quoted when it
/// is empty, starts or ends with a space, spells `null`, or contains one of `"'(),:=[]{}`,
/// and inside those quotes a backslash and an apostrophe are backslash-escaped.
test "map: VARCHAR text casts, rendering and typeof" {
  let db = Database::new()
  inspect(
    map_test_run(db, "SELECT '{a=1, b=2}'::MAP(VARCHAR, INTEGER)"),
    content="{a=1, b=2}",
  )
  // The keys keep their INSERTION order: the oracle renders MAP {'b': 2, 'a': 1} as {b=2, a=1}.
  inspect(
    map_test_run(db, "SELECT '{b=2, a=1}'::MAP(VARCHAR, INTEGER)::VARCHAR"),
    content="{b=2, a=1}",
  )
  inspect(
    map_test_run(db, "SELECT typeof(MAP {'a': [1, 2]})"),
    content="MAP(VARCHAR, INTEGER[])",
  )
  inspect(
    map_test_run(db, "SELECT typeof(MAP {1: NULL})"),
    content="MAP(INTEGER, \"NULL\")",
  )
  inspect(
    map_test_run(db, "SELECT typeof(NULL::MAP(VARCHAR, INTEGER))"),
    content="MAP(VARCHAR, INTEGER)",
  )
  inspect(map_test_run(db, "SELECT '{}'::MAP(VARCHAR, VARCHAR)"), content="{}")
  // Quoting: empty text, the word null in any case, and the punctuation set are quoted. A
  // space in the middle and '-' ';' '|' are not.
  inspect(map_test_run(db, "SELECT MAP {'' : ''}"), content="{''=''}")
  inspect(map_test_run(db, "SELECT MAP {'a': 'null'}"), content="{a='null'}")
  inspect(map_test_run(db, "SELECT MAP {'a': ' x'}"), content="{a=' x'}")
  inspect(map_test_run(db, "SELECT MAP {'a-b': 'c;d'}"), content="{a-b=c;d}")
  inspect(map_test_run(db, "SELECT MAP {'a(b)': 'c'}"), content="{'a(b)'=c}")
  // A nested value is written BARE at every depth: a list and a map keep their own display.
  inspect(
    map_test_run(db, "SELECT MAP {'a': [1, 2]}::VARCHAR"),
    content="{a=[1, 2]}",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'a': MAP {'b': 1}}::VARCHAR"),
    content="{a={b=1}}",
  )
  // A NULL value is the bare word NULL; a TIMESTAMP is quoted (its text contains ':') while
  // a DATE is not; a rendered backslash is doubled inside the quotes.
  inspect(
    map_test_run(db, "SELECT MAP {'a': NULL}::VARCHAR"),
    content="{a=NULL}",
  )
  inspect(map_test_run(db, "SELECT MAP {1: NULL}::VARCHAR"), content="{1=NULL}")
  inspect(
    map_test_run(db, "SELECT MAP {'a': DATE '2020-01-01'}::VARCHAR"),
    content="{a=2020-01-01}",
  )
  inspect(
    map_test_run(
      db, "SELECT MAP {'a': TIMESTAMP '2020-01-01 00:00:00'}::VARCHAR",
    ),
    content="{a='2020-01-01 00:00:00'}",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'a': 'x\\y'}::VARCHAR"),
    content="{a='x\\\\y'}",
  )
}

///|
/// The VARCHAR-to-MAP text parser, ported from the oracle's own splitter.
///
/// The cases that matter are the ones where a simpler splitter disagrees: quotes delimit and are
/// stripped, a backslash inside quotes drops, a comma inside a quoted key does not split the
/// entry, an unescaped comma in a value leaves trailing text, and a key that is the unquoted word
/// "null" makes the whole text invalid.
test "map: the map-text splitter" {
  let db = Database::new()
  inspect(
    map_test_run(
      db, "SELECT '{\"key with space\" = \"value with space\"}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{key with space=value with space}",
  )
  inspect(
    map_test_run(
      db, "SELECT '{\"key\\ with\\ space\" = \"value\\ with\\ space\"}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{key with space=value with space}",
  )
  inspect(
    map_test_run(db, "SELECT '{key = value,with,comma}'::MAP(VARCHAR, VARCHAR)"),
    content="ERROR[conversion]",
  )
  inspect(
    map_test_run(
      db, "SELECT '{\"key,with,comma\" = value}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{'key,with,comma'=value}",
  )
  inspect(
    map_test_run(
      db, "SELECT '{\"key{with}bracket\" = value}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{'key{with}bracket'=value}",
  )
  inspect(
    map_test_run(
      db, "SELECT '{key = value{with}bracket}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{key='value{with}bracket'}",
  )
  inspect(
    map_test_run(
      db, "SELECT '{\"key\\with\\backslash\" = value}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="{keywithbackslash=value}",
  )
  // "key=" is an EMPTY value, not NULL: {key=''}. "{=}" is the empty key and value.
  inspect(
    map_test_run(db, "SELECT '{key=}'::MAP(VARCHAR, VARCHAR)"),
    content="{key=''}",
  )
  inspect(
    map_test_run(db, "SELECT '{=}'::MAP(VARCHAR, VARCHAR)"),
    content="{''=''}",
  )
  // The unquoted word null in a KEY slot is a NULL key, which no map can hold.
  inspect(
    map_test_run(db, "SELECT '{null=1,k=2}'::MAP(VARCHAR, INTEGER)"),
    content="ERROR[conversion]",
  )
  // Surrounding whitespace around the whole text is allowed; trailing input is not.
  inspect(
    map_test_run(db, "SELECT '  {a=1}  '::MAP(VARCHAR, INTEGER)"),
    content="{a=1}",
  )
  inspect(
    map_test_run(db, "SELECT '{a=1}x'::MAP(VARCHAR, INTEGER)"),
    content="ERROR[conversion]",
  )
}

///|
/// MAP casts in both directions, including the TRY_CAST nullification rules.
///
/// Measured on 2.0.1: a key that cannot be cast makes the whole map invalid (TRY_CAST answers
/// NULL), a duplicate key makes it invalid too, a value that cannot be cast becomes a NULL VALUE
/// and the map survives, and a malformed text is a NULL map under TRY_CAST but a Conversion error
/// under CAST.
test "map: casts and TRY_CAST" {
  let db = Database::new()
  inspect(
    map_test_run(db, "SELECT TRY_CAST('{1=x}' AS MAP(INTEGER, INTEGER))"),
    content="{1=NULL}",
  )
  inspect(
    map_test_run(db, "SELECT TRY_CAST('{x=1}' AS MAP(INTEGER, INTEGER))"),
    content="NULL",
  )
  inspect(
    map_test_run(db, "SELECT TRY_CAST('{a=1,a=2}' AS MAP(VARCHAR, INTEGER))"),
    content="NULL",
  )
  inspect(
    map_test_run(db, "SELECT TRY_CAST('{1=a,01=b}' AS MAP(INTEGER, VARCHAR))"),
    content="NULL",
  )
  inspect(
    map_test_run(db, "SELECT CAST('{a=1,a=2}' AS MAP(VARCHAR, INTEGER))"),
    content="ERROR[invalid_input]",
  )
  inspect(
    map_test_run(db, "SELECT CAST('{x=1}' AS MAP(INTEGER, INTEGER))"),
    content="ERROR[conversion]",
  )
  // A MAP-to-MAP cast converts both sides and keeps the entry order.
  inspect(
    map_test_run(db, "SELECT '{a=1}'::MAP(VARCHAR, BIGINT) = MAP {'a': 1}"),
    content="true",
  )
  // A VARCHAR round trip: the display text reads back as the SAME map.
  inspect(
    map_test_run(
      db, "SELECT '{a=\"NULL\"}'::MAP(VARCHAR, VARCHAR)::VARCHAR::MAP(VARCHAR, VARCHAR) = '{a=\"NULL\"}'::MAP(VARCHAR, VARCHAR)",
    ),
    content="true",
  )
  inspect(
    map_test_run(db, "SELECT CAST(NULL AS MAP(VARCHAR, INTEGER))"),
    content="NULL",
  )
  // A MAP cannot become a VARIANT here: DuckDB encodes it as an OBJECT and this engine's variant
  // renderer does not model map entries, so it is refused BY NAME, never wrapped.
  inspect(
    map_test_run(db, "SELECT MAP {'k': 1}::VARIANT"),
    content="ERROR[not_supported]",
  )
}

///|
/// The MAP literal, its type deduction, its key rules, and the two-list constructor.
test "map: literals and the keys/values constructor" {
  let db = Database::new()
  inspect(map_test_run(db, "SELECT MAP {'a': 1, 'b': 2}"), content="{a=1, b=2}")
  inspect(
    map_test_run(db, "SELECT typeof(MAP {1: 'a', 2: 'b'})"),
    content="MAP(INTEGER, VARCHAR)",
  )
  // A NULL VALUE is stored; a NULL KEY and a duplicate key are Invalid Input errors, which is
  // where the oracle raises them (MAP construction, not the cast).
  inspect(map_test_run(db, "SELECT MAP {'a': NULL}"), content="{a=NULL}")
  inspect(
    map_test_run(db, "SELECT MAP {NULL: 1}"),
    content="ERROR[invalid_input]",
  )
  inspect(
    map_test_run(db, "SELECT MAP {1: 2, 1: 3}"),
    content="ERROR[invalid_input]",
  )
  // MAP(keys, values) pairs the two lists position by position.
  inspect(
    map_test_run(db, "SELECT MAP([1, 2], ['a', 'b'])::VARCHAR"),
    content="{1=a, 2=b}",
  )
  inspect(map_test_run(db, "SELECT MAP([], [])::VARCHAR"), content="{}")
  inspect(
    map_test_run(db, "SELECT typeof(MAP([], []))"),
    content="MAP(\"NULL\", \"NULL\")",
  )
  inspect(
    map_test_run(db, "SELECT MAP([1], [2, 3])"),
    content="ERROR[invalid_input]",
  )
  inspect(
    map_test_run(db, "SELECT MAP([NULL], [1])"),
    content="ERROR[invalid_input]",
  )
  // NULL lists answer a NULL map.
  inspect(map_test_run(db, "SELECT MAP(NULL, NULL)"), content="NULL")
  // Keys are compared as VALUES, and VARCHAR values are case-sensitive, so 'A' and 'a' are two
  // keys (the oracle answers {A=1, a=2}).
  inspect(map_test_run(db, "SELECT MAP {'A': 1, 'a': 2}"), content="{A=1, a=2}")
}

///|
/// A STRUCT becomes a MAP positionally: field NAMES are the keys and field values the values.
///
/// A NULL struct stays a NULL map WITHOUT the key cast, which is the property
/// struct_to_map_null_cast.test pins: DuckDB's executor short-circuits a NULL row.
test "map: struct to map casts" {
  let db = Database::new()
  inspect(
    map_test_run(db, "SELECT {'a': 1, 'b': 2}::MAP(VARCHAR, INTEGER)"),
    content="{a=1, b=2}",
  )
  inspect(
    map_test_run(db, "SELECT {'1': 10, '2': 20}::MAP(INTEGER, INTEGER)"),
    content="{1=10, 2=20}",
  )
  inspect(
    map_test_run(db, "SELECT {'a': NULL}::MAP(VARCHAR, INTEGER)"),
    content="{a=NULL}",
  )
  // A field name that cannot be cast is a Conversion error under CAST (the statement-error step
  // in struct_to_map_null_cast.test), never a NULL map.
  inspect(
    map_test_run(db, "SELECT {'k': 1, 'i': 2}::MAP(BIGINT, BIGINT)"),
    content="ERROR[conversion]",
  )
  inspect(
    map_test_run(
      db, "SELECT NULL::STRUCT(k VARCHAR, i BIGINT)::MAP(BIGINT, BIGINT)",
    ),
    content="NULL",
  )
  // TRY_CAST of an uncastable key is DuckDB's {invalid} map state, which this engine cannot
  // represent, so it refuses by name instead of answering NULL (a different value).
  inspect(
    map_test_run(
      db, "SELECT TRY_CAST(struct_pack(k := 1) AS MAP(BIGINT, BIGINT))",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// Comparison, the key lookup, and cardinality over a MAP.
test "map: comparison, lookup and cardinality" {
  let db = Database::new()
  // Equality is entry order plus exact key/value identity. The oracle answers false for the same
  // entries in a different order, and the ordering rule agrees with the LIST of STRUCT(key, value)
  // that a map physically is.
  inspect(
    map_test_run(db, "SELECT MAP {'a': 1} = MAP {'a': 1}"),
    content="true",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'a': 1, 'b': 2} = MAP {'b': 2, 'a': 1}"),
    content="false",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'a': 1} < MAP {'a': 2}"),
    content="true",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'a': 1} < MAP {'a': 1, 'b': 2}"),
    content="true",
  )
  inspect(
    map_test_run(db, "SELECT MAP {'b': 1} < MAP {'a': 2}"),
    content="false",
  )
  // A NULL value is EQUAL to another NULL value inside the map, as it is inside a struct.
  inspect(
    map_test_run(db, "SELECT MAP {'a': NULL} = MAP {'a': NULL}"),
    content="true",
  )
  // m[k] answers the value, or NULL when the key is absent. The key is a value, not an index.
  inspect(map_test_run(db, "SELECT MAP {'a': 1, 'b': 2}['b']"), content="2")
  inspect(map_test_run(db, "SELECT MAP {'a': 1}['missing']"), content="NULL")
  inspect(
    map_test_run(db, "SELECT cardinality(MAP {'a': 1, 'b': 2})"),
    content="2",
  )
  inspect(map_test_run(db, "SELECT cardinality(MAP([], []))"), content="0")
  // The wrong argument type is a Binder error in the oracle, not a NULL.
  inspect(map_test_run(db, "SELECT cardinality(42)"), content="ERROR[binder]")
}
