///|
/// Regular-expression semantics pinned against DuckDB 2.0.1 (the vendored RE2 source plus the
/// pinned oracle). Every expected value below was measured on the oracle before it was written.

///|
/// The engine's error category for a statement, or "ok" when it succeeds.
fn regex_call_category(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "ok"
    Err(error) => error.category().name()
  }
}

///|
test "regexp_matches and regexp_full_match" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('abc', 'b'), regexp_matches('abc', '^b'), regexp_matches('ABC', 'b', 'i'), regexp_matches('abc', '')",
      ),
    ),
    content="true|false|true|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_full_match('abc', 'a.*'), regexp_full_match('abc', 'b'), regexp_full_match('abc', 'abc'), regexp_full_match('', '')",
      ),
    ),
    content="true|false|true|true",
  )
  inspect(
    text_of(
      run(db, "SELECT regexp_matches(NULL, 'b'), regexp_matches('abc', NULL)"),
    ),
    content="NULL|NULL",
  )
  // The `l` (literal) option: metacharacters become literal text.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('a.b', 'a.b', 'l'), regexp_matches('axb', 'a.b', 'l')",
      ),
    ),
    content="true|false",
  )
  // `s` makes `.` match a newline; the default and the `n`/`m`/`p` options do not.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('a' || chr(10) || 'b', 'a.b'), regexp_matches('a' || chr(10) || 'b', 'a.b', 's'), regexp_matches('a' || chr(10) || 'b', 'a.b', 'n')",
      ),
    ),
    content="false|true|false",
  )
  // `^`/`$` are text boundaries, not line boundaries (there is no multiline flag in DuckDB).
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('abc' || chr(10), 'c$'), regexp_matches('a' || chr(10) || 'b', '^b')",
      ),
    ),
    content="false|false",
  )
}

///|
test "regexp_extract: group indexing, NULL group, and per-row patterns" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('foobarbaz', 'b..'), regexp_extract('foobarbaz', 'B..'), regexp_extract('foobarbaz', 'B..', 0, 'i')",
      ),
    ),
    content="bar||bar",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('foobarbaz', 'b..', 1), regexp_extract('foobarbaz', '(b..)(b..)'), regexp_extract('foobarbaz', '(b..)(b..)', 1), regexp_extract('foobarbaz', '(b..)(b..)', 2)",
      ),
    ),
    content="|barbaz|bar|baz",
  )
  // A NULL group means "no group": empty, or the input under `k`.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('foobarbaz', 'b..', NULL), regexp_extract('foobarbaz', 'b..', NULL, 'k')",
      ),
    ),
    content="|foobarbaz",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('I am the DUCKIEST duck to ever duck', 'duck', 'il'), regexp_extract('bibitybobbitybarbazity', '(b..)(b..)', 'i')",
      ),
    ),
    content="DUCK|bobbit",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('all hail Anas platyrhynchos', 'zzzz', 'k'), regexp_extract('glory to Anas platyrhynchos', 'p....', 'k')",
      ),
    ),
    content="all hail Anas platyrhynchos|platy",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract(s, pattern, 1) FROM (VALUES ('abc', '(b)'), ('def', '(x)')) t(s, pattern)",
      ),
    ),
    content="b ; ",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract(NULL, 'b..'), regexp_extract('foobarbaz', NULL)",
      ),
    ),
    content="NULL|NULL",
  )
  // Group range and constness are errors, not plausible answers.
  inspect(
    regex_call_category(
      db, "SELECT regexp_extract('foobarbaz', '(b..)(b..)', -1)",
    ),
    content="invalid_input",
  )
  inspect(
    regex_call_category(
      db, "SELECT regexp_extract('foobarbaz', '(b..)(b..)', 42)",
    ),
    content="invalid_input",
  )
  inspect(
    regex_call_category(
      db, "SELECT regexp_extract(s, p, i) FROM (VALUES ('a','b',1)) t(s,p,i)",
    ),
    content="binder",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract('abc', 'b', 'g')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract('abc', 'b', 'x')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract('abc', 'b', 0, NULL)"),
    content="invalid_input",
  )
}

///|
test "regexp_replace: replacement rewrite and RE2's global loop" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('foobarbaz', 'b..', 'X'), regexp_replace('foobarbaz', 'b..', 'X', 'g'), regexp_replace('foobarbaz', 'b..', 'X', 'i')",
      ),
    ),
    content="fooXbaz|fooXX|fooXbaz",
  )
  // A RE2 rewrite: \1..\9 (and \0) are submatch references; `$` is literal.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('abc', '(a)(b)', '\\2\\1'), regexp_replace('abc', '(b)', '[$1]'), regexp_replace('abc', '(b)', '\\0')",
      ),
    ),
    content="bac|a[$1]c|abc",
  )
  // Empty matches use RE2's GlobalReplace rule, not a naive insert-at-every-offset.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('abc', '', 'X'), regexp_replace('abc', '', 'X', 'g'), regexp_replace('abc', 'b*', 'X', 'g'), regexp_replace('abc', 'x*', 'X', 'g')",
      ),
    ),
    content="Xabc|XaXbXcX|XaXcX|XaXbXcX",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace(NULL, 'b', 'X'), regexp_replace('abc', NULL, 'X'), regexp_replace('abc', 'b', NULL)",
      ),
    ),
    content="NULL|NULL|NULL",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_replace('abc', 'b', 'X', 'k')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_replace('abc', '(b)', '\\2')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_replace('abc', 'b', 'x\\')"),
    content="invalid_input",
  )
}

///|
test "regexp_extract_all: global iteration and group rules" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all('a1b22c', '[0-9]+'), regexp_extract_all('a1b22c', '([0-9])+', 1)",
      ),
    ),
    content="[1, 22]|[1, 2]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all('abc', ''), regexp_extract_all('abc', 'b*'), regexp_extract_all('abc', 'z')",
      ),
    ),
    content="['', '', '', '']|['', b, '', '']|[]",
  )
  inspect(
    text_of(run(db, "SELECT regexp_extract_all('aäb', '([a])\\C|', 1)")),
    content="[a, NULL, NULL, NULL]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all(NULL, 'b'), regexp_extract_all('abc', NULL)",
      ),
    ),
    content="NULL|NULL",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract_all('abc', 'b', 1)"),
    content="invalid_input",
  )
  // No match means no group error: the scan never reaches the out-of-range access.
  inspect(
    text_of(run(db, "SELECT regexp_extract_all('abc', 'z', 9)")),
    content="[]",
  )
}

///|
test "string_split_regex: DuckDB's exact split loop" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT string_split_regex('abc', 'b*'), string_split_regex('abc', ''), string_split_regex('abc', '^'), string_split_regex('abc', '$')",
      ),
    ),
    content="[a, '', c]|[a, b, c]|[a, bc]|[abc, '']",
  )
  inspect(
    text_of(
      run(
        db, "SELECT string_split_regex('abc', '.'), string_split_regex('abc', '..'), string_split_regex('aäb', '')",
      ),
    ),
    content="['', '', '', '']|['', c]|[a, ä, b]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT string_split_regex('', ''), string_split_regex('', 'b'), string_split_regex('abc', NULL), string_split_regex(NULL, 'b')",
      ),
    ),
    content="[]|['']|[abc]|NULL",
  )
  inspect(
    text_of(run(db, "SELECT regexp_split_to_array('a1b', '[0-9]')")),
    content="[a, b]",
  )
}

///|
test "\\C matches one byte and a split character is an invalid-input error" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('abc', '\\C', 'x'), regexp_replace('äb', '\\C\\C', 'x'), regexp_replace('ä', '\\C', '', 'g')",
      ),
    ),
    content="xbc|xb|",
  )
  inspect(
    text_of(run(db, "SELECT regexp_matches('ä', '\\C')")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT string_split_regex('ä', '\\C')")),
    content="['', '', '']",
  )
  // A match that cuts a multi-byte character is rejected, never returned as a broken string.
  inspect(
    regex_call_category(db, "SELECT regexp_replace('ä', '\\C', 'x')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract('ä', '\\C')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_extract_all('ä', '\\C')"),
    content="invalid_input",
  )
  inspect(
    regex_call_category(db, "SELECT string_split_regex('aäb', 'a\\C')"),
    content="invalid_input",
  )
}

///|
test "regex match operators and their ANY/ALL quantifiers" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' ~ 'b', 'abc' !~ 'b', 'abc' ~* 'B', 'abc' !~* 'B', NULL ~ 'a', 'a' ~ NULL",
      ),
    ),
    content="true|false|true|false|NULL|NULL",
  )
  // Oracle: ANY is true if any match, NULL if none matched and an element is NULL; ALL is
  // false if any element fails, NULL if none failed and an element is NULL.
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' ~ ANY(['b','z']), 'abc' ~* ANY(['Z','B']), 'abc' !~* ALL(['z','y']), 'abc' ~ ANY(['z',NULL]) IS NULL, 'abc' ~ ALL(['abc',NULL]) IS NULL, 'abc' ~ ANY([]::VARCHAR[]), 'abc' ~ ALL([]::VARCHAR[])",
      ),
    ),
    content="true|true|true|true|true|false|true",
  )
  // A NULL list behaves like an empty one for the empty-answer branches.
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' ~ ANY(NULL::VARCHAR[]), 'abc' ~ ALL(NULL::VARCHAR[])",
      ),
    ),
    content="false|true",
  )
}

///|
test "regex_match_operator_semantics: partial is the default, SET full anchors the match" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT current_setting('regex_match_operator_semantics')")),
    content="partial",
  )
  ignore(run(db, "SET regex_match_operator_semantics = 'full'"))
  inspect(
    text_of(run(db, "SELECT current_setting('regex_match_operator_semantics')")),
    content="full",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' ~ 'b', 'abc' !~ 'b', 'ABC' ~* 'a', 'ABC' ~* 'a.*', 'ABC' !~* 'a', 'ABC' !~* 'a.*'",
      ),
    ),
    content="false|true|false|true|true|false",
  )
  ignore(run(db, "RESET regex_match_operator_semantics"))
  inspect(
    text_of(run(db, "SELECT current_setting('regex_match_operator_semantics')")),
    content="partial",
  )
  ignore(run(db, "SET regex_match_operator_semantics = 'PARTIAL'"))
  inspect(text_of(run(db, "SELECT 'abc' ~ 'b'")), content="true")
  inspect(
    regex_call_category(db, "SET regex_match_operator_semantics = 'unknown'"),
    content="invalid_input",
  )
}

///|
test "star regex filters: * ~, * ~* and their negation" {
  let db = Database::new()
  ignore(
    run(db, "CREATE TABLE regex_columns(abc INTEGER, bcd INTEGER, def INTEGER)"),
  )
  ignore(run(db, "INSERT INTO regex_columns VALUES (1, 2, 3)"))
  inspect(text_of(run(db, "SELECT * ~ 'b' FROM regex_columns")), content="1|2")
  inspect(text_of(run(db, "SELECT * ~* 'B' FROM regex_columns")), content="1|2")
  inspect(text_of(run(db, "SELECT * !~ 'b' FROM regex_columns")), content="3")
  // Under full semantics `b.*` matches only the column named Bcd, as in the corpus.
  ignore(
    run(
      db, "CREATE TABLE regex_columns_full(abc INTEGER, \"Bcd\" INTEGER, def INTEGER)",
    ),
  )
  ignore(run(db, "INSERT INTO regex_columns_full VALUES (1, 2, 3)"))
  ignore(run(db, "SET regex_match_operator_semantics = 'full'"))
  inspect(
    text_of(run(db, "SELECT * ~* 'b.*' FROM regex_columns_full")),
    content="2",
  )
}

///|
test "regexp_extract group-name LIST returns a STRUCT (oracle-checked)" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('foobarbaz', '(b..)(b..)', ['first','second'])",
      ),
    ),
    content="{'first': bar, 'second': baz}",
  )
  // No match answers empty strings for every named field, not NULL.
  inspect(
    text_of(run(db, "SELECT regexp_extract('foobarbaz', '(zzz)', ['first'])")),
    content="{'first': ''}",
  )
}

///|
test "regexp_extract_all group-name LIST returns a LIST of STRUCT (oracle-checked)" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all('a1b22c', '([0-9]+)([a-z])', ['n','s'])",
      ),
    ),
    content="[{'n': 1, 's': b}, {'n': 22, 's': c}]",
  )
  inspect(
    text_of(run(db, "SELECT regexp_extract_all('abc', '(zzz)', ['n'])")),
    content="[]",
  )
}

///|
test "regexp_split_to_array accepts the options argument" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_split_to_array('a1b', '[0-9]', 'i'), string_split_regex('a1b', '[0-9]', 'i')",
      ),
    ),
    content="[a, b]|[a, b]",
  )
}

///|
/// `regexp_split_to_table` is the row-wise `regexp_split_to_array`: the parser rewrites it onto
/// UNNEST of the split, and the oracle measurements below pin every edge that rewrite reaches.
///
/// The empty string with the empty pattern is NO rows on the pinned 2.0.1 oracle (the 2.0.0 CLI
/// answered one empty row, which is why this is measured on the pinned version, not the CLI).
/// A NULL input is also no rows, a non-empty delimiter keeps the empty string as one row, and
/// the optional options argument still applies.
test "regexp_split_to_table is the row-wise regexp_split_to_array" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT count(*) FROM (SELECT regexp_split_to_table('', ''))"),
    ),
    content="0",
  )
  inspect(
    text_of(
      run(db, "SELECT count(*) FROM (SELECT regexp_split_to_table(NULL, ','))"),
    ),
    content="0",
  )
  inspect(
    text_of(
      run(db, "SELECT count(*) FROM (SELECT regexp_split_to_table('', ','))"),
    ),
    content="1",
  )
  inspect(
    text_of(run(db, "SELECT regexp_split_to_table('a1b', '[0-9]')")),
    content="a ; b",
  )
  inspect(
    text_of(run(db, "SELECT regexp_split_to_table('abc', '')")),
    content="a ; b ; c",
  )
  inspect(
    text_of(run(db, "SELECT regexp_split_to_table('a1b', '[0-9]', 'i')")),
    content="a ; b",
  )
}

///|
test "unsupported regex class syntax is refused, never mis-parsed" {
  let db = Database::new()
  // `[[:alpha:]]` must not be silently read as a class of `[ : a l p h a :` plus a literal `]`.
  inspect(
    regex_call_category(db, "SELECT regexp_matches('a', '[[:alpha:]]')"),
    content="not_supported",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_matches('a', '(?i)a')"),
    content="not_supported",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_matches('a', '\\p{L}')"),
    content="not_supported",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_matches('aa', '(a)\\1')"),
    content="invalid_input",
  )
}
