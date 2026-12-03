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
/// Whether `prog` full-matches the one-code-point text for `cp`.
fn re_posix_member(prog : ReProgram, cp : Int32) -> Bool raise {
  let bytes = re_utf8_bytes(cp.unsafe_to_char().to_string())
  match re_full_match(prog, bytes) {
    Some(_) => true
    None => false
  }
}

///|
test "regex POSIX named classes: exact ASCII sets and negation" {
  // RE2's posix_groups table (the engine DuckDB vendors), measured against the local
  // DuckDB 2.0.0: fourteen case-sensitive names and no Unicode content.
  let sets : Array[(String, Array[(Int32, Int32)])] = [
    ("alnum", [(48, 57), (65, 90), (97, 122)]),
    ("alpha", [(65, 90), (97, 122)]),
    ("ascii", [(0, 127)]),
    ("blank", [(9, 9), (32, 32)]),
    ("cntrl", [(0, 31), (127, 127)]),
    ("digit", [(48, 57)]),
    ("graph", [(33, 126)]),
    ("lower", [(97, 122)]),
    ("print", [(32, 126)]),
    ("punct", [(33, 47), (58, 64), (91, 96), (123, 126)]),
    ("space", [(9, 13), (32, 32)]),
    ("upper", [(65, 90)]),
    ("word", [(48, 57), (65, 90), (95, 95), (97, 122)]),
    ("xdigit", [(48, 57), (65, 70), (97, 102)]),
  ]
  let non_ascii : Array[Int32] = [128, 233, 128512]
  for entry in sets {
    let (name, ranges) = entry
    let positive_prog = re_compile("[[:" + name + ":]]", false, false, false)
    let negative_prog = re_compile("[[:^" + name + ":]]", false, false, false)
    for cp = 0; cp < 128; cp = cp + 1 {
      let mut expected = false
      for range in ranges {
        let (lo, hi) = range
        if cp >= lo && cp <= hi {
          expected = true
        }
      }
      assert_eq(re_posix_member(positive_prog, cp), expected)
      assert_eq(re_posix_member(negative_prog, cp), !expected)
    }
    // Every POSIX class is ASCII-only; its negation contains the rest of Unicode.
    for cp in non_ascii {
      assert_eq(re_posix_member(positive_prog, cp), false)
      assert_eq(re_posix_member(negative_prog, cp), true)
    }
  }
}

///|
test "regex POSIX classes: corpus cases, malformed forms and unknown names" {
  let db = Database::new()
  // The four judged corpus cases for this feature.
  inspect(
    text_of(
      run(
        db, "select regexp_extract_all('AbCdE', '([[:lower:]]+)C([[:lower:]]+)', 1)",
      ),
    ),
    content="[b]",
  )
  inspect(
    text_of(
      run(
        db, "select regexp_extract_all('AbCdEfCg', '([[:lower:]]+)C([[:lower:]]+)', 1)",
      ),
    ),
    content="[b, f]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all('AbCdE', '([[:lower:]]+)C([[:lower:]]+)', ['g1','g2'])",
      ),
    ),
    content="[{'g1': b, 'g2': d}]",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract_all('AbCdEfCg', '([[:lower:]]+)C([[:lower:]]+)', ['g1','g2'])",
      ),
    ),
    content="[{'g1': b, 'g2': d}, {'g1': f, 'g2': g}]",
  )
  // The class is ASCII-only, so `é` is not in `[[:alpha:]]`.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('a', '[[:alpha:]]'), regexp_matches('5', '[[:alpha:]]'), regexp_matches('é', '[[:alpha:]]')",
      ),
    ),
    content="true|false|false",
  )
  // `i` folds the class before a negated class element takes its complement.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('A', '(?i)[[:lower:]]'), regexp_matches('a', '(?i)[[:upper:]]'), regexp_matches('a', '(?i)[[:^lower:]]'), regexp_matches('5', '(?i)[[:^lower:]]')",
      ),
    ),
    content="true|true|false|true",
  )
  // Without the closing `:]` the `[` is a literal class character, not an error: `[[:lower]]`
  // is the literal characters `[ : l o w e r` followed by a literal `]`.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('l]', '[[:lower]]'), regexp_matches('a]', '[[:lower]]')",
      ),
    ),
    content="true|false",
  )
  // An unknown or wrongly-cased name is DuckDB's invalid-input rejection, never a guess.
  for
    pattern in [
      "[[:foo:]]", "[[:^foo:]]", "[[:LOWER:]]", "[[:Alpha:]]", "[[::]]",
    ] {
    assert_eq(
      regex_call_category(db, "SELECT regexp_matches('a', '" + pattern + "')"),
      "invalid_input",
    )
  }
  // `[.x.]` / `[=x=]` are read by RE2 as ordinary literal characters, which this engine
  // already does; only the nested `[[.x.]]` / `[[=x=]]` spelling is refused, because RE2
  // reads that as a different class language and guessing a meaning would be wrong.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('a', '[.a.]'), regexp_matches('a', '[=a=]')",
      ),
    ),
    content="true|true",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_matches('a', '[[.a.]]')"),
    content="not_supported",
  )
  inspect(
    regex_call_category(db, "SELECT regexp_matches('a', '[[=a=]]')"),
    content="not_supported",
  )
}

///|
test "unsupported regex class syntax is refused, never mis-parsed" {
  let db = Database::new()
  // The one thing inline `i` cannot answer here is Unicode case folding: RE2 folds `é` and
  // `É` together, and this engine folds ASCII only, so it refuses the pattern rather than
  // shipping a near-miss.
  inspect(
    regex_call_category(db, "SELECT regexp_matches('É', '(?i)é')"),
    content="not_supported",
  )
  // ... and the same when the TEXT is non-ASCII and an `i`-folded ASCII letter is involved.
  inspect(
    regex_call_category(db, "SELECT regexp_matches('Éa', '(?i)a')"),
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
  // Lookaround, comments, angle-bracket names and backreferences are invalid Perl operators
  // in the RE2 DuckDB vendors; they are InvalidInput, not a refusal.
  let invalid = [
    "(?=a)", "(?!a)", "(?<=a)", "(?<!a)", "(?#c)", "(?<n>a)", "(?P=n)", "(?q)", "(?x)",
  ]
  for pattern in invalid {
    assert_eq(
      regex_call_category(db, "SELECT regexp_matches('ab', '" + pattern + "')"),
      "invalid_input",
    )
  }
}

///|
test "inline (?i): case-insensitive matching, scoping and clearing" {
  let db = Database::new()
  // The flag applies from where it appears to the end of its group, and `-i` clears it.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('ABC', 'abc'), regexp_matches('ABC', '(?i)abc'), regexp_matches('ABC', '(?i)(?-i)abc'), regexp_matches('ABC', '(?i-i)abc')",
      ),
    ),
    content="false|true|false|false",
  )
  // It works mid-pattern, after `^` in the corpus case, and `(?i:...)` scopes it to a group.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('xABC', 'x(?i)abc'), regexp_matches('Ab', '(?i:a)b'), regexp_matches('AB', '(?i:a)b')",
      ),
    ),
    content="true|true|false",
  )
  // A flag set inside a group is restored when that group closes.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('aB', '((?i)a)b'), regexp_matches('aB', '(a(?i)b)'), regexp_matches('Ab', '((?i)a)b')",
      ),
    ),
    content="false|true|true",
  )
  // The option `i` is the starting state, so an inline `-i` overrides it; a flag also leaks
  // to the later branches of the same group but not outside a scoped group.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('ABC', '(?-i)abc', 'i'), regexp_matches('C', 'a(?i)b|c'), regexp_matches('X', '(?i:a|b)|x')",
      ),
    ),
    content="false|true|false",
  )
  // Flags in effect at a named group carry into it; the group still restores at its close.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_extract('AB', '(?i)(?P<n>ab)', 0), regexp_extract('Ab', '(?i)(?P<n>a)b', 0)",
      ),
    ),
    content="AB|Ab",
  )
  // A non-ASCII literal OUTSIDE the `i` part needs no folding, so it is answerable.
  inspect(
    text_of(run(db, "SELECT regexp_matches('Ä1', 'Ä(?i)\\d')")),
    content="true",
  )
}

///|
test "inline (?m): ^ and $ match line boundaries, not text boundaries" {
  let db = Database::new()
  // The corpus case: with multiline mode the trailing `$` matches at the end of the first
  // line, so `.*` stops there and the unmatched tail survives the replacement.
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\nb', '^(?m)(a).*$', '\\1')")),
    content="a\nb",
  )
  // `$` is before each `\n` and at end of text; `^` is at text start and after each `\n`.
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\nb', '(?m)$', 'X', 'g')")),
    content="aX\nbX",
  )
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\nb', '(?m)^', 'X', 'g')")),
    content="Xa\nXb",
  )
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\n\\nb', '(?m)$', 'X', 'g')")),
    content="aX\nX\nbX",
  )
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\n\\nb', '(?m)^', 'X', 'g')")),
    content="Xa\nX\nXb",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches(E'a\\nb', '^b'), regexp_matches(E'a\\nb', '(?m)^b'), regexp_matches(E'a\\nb', 'a$'), regexp_matches(E'a\\nb', '(?m)a$')",
      ),
    ),
    content="false|true|false|true",
  )
  // Lines are separated by `\\n` only: a `\\r` before the `\\n` is part of the line.
  inspect(
    text_of(run(db, "SELECT regexp_matches(E'a\\r\\nb', '(?m)a$')")),
    content="false",
  )
  // `\\A` and `\\z` stay text boundaries under multiline mode.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches(E'b\\na', '(?m)\\Ab'), regexp_matches(E'a\\nb', '(?m)a\\z')",
      ),
    ),
    content="true|false",
  )
  // DuckDB's `m` OPTION is not this flag: measured 2.0.1, it only clears dot-matches-newline,
  // so `^b` still does not match after a newline.
  inspect(
    text_of(run(db, "SELECT regexp_matches(E'a\\nb', '^b', 'm')")),
    content="false",
  )
  // `(?-m)` returns to text boundaries, so `.*` cannot span the newline and nothing matches.
  inspect(
    text_of(run(db, "SELECT regexp_replace(E'a\\nb', '(?m)(?-m)^(a).*$', 'X')")),
    content="a\nb",
  )
}

///|
test "inline (?s): dot matches newlines, with the same scoping as the other flags" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches(E'a\\nb', '(?s)a.b'), regexp_matches(E'a\\nb', 'a.b')",
      ),
    ),
    content="true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches(E'a\\nb', '(?s:a.b)'), regexp_matches(E'a\\nb', '(?-s)a.b', 's')",
      ),
    ),
    content="true|false",
  )
}

///|
test "inline (?U): ungreedy swaps the greedy and lazy quantifier forms" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('aaa', '(?U)a+', 'X'), regexp_replace('aaa', '(?U)a+?', 'X'), regexp_replace('aaa', '(?U:a+)', 'X')",
      ),
    ),
    content="Xaa|X|Xaa",
  )
  // The scoped form restores greediness for the quantifier outside the group, and the flag
  // combines with `i`/`-m` in one group.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('aaa', '(?U:a+)+', 'X'), regexp_replace('aaa', '((?U)a+)', 'X')",
      ),
    ),
    content="X|Xaa",
  )
  inspect(
    text_of(
      run(
        db, "SELECT regexp_replace('aaa', '(?U-m)a+', 'X'), regexp_replace('aaa', '(?iU)a+', 'X')",
      ),
    ),
    content="Xaa|Xaa",
  )
}

///|
test "inline flag groups: valid empty forms and invalid spellings" {
  let db = Database::new()
  // `(?)` and `(?:)` are empty expressions; a scoped group may still be quantified, and a
  // group whose last atom is a flag group is not itself a bodyless flag group.
  inspect(
    text_of(
      run(
        db, "SELECT regexp_matches('ab', '(?)ab'), regexp_matches('ab', '(?:)ab'), regexp_matches('ab', '(?i:)*ab'), regexp_matches('ab', '(?i:a)*b'), regexp_matches('ab', '((?i))*ab'), regexp_matches('ab', '(a(?i))*ab')",
      ),
    ),
    content="true|true|true|true|true|true",
  )
  // A `-` with no flag after it, a second `-`, and a non-flag character are invalid.
  let invalid = [
    "(?i-)ab", "(?-)ab", "(?i--m)ab", "(?i-m-s)ab", "(?m-:x)", "(?i-m:", "(?-)",
  ]
  for pattern in invalid {
    assert_eq(
      regex_call_category(db, "SELECT regexp_matches('ab', '" + pattern + "')"),
      "invalid_input",
    )
  }
  // A flag-setting group has no body, so a repetition operator after it is invalid too.
  for pattern in ["(?i)*ab", "(?i)+ab", "(?i)?ab", "(?i){2}ab"] {
    assert_eq(
      regex_call_category(db, "SELECT regexp_matches('ab', '" + pattern + "')"),
      "invalid_input",
    )
  }
}
