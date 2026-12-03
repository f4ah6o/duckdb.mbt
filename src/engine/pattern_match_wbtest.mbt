///|
/// LIKE / ILIKE / GLOB and their ESCAPE clause, plus chr/repeat. Every expected value is
/// taken from the pinned libduckdb 2.0.1 oracle or from the corpus's own recorded answers.

///|
test "LIKE: wildcards, empty pattern, and NULL" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT 'aaa' LIKE 'aaa', 'aaa' LIKE 'bbb', 'aaa' LIKE 'a_a', 'aaa' LIKE 'a_', 'aaa' LIKE '__%', 'aaa' LIKE '____%'",
      ),
    ),
    content="true|false|true|false|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'ababac' LIKE '%abac', 'ababac' LIKE '%%%abac', 'ababac' LIKE 'abab%%%%%', 'ababac' LIKE '%%%a%%%b%%a%b%%%%%a%c%%', 'ababac' LIKE '%%%a%%%b%%a%b%%%%%a%d%%'",
      ),
    ),
    content="true|true|true|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'zebra elephant tiger horse' LIKE '', 'zebra elephant tiger horse' LIKE '%', 'zebra elephant tiger horse' LIKE 'zebra%', 'zebra elephant tiger horse' LIKE '%horse'",
      ),
    ),
    content="false|true|true|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'aaa' LIKE NULL, NULL LIKE 'aaa', 'aaa' NOT LIKE 'bbb', 'aaa' NOT LIKE 'aaa'",
      ),
    ),
    content="NULL|NULL|true|false",
  )
  // `_` is one Unicode code point, not one byte.
  inspect(
    text_of(run(db, "SELECT 'ö' LIKE '_', 'öä' LIKE '__', 'a' LIKE 'A'")),
    content="true|true|false",
  )
}

///|
test "LIKE: the ESCAPE clause" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT '%++' LIKE '*%++' ESCAPE '*', '%++' NOT LIKE '*%++' ESCAPE '*', '%' LIKE '*%' ESCAPE '*'",
      ),
    ),
    content="true|false|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT '_ ' LIKE '*_ ' ESCAPE '*', ' a ' LIKE '*_ ' ESCAPE '*', '*%' NOT LIKE '*%' ESCAPE '*'",
      ),
    ),
    content="true|false|true",
  )
  // An empty ESCAPE string means there is no escape character at all.
  inspect(
    text_of(
      run(db, "SELECT '%_' LIKE '%_' ESCAPE '', 'a_c' LIKE 'a\\_c' ESCAPE ''"),
    ),
    content="true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'abc' LIKE 'abc%%' ESCAPE '%', 'abc%' LIKE 'abc%%' ESCAPE '%'",
      ),
    ),
    content="false|true",
  )
  // A trailing escape character is an error, but only when the matcher reaches it: the oracle
  // answers false for a pattern whose literal prefix already failed.
  inspect(
    grammar_refusal(db, "SELECT 'abcd' LIKE 'abc#' ESCAPE '#'").contains(
      "must not end with escape character",
    ),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT 'xyz' LIKE 'abc#' ESCAPE '#'")),
    content="false",
  )
  // ESCAPE must be empty or one character.
  inspect(
    grammar_refusal(db, "SELECT '%_' LIKE '%_' ESCAPE '**'").contains(
      "must be empty or one character",
    ),
    content="true",
  )
  // A NULL escape makes the whole predicate NULL rather than an error.
  inspect(text_of(run(db, "SELECT 'a' LIKE 'a' ESCAPE NULL")), content="NULL")
}

///|
test "ILIKE: Unicode folding through the simple lowercase mapping" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT 'aaa' ILIKE 'aAa', 'aaa' ILIKE '%A', 'aaa' ILIKE 'A%', 'aaa' ILIKE 'A_a', 'aaa' ILIKE 'a_'",
      ),
    ),
    content="true|true|true|true|false",
  )
  inspect(
    text_of(
      run(db, "SELECT 'ababac' NOT ILIKE '%Abac', 'ababac' ILIKE '%%%aBac'"),
    ),
    content="false|true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'a%c' ilike 'a$%C' escape '$', 'A%C' ilike 'a$%c' escape '$', 'a%c' ilike 'a$%C' escape '/'",
      ),
    ),
    content="true|true|false",
  )
  // The fold is the SIMPLE LOWERCASE mapping, not upper() and not Unicode case folding. The
  // oracle decides each of these, and the three FALSE answers are the whole difference:
  // dotless i and final sigma would match under upper(), and sharp S would match under full
  // case folding.
  inspect(
    text_of(
      run(
        db, "SELECT 'MÜHLEISEN' ILIKE 'mühleisen', 'İ' ILIKE 'i', 'ß' ILIKE 'ẞ', 'ı' ILIKE 'I', 'ς' ILIKE 'Σ', 'ß' ILIKE 'SS'",
      ),
    ),
    content="true|true|true|false|false|false",
  )
  // One code point per wildcard, whatever its UTF-8 length.
  inspect(
    text_of(
      run(
        db, "SELECT 'öäb' ILIKE 'Ö%B', 'aaÄ' ILIKE 'A_ä', '🦆' ILIKE '_', '🦆' ILIKE '__'",
      ),
    ),
    content="true|true|true|false",
  )
  // The oracle lowercases the pattern before it matches, so the ESCAPE character is folded
  // with it: 'aA' with ESCAPE 'A' is a literal "a" that does not match "ab", NOT a trailing
  // escape. The raw-pattern reading is what LIKE does, and it errors instead.
  inspect(
    text_of(run(db, "SELECT 'ab' ILIKE 'aA' ESCAPE 'A'")),
    content="false",
  )
  let folded_trailing = grammar_refusal(
    db, "SELECT 'aab' ILIKE 'aaA' ESCAPE 'A'",
  )
  inspect(
    folded_trailing.contains("must not end with escape character"),
    content="true",
  )
  let raw_trailing = grammar_refusal(db, "SELECT 'ab' LIKE 'aA' ESCAPE 'A'")
  inspect(
    raw_trailing.contains("must not end with escape character"),
    content="true",
  )
  // An escape string must be one BYTE, so a one-code-point multi-byte character is refused by
  // both operators. DuckDB's message calls it an invalid escape string.
  for
    sql in [
      "SELECT 'abc' LIKE 'abc' ESCAPE 'Σ'", "SELECT 'abc' ILIKE 'abc' ESCAPE 'Σ'",
      "SELECT 'a%c' LIKE 'a$%C' ESCAPE '///'",
    ] {
    let message = grammar_refusal(db, sql)
    inspect(message.contains("Invalid escape string"), content="true")
  }
}

///|
test "GLOB: wildcards, classes, ranges, negation and escapes" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT 'aaa' GLOB '*', 'aaa' GLOB 'a?a', 'aaa' GLOB 'a?', 'aaa' GLOB '??*', 'aaa' GLOB '????*'",
      ),
    ),
    content="true|true|false|true|false",
  )
  inspect(
    text_of(
      run(db, "SELECT '' GLOB '', 'abc' GLOB '', 'ab' GLOB 'a**', 'A' GLOB 'a'"),
    ),
    content="true|false|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT '3' GLOB '[0-9]', 'a' GLOB '[0-9]', '6' GLOB '[1-35-7]', '4' GLOB '[1-35-7]'",
      ),
    ),
    content="true|false|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'a' GLOB '[a-]', '-' GLOB '[a-]', 'b' GLOB '[a-]', 'x' GLOB '[a-]'",
      ),
    ),
    content="true|true|false|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'a' GLOB '[!0-9]', '1' GLOB '[!0-9]', 'b' GLOB '[^a]', '?' GLOB '[?]', '*' GLOB '[*]'",
      ),
    ),
    content="true|false|false|true|true",
  )
  // `]` as the first character of a class is literal.
  inspect(
    text_of(run(db, "SELECT '3]' GLOB '[]3][]]', ']' GLOB '[]]'")),
    content="true|true",
  )
  // An unterminated class matches nothing, it is not an error.
  inspect(
    text_of(
      run(
        db, "SELECT '4' GLOB '[', '3' GLOB '[3', '3' GLOB '[3-', 'abc' GLOB '*['",
      ),
    ),
    content="false|false|false|false",
  )
  // A backslash escapes the next character; a trailing backslash matches nothing.
  inspect(
    text_of(
      run(
        db, "SELECT '*' GLOB '\\*', 'a' GLOB '\\*', 'a' GLOB '\\a', '3' GLOB '\\'",
      ),
    ),
    content="true|false|true|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT 'ö' GLOB '?', 'öä' GLOB '??', 'a' GLOB NULL, NULL GLOB 'a'",
      ),
    ),
    content="true|true|NULL|NULL",
  )
}

///|
test "LIKE family: non-VARCHAR operands are refused by name" {
  let db = Database::new()
  inspect(
    grammar_refusal(db, "SELECT 1 LIKE '1'").contains("operator: LIKE"),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT true GLOB '*'").contains("operator: GLOB"),
    content="true",
  )
}

///|
test "SIMILAR TO is a full regular-expression match" {
  let db = Database::new()
  // DuckDB 2.0.1 desugars SIMILAR TO to regexp_full_match: `%` and `_` are NOT wildcards and
  // `^` is an anchor, so only a pattern that consumes the whole text can match.
  inspect(
    text_of(
      run(
        db, "SELECT 'aaa' SIMILAR TO '.*', 'aaa' SIMILAR TO 'a.*', 'aaa' SIMILAR TO '^a', 'aaa' SIMILAR TO 'a[a-z]{2}', 'aaa' SIMILAR TO 'a%', 'abc' SIMILAR TO 'a.c', 'abc' SIMILAR TO 'b'",
      ),
    ),
    content="true|true|false|true|false|true|false",
  )
  inspect(
    text_of(
      run(db, "SELECT 'abc' NOT SIMILAR TO 'a.*', 'abc' NOT SIMILAR TO 'b'"),
    ),
    content="false|true",
  )
}

///|
test "chr and repeat" {
  let db = Database::new()
  // chr counts code points: chr(128512) is the emoji, one code point.
  inspect(
    text_of(run(db, "SELECT chr(65), chr(9), chr(128512)")),
    content="A|	|😀",
  )
  inspect(
    grammar_refusal(db, "SELECT chr(-1)").contains("Invalid UTF8 Codepoint"),
    content="true",
  )
  inspect(
    grammar_refusal(db, "SELECT chr(1114112)").contains(
      "Invalid UTF8 Codepoint",
    ),
    content="true",
  )
  inspect(
    text_of(
      run(
        db, "SELECT repeat('ab', 3), repeat('ab', 0), repeat('ab', -1), repeat('ab', NULL), repeat('', 5)",
      ),
    ),
    content="ababab|||NULL|",
  )
}

///|
/// DuckDB's symbolic LIKE family: `~~` is LIKE, `~~*` is ILIKE, `!~~` and `!~~*` negate them.
///
/// Oracle-checked on 2.0.1. Two asymmetries are load bearing and are not guessed:
///   * the POSITIVE forms take ESCAPE (`'a%' ~~ 'a!%' ESCAPE '!'` is true), while the NEGATED
///     ones have only the two-argument overload there, so an ESCAPE after `!~~` is its binder
///     error and is left as a rejection here rather than swallowed as a third argument;
///   * `!~` and `!~*` keep their REGEX meaning, which the longer `!~~`/`!~~*` tokens must not
///     steal.
test "the symbolic LIKE and ILIKE operators" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT 'a' ~~ 'a', 'a' ~~ 'A', 'a' ~~* 'A', 'abc' !~~ 'abd', 'a' !~~* 'A'",
      ),
    ),
    content="true|false|true|true|false",
  )
  // ESCAPE reaches the symbolic spelling of LIKE and ILIKE.
  inspect(
    text_of(
      run(db, "SELECT 'a%' ~~ 'a!%' ESCAPE '!', 'a%' ~~* 'a!%' ESCAPE '!'"),
    ),
    content="true|true",
  )
  // The regex negation operators are untouched.
  inspect(
    text_of(run(db, "SELECT 'abc' !~ 'b', 'abc' !~* 'B'")),
    content="false|false",
  )
  // A non-VARCHAR operand is refused through the same LIKE operator as the keyword spelling
  // (the corpus's own refusals carry that name; see the test above).
  inspect(
    grammar_refusal(db, "SELECT 1 ~~ 'a'").contains("operator: LIKE"),
    content="true",
  )
  // NOT LIKE keeps its three-argument overload: NOT (x LIKE y ESCAPE e).
  inspect(
    text_of(run(db, "SELECT 'a%' NOT LIKE 'a!%' ESCAPE '!'")),
    content="false",
  )
}
