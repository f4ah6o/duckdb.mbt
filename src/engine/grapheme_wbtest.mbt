///|
/// The `*_grapheme` string functions, pinned against the DuckDB 2.0.1 node-api oracle.
///
/// The boundary cases in grapheme_oracle_wbtest.mbt are recorded from the oracle by
/// scripts/generate_grapheme_tables.mjs; the assertions here are the rule-level and window-level
/// facts an implementer is most likely to get backwards, each measured the same way.

///|
/// Run one statement and render its result as canonical text, or its error category.
fn grapheme_run(db : Database, sql : String) -> String {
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
/// A string from code points, for the recorded cases (whose code points include control
/// characters and unassigned planes that a source literal cannot carry readably).
fn grapheme_case_source(codes : Array[Int32]) -> String {
  let out = StringBuilder()
  for code in codes {
    out.write_char(code.unsafe_to_char())
  }
  out.to_string()
}

///|
/// Cluster offsets as one comparable string.
fn grapheme_offsets_text(values : Array[Int32]) -> String {
  let parts : Array[String] = []
  for value in values {
    parts.push(value.to_string())
  }
  parts.join(",")
}

///|
/// Every recorded case's cluster boundaries, against the oracle that produced them.
///
/// The cases cover every pair of (break class, InCB class, pictographic) representatives, so a
/// wrong rule order or a property set confused with another class shows up as a shifted offset
/// rather than as a plausible count.
test "grapheme cluster boundaries match DuckDB 2.0.1 on recorded cases" {
  let cases = grapheme_oracle_cases()
  assert_true(cases.length() > 500)
  for index = 0; index < cases.length(); index = index + 1 {
    let (codes, expected) = cases[index]
    let got = grapheme_cluster_starts(grapheme_case_source(codes))
    assert_true(
      grapheme_offsets_text(got) == grapheme_offsets_text(expected),
      msg="case " +
        index.to_string() +
        " expected [" +
        grapheme_offsets_text(expected) +
        "] got [" +
        grapheme_offsets_text(got) +
        "]",
    )
  }
}

///|
/// The property tables classify the code points the rules read.
test "grapheme property tables classify the probing code points" {
  // CR, LF and ZWJ are single code points, not table entries.
  assert_true(grapheme_break_of(0x0D) == GcCr)
  assert_true(grapheme_break_of(0x0A) == GcLf)
  assert_true(grapheme_break_of(0x200D) == GcZwj)
  // Control includes the format and separator characters, and NOT CR/LF (which GB4/GB5 name
  // separately) and not ZWNJ (which is Extend).
  assert_true(grapheme_break_of(0x01) == GcControl)
  assert_true(grapheme_break_of(0x2028) == GcControl)
  assert_true(grapheme_break_of(0x200C) == GcExtend)
  // Extend, SpacingMark: U+0301 combines, U+093E is a spacing mark. They differ for GB11.
  assert_true(grapheme_break_of(0x0301) == GcExtend)
  assert_true(grapheme_break_of(0x093E) == GcSpacingMark)
  assert_true(grapheme_break_of(0x0600) == GcPrepend)
  assert_true(grapheme_break_of(0x1F1E6) == GcRegionalIndicator)
  assert_true(grapheme_break_of(0x1100) == GcHangulL)
  assert_true(grapheme_break_of(0x1161) == GcHangulV)
  assert_true(grapheme_break_of(0x11A8) == GcHangulT)
  assert_true(grapheme_break_of(0xAC00) == GcHangulLv)
  assert_true(grapheme_break_of(0xAC01) == GcHangulLvt)
  assert_true(grapheme_break_of(0x61) == GcOther)
  // The extended jamo blocks are the same classes as the base ones.
  assert_true(grapheme_break_of(0xA960) == GcHangulL)
  assert_true(grapheme_break_of(0xD7B0) == GcHangulV)
  assert_true(grapheme_break_of(0xD7CB) == GcHangulT)
  // Extended_Pictographic is orthogonal to the break class: these are Other/pictographic.
  assert_true(grapheme_break_of(0x1F986) == GcOther)
  assert_true(grapheme_is_extended_pictographic(0x1F986))
  assert_true(grapheme_is_extended_pictographic(0x1F466))
  // An unassigned position inside an emoji block is NOT pictographic in the pin.
  assert_true(!grapheme_is_extended_pictographic(0x1F02C))
  // InCB is a separate property from Grapheme_Cluster_Break: U+094D is a linker, U+0915 a
  // consonant, and U+034F is one of the 1241 GCB=Extend code points the oracle does NOT put in
  // InCB=Extend (U+0301, by contrast, is in both).
  assert_true(grapheme_indic_break_of(0x094D) == IncbLinker)
  assert_true(grapheme_indic_break_of(0x0915) == IncbConsonant)
  assert_true(grapheme_indic_break_of(0x0301) == IncbExtend)
  assert_true(grapheme_indic_break_of(0x034F) == IncbNone)
  assert_true(grapheme_indic_break_of(0x200D) == IncbExtend)
}

///|
/// LENGTH_GRAPHEME counts clusters, and the pin splits CR LF.
test "length_grapheme matches DuckDB 2.0.1" {
  let db = Database::new()
  inspect(grapheme_run(db, "select length_grapheme('')"), content="0")
  inspect(grapheme_run(db, "select length_grapheme('abc')"), content="3")
  // One code point, one cluster, even when it is three UTF-8 bytes.
  inspect(grapheme_run(db, "select length_grapheme(chr(129414))"), content="1")
  // A combining mark joins its base: 'e' + 30 combining acute accents is ONE cluster.
  inspect(
    grapheme_run(db, "select length_grapheme('e' || repeat(chr(769), 30))"),
    content="1",
  )
  // A regional indicator pair is one cluster, and pairs start from the beginning.
  inspect(
    grapheme_run(db, "select length_grapheme(chr(127475) || chr(127473))"),
    content="1",
  )
  inspect(
    grapheme_run(
      db, "select length_grapheme(chr(127475) || chr(127473) || chr(127475))",
    ),
    content="2",
  )
  // CR and LF on their own are ordinary breaks.
  inspect(
    grapheme_run(db, "select length_grapheme(chr(13) || chr(13))"),
    content="2",
  )
  inspect(
    grapheme_run(db, "select length_grapheme(chr(10) || chr(13))"),
    content="2",
  )
  // A pure-ASCII string is answered one cluster per code point, which is what the pin does
  // (its ASCII fast path), so CR LF is two clusters here rather than the UAX #29 one.
  inspect(
    grapheme_run(db, "select length_grapheme(chr(13) || chr(10))"),
    content="2",
  )
  inspect(
    grapheme_run(db, "select length_grapheme('a' || chr(13) || chr(10) || 'b')"),
    content="4",
  )
  inspect(
    grapheme_run(
      db, "select substring_grapheme('a' || chr(13) || chr(10) || 'b', 1, 2)",
    ),
    content="a\r",
  )
  // Adding a multi-byte character makes the pin contradict ITSELF: length_grapheme then joins
  // the pair while left_grapheme of the same string still splits it, so the engine refuses the
  // shape by name instead of answering one of the two answers.
  inspect(
    grapheme_run(db, "select length_grapheme(chr(169) || chr(13) || chr(10))"),
    content="ERROR[not_supported]",
  )
  inspect(
    grapheme_run(
      db, "select length_grapheme('a' || chr(13) || chr(10) || 'b' || chr(169))",
    ),
    content="ERROR[not_supported]",
  )
  inspect(
    grapheme_run(
      db, "select substring_grapheme('a' || chr(13) || chr(10) || chr(169), 1, 2)",
    ),
    content="ERROR[not_supported]",
  )
  // A control character breaks on both sides, so a following combining mark is its own
  // cluster.
  inspect(
    grapheme_run(db, "select length_grapheme(chr(1) || chr(769))"),
    content="2",
  )
  // NULL in, NULL out.
  inspect(grapheme_run(db, "select length_grapheme(NULL)"), content="NULL")
}

///|
/// The cluster-count strings of the SQLLogicTest corpus are one cluster each.
test "the corpus cluster table is one cluster per row" {
  let db = Database::new()
  // zwj: repeat('🦆' || chr(8205), 20) || '🦆'
  inspect(
    grapheme_run(
      db, "select length_grapheme(repeat(chr(129414) || chr(8205), 20) || chr(129414))",
    ),
    content="1",
  )
  // family: '👨‍👩‍👧‍👦'
  inspect(
    grapheme_run(
      db, "select length_grapheme(chr(128104) || chr(8205) || chr(128105) || chr(8205) || chr(128103) || chr(8205) || chr(128102))",
    ),
    content="1",
  )
  // flag: '🇳🇱'
  inspect(
    grapheme_run(db, "select length_grapheme(chr(127475) || chr(127473))"),
    content="1",
  )
  // combining: 'e' || repeat(chr(769), 30)
  inspect(
    grapheme_run(db, "select length_grapheme('e' || repeat(chr(769), 30))"),
    content="1",
  )
  // hangul: chr(4352) || chr(4449) || chr(4520)
  inspect(
    grapheme_run(
      db, "select length_grapheme(chr(4352) || chr(4449) || chr(4520))",
    ),
    content="1",
  )
  // indic: chr(2325) || chr(2381) || chr(2359) -- the virama is a linker, so GB9c joins it.
  inspect(
    grapheme_run(
      db, "select length_grapheme(chr(2325) || chr(2381) || chr(2359))",
    ),
    content="1",
  )
  // spacing_mark: 'a' || chr(2366)
  inspect(
    grapheme_run(db, "select length_grapheme('a' || chr(2366))"),
    content="1",
  )
  // prepend: chr(1536) || chr(1537) || 'x'
  inspect(
    grapheme_run(db, "select length_grapheme(chr(1536) || chr(1537) || 'x')"),
    content="1",
  )
}

///|
/// SUBSTRING_GRAPHEME uses SUBSTRING's window over cluster indices.
///
/// The string is 🦆 [🇳🇱] [é a b]: five clusters over seven code points, so a window that
/// counts code points would land inside a cluster. Expected values are the oracle's.
test "substring_grapheme windows match DuckDB 2.0.1" {
  let db = Database::new()
  let value = "chr(129414) || chr(127475) || chr(127473) || 'e' || chr(769) || 'ab'"
  // A negative start counts from the end, and a positive count runs to the right.
  inspect(
    grapheme_run(
      db,
      "select substring_grapheme(" +
      value +
      ", -4, 1) = chr(127475) || chr(127473), substring_grapheme(" +
      value +
      ", -4, 2) = chr(127475) || chr(127473) || 'e' || chr(769)",
    ),
    content="true | true",
  )
  // A negative count selects clusters to the LEFT of the start.
  inspect(
    grapheme_run(
      db,
      "select substring_grapheme(" +
      value +
      ", -4, -1) = chr(129414), substring_grapheme(" +
      value +
      ", -1, -3) = chr(127475) || chr(127473) || 'e' || chr(769) || 'a'",
    ),
    content="true | true",
  )
  // A window that starts inside the first cluster keeps the whole cluster.
  inspect(
    grapheme_run(
      db,
      "select substring_grapheme(" +
      value +
      ", -5, 1) = chr(129414), substring_grapheme(" +
      value +
      ", 0, 2) = chr(129414)",
    ),
    content="true | true",
  )
  // The two-argument form runs to the end of the string.
  inspect(
    grapheme_run(db, "select substring_grapheme(" + value + ", 1) = " + value),
    content="true",
  )
  // A start past the end is empty, and so is a window entirely before the start.
  inspect(
    grapheme_run(
      db,
      "select substring_grapheme(" +
      value +
      ", 6, 1) = '', substring_grapheme(" +
      value +
      ", -8, 2) = ''",
    ),
    content="true | true",
  )
  // The oracle's own odd cases from the corpus.
  inspect(
    grapheme_run(
      db, "select substring_grapheme('ääääää', -10, 2), substring_grapheme('ääääää', -10, 5), substring_grapheme('ääääää', -10, 6)",
    ),
    content=" | ä | ää",
  )
  inspect(
    grapheme_run(db, "select substring_grapheme('abcdé', -7, 4)"),
    content="ab",
  )
  // NULL propagates from any argument.
  inspect(
    grapheme_run(
      db, "select substring_grapheme(NULL, 1), substring_grapheme('abc', NULL), substring_grapheme('abc', 1, NULL)",
    ),
    content="NULL | NULL | NULL",
  )
}

///|
/// LEFT_GRAPHEME and RIGHT_GRAPHEME, mirrored around the cluster count.
test "left_grapheme and right_grapheme match DuckDB 2.0.1" {
  let db = Database::new()
  let value = "chr(129414) || chr(127475) || chr(127473) || 'e' || chr(769) || 'ab'"
  inspect(
    grapheme_run(
      db,
      "select left_grapheme(" +
      value +
      ", 2) = chr(129414) || chr(127475) || chr(127473), right_grapheme(" +
      value +
      ", 2) = 'ab'",
    ),
    content="true | true",
  )
  // A negative left count drops clusters from the end; a negative right count drops them from
  // the front.
  inspect(
    grapheme_run(
      db,
      "select left_grapheme(" +
      value +
      ", -1) = chr(129414) || chr(127475) || chr(127473) || 'e' || chr(769) || 'a', right_grapheme(" +
      value +
      ", -1) = chr(127475) || chr(127473) || 'e' || chr(769) || 'ab'",
    ),
    content="true | true",
  )
  // A count past the end is the whole string, and INT64_MIN saturates to the empty string.
  inspect(
    grapheme_run(
      db,
      "select left_grapheme(" +
      value +
      ", 9) = " +
      value +
      ", right_grapheme(" +
      value +
      ", 9) = " +
      value,
    ),
    content="true | true",
  )
  inspect(
    grapheme_run(
      db, "select left_grapheme('abc', -9223372036854775808) = '', right_grapheme('abc', -9223372036854775808) = ''",
    ),
    content="true | true",
  )
  // NULL propagates.
  inspect(
    grapheme_run(
      db, "select left_grapheme(NULL, 1), right_grapheme('abc', NULL)",
    ),
    content="NULL | NULL",
  )
}

///|
/// The bind-time rules: the functions take BIGINT counts and do not narrow a HUGEINT.
test "grapheme binding refusals match DuckDB 2.0.1" {
  let db = Database::new()
  // 9223372036854775808 does not fit BIGINT. DuckDB answers a Binder Error instead of
  // saturating, so the engine must refuse rather than return a value.
  inspect(
    grapheme_run(db, "select right_grapheme('a', 9223372036854775808)"),
    content="ERROR[binder]",
  )
  inspect(
    grapheme_run(db, "select substring_grapheme('a', 9223372036854775808)"),
    content="ERROR[binder]",
  )
  // A non-VARCHAR source and a non-integer count have no matching overload either.
  inspect(
    grapheme_run(db, "select length_grapheme(1)"),
    content="ERROR[binder]",
  )
  inspect(
    grapheme_run(db, "select left_grapheme('a', 1.5)"),
    content="ERROR[binder]",
  )
  inspect(
    grapheme_run(db, "select substring_grapheme('a')"),
    content="ERROR[binder]",
  )
  // INT64_MIN is a legal BIGINT, so it binds (and answers the empty string).
  inspect(
    grapheme_run(db, "select right_grapheme('a', -9223372036854775808)"),
    content="",
  )
}
