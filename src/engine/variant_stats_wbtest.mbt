///|
/// STATS(...) and the VARIANT value it returns, pinned against DuckDB 2.0.1.
///
/// Every expected string below is the oracle's own output, read from @duckdb/node-api 2.0.1
/// (`SELECT <expr>::VARCHAR`), not derived from this implementation. The field sets are the
/// part that a plausible implementation gets wrong, so each rule that was measured is stated
/// once here: a NULL scalar drops its bounds but keeps its type's fields, a list with a NULL
/// element drops the child bounds, a VARCHAR set with no non-NULL value reports
/// total_string_length instead of min/max, and a NULL list's child_stats is false/false.

///|
/// The named feature a statement is refused by, failing when it executes.
fn stats_refusal(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected a refusal for '" + sql + "', but it executed")
      ""
    }
    Err(NotSupported(feature~, ..)) => feature
    Err(error) => "category:" + error.category().name()
  }
}

///|
test "stats: a constant's statistics are the VARIANT the oracle returns" {
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT STATS([3, 4])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'max': 4, 'min': 3}, 'has_no_null': true, 'has_null': false}",
  )
  inspect(
    text_of(run(db, "SELECT STATS(['hello', 'world'])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'has_unicode': false, 'max': world, 'max_string_length': 5, 'min': hello, 'min_string_length': 5}, 'has_no_null': true, 'has_null': false}",
  )
  inspect(
    text_of(run(db, "SELECT STATS([interval 1 year, interval 2 year])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'max': 2 years, 'min': 1 year}, 'has_no_null': true, 'has_null': false}",
  )
  // A scalar argument's fields are its TYPE's: an integer has bounds and no string fields.
  inspect(
    text_of(run(db, "SELECT STATS(3)")),
    content="{'approx_unique': 1, 'has_no_null': true, 'has_null': false, 'max': 3, 'min': 3}",
  )
  inspect(
    text_of(run(db, "SELECT STATS(-3)")),
    content="{'approx_unique': 1, 'has_no_null': true, 'has_null': false, 'max': -3, 'min': -3}",
  )
  // A sign is a separate token, so this is a unary fold of the DECIMAL literal; the oracle
  // answers the same value.
  inspect(
    text_of(run(db, "SELECT STATS(-1.5)")),
    content="{'approx_unique': 1, 'has_no_null': true, 'has_null': false, 'max': -1.5, 'min': -1.5}",
  )
  inspect(
    text_of(run(db, "SELECT STATS('abc')")),
    content="{'approx_unique': 1, 'has_no_null': true, 'has_null': false, 'has_unicode': false, 'max': abc, 'max_string_length': 3, 'min': abc, 'min_string_length': 3}",
  )
  // A non-ASCII bound is stored ESCAPED, per UTF-8 byte: the oracle's STATS('1234567ü') has
  // min and max '1234567\xC3\xBC', has_unicode true and a nine-BYTE max_string_length.
  inspect(
    text_of(
      run(
        db, "SELECT s.min, s.max, s.has_unicode, s.max_string_length FROM (SELECT STATS('1234567ü') s)",
      ),
    ),
    content="1234567\\xC3\\xBC|1234567\\xC3\\xBC|true|9",
  )
  // The escaping is not a display rule: it is the bound TEXT. Ordering still runs on the RAW
  // strings, so 'ü' sorts ABOVE 'z' and becomes the escaped max while 'z' stays the bare min
  // (measured: STATS(['ü','z'])).
  inspect(
    text_of(run(db, "SELECT STATS(['ü', 'z'])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'has_unicode': true, 'max': '\\\\xC3\\\\xBC', 'max_string_length': 2, 'min': z, 'min_string_length': 1}, 'has_no_null': true, 'has_null': false}",
  )
  // The same byte escape covers the ASCII characters a nested value would misread. Measured on
  // 2.0.1: STATS('a"b') stores a\x22b, STATS('a\b') stores a\x5Cb and STATS(E'a\tb') stores
  // a\x09b, while plain printable ASCII stays bare.
  inspect(
    text_of(
      run(
        db, "SELECT STATS('a\"b').min, STATS('a\\b').min, STATS('a\tb').min, STATS('a b').min",
      ),
    ),
    content="a\\x22b|a\\x5Cb|a\\x09b|a b",
  )
}

///|
test "stats: NULL rules are per type, not one rule" {
  let db = Database::new()
  // An untyped NULL carries no type-derived fields at all.
  inspect(
    text_of(run(db, "SELECT STATS(NULL)")),
    content="{'approx_unique': 1, 'has_no_null': false, 'has_null': true}",
  )
  inspect(
    text_of(run(db, "SELECT STATS(NULL::INT)")),
    content="{'approx_unique': 1, 'has_no_null': false, 'has_null': true}",
  )
  // A NULL LIST keeps child_stats, and a NULL or empty list's child flags are both false.
  inspect(
    text_of(run(db, "SELECT STATS(NULL::INT[])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': false, 'has_null': false}, 'has_no_null': false, 'has_null': true}",
  )
  inspect(
    text_of(run(db, "SELECT STATS([]::INT[])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': false, 'has_null': false}, 'has_no_null': true, 'has_null': false}",
  )
  // ONE NULL among ordered values drops both bounds; it is not a min/max over the non-NULLs.
  inspect(
    text_of(run(db, "SELECT STATS([3, NULL, 4])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': true}, 'has_no_null': true, 'has_null': false}",
  )
  // A VARCHAR set keeps its bounds when some value is non-NULL, and reports the lengths.
  inspect(
    text_of(run(db, "SELECT STATS(['a', NULL])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': true, 'has_unicode': false, 'max': a, 'max_string_length': 1, 'min': a, 'min_string_length': 1}, 'has_no_null': true, 'has_null': false}",
  )
  // The two length fields are the MINIMUM and MAXIMUM lengths of the set, not the lengths of the
  // min and max strings: the oracle reports min 'aa' with min_string_length 1 and max 'b' with
  // max_string_length 2.
  inspect(
    text_of(run(db, "SELECT STATS(['aa', 'b'])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'has_unicode': false, 'max': b, 'max_string_length': 2, 'min': aa, 'min_string_length': 1}, 'has_no_null': true, 'has_null': false}",
  )
  // A NULL-only VARCHAR set swaps the bounds for a zero max length and a zero total length.
  inspect(
    text_of(run(db, "SELECT STATS([NULL::VARCHAR])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': false, 'has_null': true, 'has_unicode': false, 'max_string_length': 0, 'total_string_length': 0}, 'has_no_null': true, 'has_null': false}",
  )
  inspect(
    text_of(run(db, "SELECT STATS(NULL::VARCHAR)")),
    content="{'approx_unique': 1, 'has_no_null': false, 'has_null': true, 'has_unicode': false, 'max_string_length': 0, 'total_string_length': 0}",
  )
  // The untyped NULL element list is a real shape: STATS([NULL]) has a child has_null.
  inspect(
    text_of(run(db, "SELECT STATS([NULL])")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': false, 'has_null': true}, 'has_no_null': true, 'has_null': false}",
  )
}

///|
test "stats: field reads are VARIANT at every depth, and case-sensitive" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT typeof(STATS([3, 4]))")), content="VARIANT")
  inspect(
    text_of(run(db, "SELECT typeof(STATS([3, 4]).child_stats)")),
    content="VARIANT",
  )
  inspect(
    text_of(run(db, "SELECT typeof(STATS([3, 4]).child_stats.min)")),
    content="VARIANT",
  )
  inspect(
    text_of(
      run(
        db, "SELECT s.child_stats.min, s.child_stats.max, s.has_null FROM (SELECT STATS([3, 4]) s)",
      ),
    ),
    content="3|4|false",
  )
  // A VARIANT's key is a JSON object key, not a SQL identifier: the oracle answers NULL for an
  // upper-case key, and for a key the value does not have.
  inspect(
    text_of(run(db, "SELECT STATS([3, 4]).CHILD_STATS, STATS([3, 4]).zzz")),
    content="NULL|NULL",
  )
  // A field read on a VARIANT that does not hold a STRUCT is NULL, not an error.
  inspect(
    text_of(run(db, "SELECT STATS(3).a, STATS(NULL::INT[]).a")),
    content="NULL|NULL",
  )
}

///|
test "stats: interval bounds use DuckDB's 30-day month" {
  let db = Database::new()
  // interval '1 month' equals interval '30 days' on DuckDB's total order, so 1 month sorts
  // above 29 days and below 31 days.
  inspect(
    text_of(
      run(
        db, "SELECT STATS([interval '1 month', interval '29 days']).child_stats.min",
      ),
    ),
    content="29 days",
  )
  inspect(
    text_of(
      run(
        db, "SELECT STATS([interval '1 month', interval '31 days']).child_stats.max",
      ),
    ),
    content="31 days",
  )
  // Equal values keep the FIRST element as both bounds, which is what the oracle does.
  inspect(
    text_of(
      run(
        db, "SELECT STATS([interval '1 month', interval '30 days']).child_stats.min, STATS([interval '1 month', interval '30 days']).child_stats.max",
      ),
    ),
    content="1 month|1 month",
  )
}

///|
test "stats: unsupported shapes are refused by name" {
  let db = Database::new()
  // A column now answers the input's statistics (stats_propagation.mbt); the two shapes below are
  // the old refusal rows, kept here so a later regression is visible where it used to be pinned.
  inspect(
    text_of(
      run(
        db, "SELECT STATS(n).min, STATS(n).max, STATS(n).has_null FROM (SELECT 1 n)",
      ),
    ),
    content="1|1|false",
  )
  inspect(
    text_of(
      run(
        db, "SELECT STATS([n]).child_stats.min, STATS([n]).child_stats.max FROM (SELECT 1 n)",
      ),
    ),
    content="1|1",
  )
  // The VARIANT surface is a real value now (variant_value.mbt), so the two constructs that
  // used to be refused here answer the oracle's value instead: a cast to VARCHAR is the
  // variant's DISPLAY text, and two statistics objects compare through the OBJECT rank (their
  // entries are walked in sorted key order). Both texts below are the oracle's own.
  inspect(
    text_of(run(db, "SELECT STATS([3, 4])::VARCHAR")),
    content="{'approx_unique': 1, 'child_stats': {'has_no_null': true, 'has_null': false, 'max': 4, 'min': 3}, 'has_no_null': true, 'has_null': false}",
  )
  inspect(
    text_of(run(db, "SELECT STATS([3, 4]) = STATS([3, 4])")),
    content="true",
  )
  inspect(
    text_of(run(db, "SELECT STATS([3, 4]) = STATS([3, 5])")),
    content="false",
  )
  // STATS over a VARIANT argument is still refused: DuckDB reports the variant's SHREDDING
  // statistics (shredding_state, fully_shredded, ...), a shape this engine has not pinned. The
  // refusal moved from the parser's type name to this named gap.
  inspect(
    stats_refusal(db, "SELECT STATS(1::VARIANT)"),
    content="scalar function: STATS over VARIANT",
  )
  // The retired refusal rows move to constructs that are STILL refused, so the "named refusal"
  // coverage is not lost with them: arithmetic over a variant and a cast from a variant back to
  // a typed LIST both stay named.
  inspect(
    stats_refusal(db, "SELECT STATS([3, 4]) + 1"),
    content="arithmetic over VARIANT",
  )
  inspect(
    stats_refusal(db, "SELECT (([1, 2]::VARIANT))::INT[]"),
    content="CAST from VARIANT to INTEGER[]",
  )
}

///|
test "stats: the no-value registry path keeps a named refusal" {
  // The binder answers STATS for a constant argument; this registry entry is the path that has
  // no argument value at all. It stays a named refusal so a later caller cannot get a wrong
  // answer from it.
  let failure = try {
    ignore(scalar_type("stats", [LogicalType::Varchar]))
    None
  } catch {
    error => Some(error)
  }
  match failure {
    Some(NotSupported(feature~, ..)) =>
      inspect(feature, content="scalar function: STATS (VARIANT)")
    Some(other) => fail("wrong error class: " + other.message())
    None => fail("the scalar registry answered stats without an argument value")
  }
}
