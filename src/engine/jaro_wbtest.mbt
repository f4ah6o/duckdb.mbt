///|
/// A tight value check for the similarity scores: the expected doubles are DuckDB 2.0.1's
/// values for the same pairs, taken from the corpus's own expectation file and its measured
/// full-precision forms. 1e-15 absolute is tight enough to catch a changed transposition rule
/// or prefix weight and loose enough not to depend on the last bit of a libm call.
fn jaro_close(actual : Double, expected : Double) -> Unit raise {
  inspect((actual - expected).abs() <= 1.0e-15, content="true")
}

///|
/// A string of `count` zeroes, for the long-common-prefix cutoff case.
fn zeros(count : Int32) -> String {
  let builder = StringBuilder()
  for i = 0; i < count; i = i + 1 {
    builder.write_char('0')
  }
  builder.to_string()
}

///|
/// Jaro and Jaro-Winkler values over CHARACTERS. The corpus's test_jaro_winkler.test pins the
/// same numbers as six-decimal text cells, which is why the harness's ApproxEqual rule is what
/// makes them judgeable at all.
test "jaro: similarity values measured on 2.0.1" {
  jaro_close(
    jaro_winkler_chars("CRATE".to_array(), "TRACE".to_array(), 0.0),
    0.7333333333333334,
  )
  jaro_close(
    jaro_chars("CRATE".to_array(), "TRACE".to_array(), 0.0),
    0.7333333333333334,
  )
  jaro_close(
    jaro_winkler_chars("DwAyNE".to_array(), "DuANE".to_array(), 0.0),
    0.8400000000000001,
  )
  jaro_close(
    jaro_winkler_chars("0".to_array(), "00".to_array(), 0.0),
    0.8500000000000001,
  )
  jaro_close(
    jaro_winkler_chars("foo".to_array(), "foo ".to_array(), 0.0),
    0.9416666666666667,
  )
  jaro_close(
    jaro_winkler_chars("frog".to_array(), "fog".to_array(), 0.0),
    0.9249999999999999,
  )
  jaro_close(
    jaro_winkler_chars("hello".to_array(), "hallo".to_array(), 0.0),
    0.88,
  )
  // Character-based, not byte-based: a two-byte character matches a two-byte character as ONE
  // character, and the transposition count is over characters.
  jaro_close(
    jaro_chars("éabc".to_array(), "aébc".to_array(), 0.0),
    0.9166666666666666,
  )
  // Empty strings are 0, not 1 (measured; the Jaro-Winkler library's empty/empty answer).
  jaro_close(jaro_winkler_chars([], [], 0.0), 0.0)
  jaro_close(jaro_winkler_chars("foo".to_array(), "foo".to_array(), 0.0), 1.0)
  jaro_close(jaro_winkler_chars("fly".to_array(), "ant".to_array(), 0.0), 0.0)
}

///|
/// The score cutoff, including the Jaro-Winkler cutoff TRANSFORMATION: with a cutoff above
/// 0.7 the Jaro pass uses a reduced cutoff derived from the prefix weight, so a pair the oracle
/// scores at 0.9938 is not zeroed before the boost. The threshold cases are the corpus's own.
test "jaro: score cutoffs and the winkler transformation" {
  // A plain cutoff below the value leaves it alone; one above it answers 0.
  jaro_close(
    jaro_chars("abc".to_array(), "abd".to_array(), 0.5),
    0.7777777777777777,
  )
  jaro_close(jaro_chars("abc".to_array(), "abd".to_array(), 0.9), 0.0)
  jaro_close(
    jaro_winkler_chars("CRATE".to_array(), "TRACE".to_array(), 0.6),
    0.7333333333333334,
  )
  jaro_close(
    jaro_winkler_chars("CRATE".to_array(), "TRACE".to_array(), 0.8),
    0.0,
  )
  // 63 zeros against 64 zeros: the corpus writes 0.9938 for cutoff 0.9 and 0.0 for 0.995.
  // The upstream strings are 63 and 65 zeroes (not 64): the oracle's 0.9938461538461538 is
  // (1 + 63/65 + 1)/3 boosted by the four-character common prefix.
  let z63 = zeros(63)
  let z65 = zeros(65)
  jaro_close(
    jaro_winkler_chars(z63.to_array(), z65.to_array(), 0.9),
    0.9938461538461538,
  )
  jaro_close(jaro_winkler_chars(z63.to_array(), z65.to_array(), 0.995), 0.0)
}

///|
/// The SQL surface: DOUBLE for every input, NULL propagation (including a constant NULL beside a
/// column), the three-argument form, and the binder errors DuckDB reports for a non-VARCHAR
/// argument and for a non-numeric cutoff. `jaro_similarity(1, '1')` is a Binder error on 2.0.1
/// because there is no implicit numeric-to-VARCHAR cast for this call.
test "jaro: SQL surface and binder rules" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select typeof(jaro_similarity('a', 'b')), typeof(jaro_winkler_similarity('a', 'b', 0.5)), jaro_similarity(NULL, NULL), jaro_winkler_similarity('foo', NULL)",
      ),
    ),
    content="DOUBLE|DOUBLE|NULL|NULL",
  )
  // A constant NULL argument produces a NULL vector, one row per input row.
  inspect(
    text_of(
      run(
        db, "select jaro_similarity(NULL, other) from (values ('duck'), ('db')) t(other)",
      ),
    ),
    content="NULL ; NULL",
  )
  // A per-row cutoff column and a two-argument call agree with the scalar form.
  inspect(
    text_of(
      run(
        db, "SELECT jaro_similarity(a, b, cutoff) FROM (VALUES ('CRATE', 'TRACE', 0.6), ('fly', 'ant', 0.8)) t(a, b, cutoff)",
      ),
    ),
    content="0.7333333333333334 ; 0",
  )
  for
    sql in [
      "select jaro_similarity(1, '1')", "select jaro_similarity('a')", "select jaro_similarity('a','b',0.5,1)",
      "select jaro_similarity('a','b','0.5')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must be a binder error")
      Err(error) => inspect(error.category().name(), content="binder")
    }
  }
}
