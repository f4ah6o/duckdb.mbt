///|
/// STRIP_ACCENTS: the measured rule is per code point -- a precomposed character becomes its
/// base letter, a combining mark disappears, everything else is unchanged -- followed by
/// Hangul recomposition, exactly as NFC does once every combining mark is gone.
///
/// Oracle-checked against 2.0.1. The exhaustive evidence lives in the generated
/// strip_accents_oracle_wbtest.mbt (1011 recorded cases) and in
/// scripts/generate_strip_accents_tables.mjs (every changed code point in context, every
/// Hangul composition pair, and 512 seeded random strings).
test "strip_accents: accents, marks and the pin's non-normalizing cases" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select strip_accents('MotörHead'), strip_accents('ÿ'), strip_accents('café')",
      ),
    ),
    content="MotorHead|y|cafe",
  )
  // The pin leaves a decomposition that is not base+marks alone: U+01C4 decomposes to two base
  // letters, U+FB01 is a compatibility ligature, and a Hangul syllable is left composed.
  inspect(
    text_of(
      run(
        db, "select strip_accents('Ǆ'), strip_accents('ﬁ'), strip_accents(chr(54632))",
      ),
    ),
    content="Ǆ|ﬁ|함",
  )
  inspect(
    text_of(
      run(db, "select strip_accents('e' || chr(769)), strip_accents(NULL)"),
    ),
    content="e|NULL",
  )
}

///|
/// Hangul recomposition is the one context step: a choseong jamo followed by a jungseong jamo
/// becomes the LV syllable, and adding a jongseong jamo makes it LVT (oracle: U+1112 U+1161 is
/// 하 and U+1112 U+1161 U+11AB is 한).
test "strip_accents: Hangul jamo recompose like NFC" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select strip_accents(chr(4370) || chr(4449)), strip_accents(chr(4370) || chr(4449) || chr(4523))",
      ),
    ),
    content="하|한",
  )
}

///|
/// The corpus steps that need `strip_accents` expect an error from the INVALID UTF-8 their regex
/// replacement or `%c` produces; the error must be a rejection, not a not-supported refusal,
/// which is what makes the step a pass rather than an unimplemented feature. A non-VARCHAR
/// argument is a binder error, as in 2.0.1.
test "strip_accents: invalid UTF-8 and argument type" {
  let db = Database::new()
  inspect(
    error_name(db, "select strip_accents(printf('%c', 255))"),
    content="invalid_input",
  )
  inspect(error_name(db, "select strip_accents(123)"), content="binder")
}
