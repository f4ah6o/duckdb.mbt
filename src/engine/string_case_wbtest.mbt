///|
/// upper/lower (and UCASE/LCASE) over Unicode, not just ASCII.
///
/// The mapping is DuckDB's SIMPLE case mapping, measured over every code point by
/// `scripts/generate_case_tables.mjs` and recorded in `case_oracle_wbtest.mbt`; this test is the
/// SQL-level surface, including the values whose ASCII-only answer used to be refused by name.
/// The recorded comparisons themselves live in `case_wbtest.mbt`.
test "case conversion: Unicode, the SQL surface" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select upper('hello'), lower('WORLD'), ucase('abc'), lcase('ABC')",
      ),
    ),
    content="HELLO|world|ABC|abc",
  )
  inspect(
    text_of(run(db, "select upper(NULL), lower(NULL)")),
    content="NULL|NULL",
  )
  // The value that exposed the ASCII-only implementation: MoonBit's to_upper answered
  // 'MOTöRHEAD' where DuckDB answers 'MOTÖRHEAD'.
  inspect(
    text_of(
      run(
        db, "select upper('MotörHead'), lower('RÄCKS'), ucase('MotörHead'), lcase('MotörHead')",
      ),
    ),
    content="MOTÖRHEAD|räcks|MOTÖRHEAD|motörhead",
  )
  // Simple mapping, not full mapping: sharp S upper-cases to the CAPITAL SHARP S (one code
  // point), not to two S characters; a ligature is unchanged; dotted capital I lower-cases
  // to a plain "i".
  inspect(
    text_of(
      run(db, "select upper('ß'), upper('ﬁ'), upper('ŉ'), lower('İ')"),
    ),
    content="ẞ|ﬁ|ŉ|i",
  )
  // No context rules: final sigma is not produced, Turkish casing is not applied, and CJK
  // (which has no case mapping at all) is returned unchanged rather than refused.
  inspect(
    text_of(
      run(
        db, "select lower('ΑΣ'), upper('ς'), upper('ı'), upper('i'), upper('日本'), lower('Ω')",
      ),
    ),
    content="ασ|Σ|I|I|日本|ω",
  )
  // A combining mark is not case-mapped, and the mapping composes per code point.
  inspect(
    text_of(run(db, "select upper('S̈'), lower('S̈'), upper('áaaá')")),
    content="S̈|s̈|ÁAAÁ",
  )
}
