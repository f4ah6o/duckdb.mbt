///|
/// `instr(haystack, needle)` and `strpos(haystack, needle)`: the 1-based CODE-POINT position
/// of the first occurrence, or 0.
///
/// Oracle-checked against 2.0.1: instr('hello','ll') is 3, instr('hello','z') is 0,
/// instr('äbc','b') is 2 (code points, not bytes), the empty needle answers 1
/// (instr('','') is 1) and a NULL argument answers NULL. The function returns BIGINT.
///
/// The match itself uses the platform's substring search, which is linear, because the corpus
/// contains a 2,000,000-character haystack with a 50,000-character needle: a naive scan would
/// never finish. MoonBit's `find` reports a UTF-16 code-unit index; the prefix is re-counted
/// in code points only for the reported position.
fn instr_position(haystack : String, needle : String) -> Int32 {
  match haystack.find(needle) {
    Some(index) => haystack[:index].to_array().length() + 1
    None => 0
  }
}

///|
/// The scalar application of `instr`/`strpos`, with SQL's NULL propagation.
fn instr_value(args : Array[Scalar]) -> Scalar {
  match (args[0], args[1]) {
    (String(haystack), String(needle)) =>
      Scalar::Int(instr_position(haystack, needle).to_int64())
    _ => Scalar::Null
  }
}
