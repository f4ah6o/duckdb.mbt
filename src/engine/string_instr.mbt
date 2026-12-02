///|
/// `instr(haystack, needle)`: the 1-based CODE-POINT position of the first occurrence, or 0.
///
/// Oracle-checked against 2.0.1: instr('hello','ll') is 3, instr('hello','z') is 0,
/// instr('äbc','b') is 2 (code points, not bytes), the empty needle answers 1
/// (instr('','') is 1) and a NULL argument answers NULL. The function returns BIGINT.
fn instr_position(haystack : String, needle : String) -> Int32 {
  let text = haystack.to_array()
  let search = needle.to_array()
  if search.length() == 0 {
    return 1
  }
  if search.length() > text.length() {
    return 0
  }
  let last = text.length() - search.length()
  let mut start = 0
  while start <= last {
    let mut i = 0
    let mut matched = true
    while i < search.length() {
      if text[start + i] != search[i] {
        matched = false
        break
      }
      i = i + 1
    }
    if matched {
      return start + 1
    }
    start = start + 1
  }
  0
}

///|
/// The scalar application of `instr`, with SQL's NULL propagation.
fn instr_value(args : Array[Scalar]) -> Scalar {
  match (args[0], args[1]) {
    (String(haystack), String(needle)) =>
      Scalar::Int(instr_position(haystack, needle).to_int64())
    _ => Scalar::Null
  }
}
