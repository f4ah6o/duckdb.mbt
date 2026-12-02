///|
/// Character-level string distance, the unit DuckDB's fuzzy string functions count in.
///
/// DuckDB counts Unicode code points, not UTF-8 bytes and not UTF-16 code units: checked against
/// the pinned 2.0.1 oracle, levenshtein(duck, a) is 1, levenshtein(ä, a) is 1, and a combining
/// mark is its own character (levenshtein(chr(101)||chr(769), chr(233)) is 2). MoonBit's Char is
/// a Unicode scalar value, so String::to_array() is the right unit and byte or code-unit offsets
/// would be wrong here.

///|
/// Levenshtein distance: insertions, deletions and substitutions, each costing one.
///
/// Two rolling rows, so the memory is O(m) characters rather than a full matrix.
fn levenshtein_distance(left : String, right : String) -> Int {
  let a = left.to_array()
  let b = right.to_array()
  let n = a.length()
  let m = b.length()
  if n == 0 {
    return m
  }
  if m == 0 {
    return n
  }
  let previous : Array[Int] = Array::makei(m + 1, fn(j) { j })
  let current : Array[Int] = Array::make(m + 1, 0)
  for i = 1; i <= n; i = i + 1 {
    current[0] = i
    for j = 1; j <= m; j = j + 1 {
      let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 }
      let mut best = previous[j] + 1
      let insertion = current[j - 1] + 1
      if insertion < best {
        best = insertion
      }
      let substitution = previous[j - 1] + cost
      if substitution < best {
        best = substitution
      }
      current[j] = best
    }
    for j = 0; j <= m; j = j + 1 {
      previous[j] = current[j]
    }
  }
  previous[m]
}
