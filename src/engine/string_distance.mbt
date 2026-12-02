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
fn levenshtein_distance(left : String, right : String) -> Int32 {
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
  let previous : Array[Int32] = Array::makei(m + 1, fn(j) { j })
  let current : Array[Int32] = Array::make(m + 1, 0)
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

///|
/// Damerau-Levenshtein distance: Levenshtein plus the transposition of two adjacent characters.
///
/// This is the UNRESTRICTED (Lowrance-Wagner) form, not the optimal-string-alignment
/// simplification. The difference is observable and was measured on the 2.0.1 oracle:
/// damerau_levenshtein(CA, ABC) is 2, where OSA answers 3, and damerau_levenshtein(a cat, an act)
/// is 2, where OSA answers 3. The implementation below is the textbook algorithm with a full
/// (n+2) x (m+2) matrix and a last-seen-row map; it matched the oracle on 400 random pairs over
/// a four-letter alphabet, plus the Unicode pairs in the tests.
fn damerau_levenshtein_distance(left : String, right : String) -> Int32 {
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
  let max_distance = n + m
  let width = m + 2
  let d : Array[Int32] = Array::make((n + 2) * width, 0)
  d[0] = max_distance
  for i = 0; i <= n; i = i + 1 {
    d[(i + 1) * width + 0] = max_distance
    d[(i + 1) * width + 1] = i
  }
  for j = 0; j <= m; j = j + 1 {
    d[j + 1] = max_distance
    d[width + (j + 1)] = j
  }
  // Last 1-based row in which each character of a was seen. A missing character means row 0,
  // which is why the lookup falls back to 0 rather than skipping the transposition term.
  let last_seen : Map[Char, Int32] = Map([])
  for i = 1; i <= n; i = i + 1 {
    let mut last_match_row = 0
    for j = 1; j <= m; j = j + 1 {
      let row = last_seen.get(b[j - 1]).unwrap_or(0)
      let column = last_match_row
      let cost = if a[i - 1] == b[j - 1] {
        last_match_row = j
        0
      } else {
        1
      }
      let mut best = d[i * width + j] + cost
      let insertion = d[(i + 1) * width + j] + 1
      if insertion < best {
        best = insertion
      }
      let deletion = d[i * width + (j + 1)] + 1
      if deletion < best {
        best = deletion
      }
      let transposition = d[row * width + column] +
        (i - row - 1) +
        1 +
        (j - column - 1)
      if transposition < best {
        best = transposition
      }
      d[(i + 1) * width + (j + 1)] = best
    }
    last_seen.set(a[i - 1], i)
  }
  d[(n + 1) * width + (m + 1)]
}
