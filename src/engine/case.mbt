///|
/// Unicode case mapping for upper()/lower()/UCASE()/LCASE() and for ILIKE's fold.
///
/// The mapping is the pinned oracle's own SIMPLE case mapping, measured over every code point a
/// string can hold by `scripts/generate_case_tables.mjs` (see `case_tables.mbt` for the tables
/// and the evidence). Three properties of that measurement decide the implementation:
///
/// - it maps ONE code point to ONE code point, so a string maps character by character. The full
///   mappings (which turn U+00DF into two S characters, or U+0130 into "i" plus a combining dot)
///   are NOT what the pin does, and composing a per-code-point table is therefore exact.
/// - it is context-free: lower(A-SIGMA) is alpha-sigma, never final sigma, and no Turkish or
///   Lithuanian special casing applies. That is why the same table works for every string.
/// - ILIKE uses the same SIMPLE LOWERCASE mapping on both operands and on the ESCAPE character,
///   which is a different thing from Unicode case folding: sharp-s does not match two S
///   characters, and dotless-i does not match "I". `pattern_match.mbt` calls `lower` for the fold
///   so the two can never disagree.

///|
/// The simple case mapping of one code point, read from a generated (from, to) pair table.
///
/// `pairs` is flat, sorted by `from`, and holds only the code points whose mapping is not the
/// identity, so a miss is the identity. Binary search keeps a long string linear in its length
/// rather than in the table size.
fn case_lookup(pairs : Array[Int32], code : Int32) -> Int32 {
  let mut low = 0
  let mut high = pairs.length() / 2 - 1
  while low <= high {
    let mid = (low + high) / 2
    let from = pairs[mid * 2].to_int()
    if from < code {
      low = mid + 1
    } else if from > code {
      high = mid - 1
    } else {
      return pairs[mid * 2 + 1].to_int()
    }
  }
  code
}

///|
/// DuckDB's simple UPPERCASE mapping of one code point: upper("ö") is "Ö", upper("ß") is the
/// capital sharp S, and a code point with no uppercase mapping is unchanged.
fn unicode_upper_char(c : Char) -> Char {
  case_lookup(case_upper_pairs, c.to_int()).unsafe_to_char()
}

///|
/// DuckDB's simple LOWERCASE mapping of one code point: lower("Ö") is "ö", lower(U+0130) is "i"
/// (one code point, not the full mapping), and a code point with no lowercase mapping is
/// unchanged. ILIKE folds with this function.
fn unicode_lower_char(c : Char) -> Char {
  case_lookup(case_lower_pairs, c.to_int()).unsafe_to_char()
}

///|
/// UPPER/LOWER (and UCASE/LCASE) of a string: the simple mapping applied to every code point.
///
/// Oracle-checked against recorded values for every mapped code point, the corpus operands and
/// random strings (`case_oracle_wbtest.mbt`). NULL is answered by the caller, not here.
fn case_map_string(text : String, upper : Bool) -> String {
  let builder = StringBuilder()
  for c in text.to_array() {
    if upper {
      builder.write_char(unicode_upper_char(c))
    } else {
      builder.write_char(unicode_lower_char(c))
    }
  }
  builder.to_string()
}
