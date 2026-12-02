///|
/// Unicode grapheme cluster segmentation for DuckDB's `*_grapheme` string functions.
///
/// The rules are UAX #29 extended grapheme clusters as the pinned DuckDB 2.0.1 oracle applies
/// them: every property set was measured out of the oracle's own `length_grapheme` by probing
/// anchored strings (scripts/generate_grapheme_tables.mjs), so this file reproduces the pin
/// rather than a Unicode version that happens to be installed here.
///
/// Two measured properties of the pin that a textbook UAX #29 implementation would not
/// reproduce, because the pin is the specification here:
///
/// * Extended_Pictographic is the pin's assigned-only set (2041 code points at 2.0.1), not the
///   reserved-positions-are-pictographic set a newer ICU reports.
/// * CR immediately followed by LF is where the pin contradicts ITSELF once the string holds
///   a multi-byte character: its own `length_grapheme` then joins the pair while
///   `left_grapheme` of the same string splits it. That case is REFUSED by name (see
///   `grapheme_cluster_starts`) instead of being segmented either way. For pure-ASCII text the
///   pin is self-consistent and answers one cluster per code point, which the fast path below
///   reproduces.
///
/// The property tables are in grapheme_tables.mbt, generated from the same probe. The Hangul
/// classes of GB6..GB8 are range arithmetic below, asserted against the probe by the
/// generator so a wrong range cannot ship silently.

///|
/// The Grapheme_Cluster_Break property, plus the classes UAX #29 reads beside it.
#derive(Eq)
priv enum GraphemeBreak {
  GcCr
  GcLf
  GcControl
  GcExtend
  GcZwj
  GcRegionalIndicator
  GcPrepend
  GcSpacingMark
  GcHangulL
  GcHangulV
  GcHangulT
  GcHangulLv
  GcHangulLvt
  GcOther
}

///|
/// Indic_Conjunct_Break, which rule GB9c reads. It is NOT Grapheme_Cluster_Break: 1241 code
/// points the oracle treats as GCB=Extend are InCB=None, and conflating the two would join
/// consonants the oracle keeps apart.
#derive(Eq)
priv enum IndicConjunctBreak {
  IncbNone
  IncbExtend
  IncbLinker
  IncbConsonant
}

///|
/// Membership in one flat, sorted, non-overlapping range table of inclusive [first, last] pairs.
fn grapheme_range_contains(ranges : Array[Int32], code : Int32) -> Bool {
  let mut low = 0
  let mut high = ranges.length() / 2 - 1
  while low <= high {
    let middle = (low + high) / 2
    let first = ranges[middle * 2]
    let last = ranges[middle * 2 + 1]
    if code < first {
      high = middle - 1
    } else if code > last {
      low = middle + 1
    } else {
      return true
    }
  }
  false
}

///|
/// GB6's left side: Hangul choseong jamo. The extended block U+A960..U+A97C is part of the
/// same class in Unicode's GraphemeBreakProperty data.
fn grapheme_is_hangul_l(code : Int32) -> Bool {
  (code >= 0x1100 && code <= 0x115F) || (code >= 0xA960 && code <= 0xA97C)
}

///|
/// GB7's right side (with T) and its own left side: Hangul jungseong jamo.
fn grapheme_is_hangul_v(code : Int32) -> Bool {
  (code >= 0x1160 && code <= 0x11A7) || (code >= 0xD7B0 && code <= 0xD7C6)
}

///|
/// GB8's right side: Hangul jongseong jamo.
fn grapheme_is_hangul_t(code : Int32) -> Bool {
  (code >= 0x11A8 && code <= 0x11FF) || (code >= 0xD7CB && code <= 0xD7FB)
}

///|
/// A precomposed Hangul syllable, U+AC00..U+D7A3: LV when it has no trailing consonant,
/// LVT when it does.
fn grapheme_is_hangul_syllable(code : Int32) -> Bool {
  code >= 0xAC00 && code <= 0xD7A3
}

///|
/// The Unicode code point of a `Char`, named once so the scan below reads as code points.
fn grapheme_code_point(c : Char) -> Int32 {
  c.to_int()
}

///|
/// The Grapheme_Cluster_Break class of one code point.
///
/// The order of the tests is the classification itself: a control character that also appears in
/// a combining table would be misclassified, so the probe asserts the tables are disjoint.
fn grapheme_break_of(code : Int32) -> GraphemeBreak {
  if code == 0x0D {
    GcCr
  } else if code == 0x0A {
    GcLf
  } else if grapheme_range_contains(grapheme_control_ranges, code) {
    GcControl
  } else if code == 0x200D {
    GcZwj
  } else if grapheme_range_contains(grapheme_extend_ranges, code) {
    GcExtend
  } else if grapheme_range_contains(grapheme_spacing_mark_ranges, code) {
    GcSpacingMark
  } else if grapheme_range_contains(grapheme_prepend_ranges, code) {
    GcPrepend
  } else if grapheme_range_contains(grapheme_regional_indicator_ranges, code) {
    GcRegionalIndicator
  } else if grapheme_is_hangul_l(code) {
    GcHangulL
  } else if grapheme_is_hangul_v(code) {
    GcHangulV
  } else if grapheme_is_hangul_t(code) {
    GcHangulT
  } else if grapheme_is_hangul_syllable(code) {
    if (code - 0xAC00) % 28 == 0 {
      GcHangulLv
    } else {
      GcHangulLvt
    }
  } else {
    GcOther
  }
}

///|
/// GB11's left-hand side: the Extended_Pictographic property.
fn grapheme_is_extended_pictographic(code : Int32) -> Bool {
  grapheme_range_contains(grapheme_extended_pictographic_ranges, code)
}

///|
/// GB9c's Indic_Conjunct_Break class.
fn grapheme_indic_break_of(code : Int32) -> IndicConjunctBreak {
  if grapheme_range_contains(grapheme_incb_consonant_ranges, code) {
    IncbConsonant
  } else if grapheme_range_contains(grapheme_incb_linker_ranges, code) {
    IncbLinker
  } else if grapheme_range_contains(grapheme_incb_extend_ranges, code) {
    IncbExtend
  } else {
    IncbNone
  }
}

///|
/// The 0-based code-point offsets at which grapheme clusters start, in order.
///
/// A string that contains CR immediately followed by LF AND a multi-byte character is REFUSED
/// by name. The pin is internally inconsistent there: it counts `chr(169) || chr(13) || chr(10)`
/// as one cluster and joins the pair inside `'a' || chr(13) || chr(10) || 'b' || chr(169)`, while
/// `left_grapheme` of that same string splits it. No single segmentation reproduces all four
/// functions on such a string, so answering any count would be a guess that the pin itself
/// contradicts.
///
/// The scan carries the four pieces of state the context rules need: the regional-indicator
/// run length (GB12/GB13 pair them from the start, so parity decides), whether the text so far
/// ends in `Extended_Pictographic Extend*` (so a ZWJ can complete GB11), whether such a ZWJ is
/// the immediately preceding code point, and the Indic conjunct run (a consonant followed by
/// linkers and InCB=Extend only). A break resets all four, which is what keeps them from
/// leaking across clusters.
fn grapheme_cluster_starts(source : String) -> Array[Int32] raise EngineError {
  let chars = source.to_array()
  let starts : Array[Int32] = []
  if chars.length() == 0 {
    return starts
  }
  // The pin has an ASCII fast path: when every code point of the string is below U+0080 it
  // counts one cluster per code point. Measured on 2.0.1:
  // length_grapheme('a' || chr(13) || chr(10) || 'b') is 4, and left, right and substring of
  // that same string agree with four one-code-point clusters. Adding a multi-byte character
  // changes the pin's own answer to the same pair (length_grapheme then joins it, while
  // left_grapheme still splits it), which is why that mixed case is refused below. Reproducing
  // the fast path is what lets this function answer for pure-ASCII text at all.
  let mut ascii_only = true
  for c in chars {
    if grapheme_code_point(c) >= 0x80 {
      ascii_only = false
      break
    }
  }
  if ascii_only {
    let mut index = 0
    while index < chars.length() {
      starts.push(index)
      index = index + 1
    }
    return starts
  }
  starts.push(0)
  let mut previous = grapheme_break_of(grapheme_code_point(chars[0]))
  let mut pictographic_chain = grapheme_is_extended_pictographic(
    grapheme_code_point(chars[0]),
  )
  let mut zwj_after_pictographic = false
  let mut indic_consonant = grapheme_indic_break_of(
      grapheme_code_point(chars[0]),
    ) ==
    IncbConsonant
  let mut indic_linker = false
  let mut regional_run = if previous == GcRegionalIndicator { 1 } else { 0 }
  let mut i = 1
  while i < chars.length() {
    let code = grapheme_code_point(chars[i])
    if code == 0x0A && previous == GcCr {
      raise EngineError::NotSupported(
        feature="grapheme cluster segmentation across CR LF",
        detail="the 2.0.1 oracle disagrees with itself on a string that mixes CR immediately followed by LF with a multi-byte character: " +
          "length_grapheme('a' || chr(13) || chr(10) || 'b' || chr(169)) is 4, but left_grapheme of that same string splits the pair, " +
          "so this engine refuses the string rather than answer a count the oracle's own other functions contradict",
      )
    }
    let next = grapheme_break_of(code)
    let indic = grapheme_indic_break_of(code)
    // GB4 and GB5 first: a control character breaks on both sides, and that ordering is what
    // keeps GB9 from attaching a combining mark to a control character.
    let boundary = if previous == GcControl ||
      previous == GcCr ||
      previous == GcLf ||
      next == GcControl ||
      next == GcCr ||
      next == GcLf {
      true
    } else if previous == GcHangulL &&
      (
        next == GcHangulL ||
        next == GcHangulV ||
        next == GcHangulLv ||
        next == GcHangulLvt
      ) {
      false
    } else if (previous == GcHangulLv || previous == GcHangulV) &&
      (next == GcHangulV || next == GcHangulT) {
      false
    } else if (previous == GcHangulLvt || previous == GcHangulT) &&
      next == GcHangulT {
      false
    } else if next == GcExtend || next == GcZwj {
      false
    } else if next == GcSpacingMark {
      false
    } else if previous == GcPrepend {
      false
    } else if zwj_after_pictographic && grapheme_is_extended_pictographic(code) {
      false
    } else if next == GcRegionalIndicator &&
      previous == GcRegionalIndicator &&
      regional_run % 2 == 1 {
      false
    } else if indic_consonant && indic_linker && indic == IncbConsonant {
      false
    } else {
      true
    }
    if boundary {
      starts.push(i)
      regional_run = if next == GcRegionalIndicator { 1 } else { 0 }
      pictographic_chain = grapheme_is_extended_pictographic(code)
      zwj_after_pictographic = false
      indic_consonant = indic == IncbConsonant
      indic_linker = false
    } else {
      regional_run = if next == GcRegionalIndicator {
        regional_run + 1
      } else {
        0
      }
      zwj_after_pictographic = next == GcZwj && pictographic_chain
      pictographic_chain = grapheme_is_extended_pictographic(code) ||
        (next == GcExtend && pictographic_chain)
      if indic == IncbConsonant {
        indic_consonant = true
        indic_linker = false
      } else if !indic_consonant {
        ()
      } else if indic == IncbLinker {
        indic_linker = true
      } else if indic == IncbExtend {
        ()
      } else {
        indic_consonant = false
        indic_linker = false
      }
    }
    previous = next
    i = i + 1
  }
  starts
}

///|
/// The cluster count of a string, which is what LENGTH_GRAPHEME answers.
fn grapheme_cluster_count(source : String) -> Int32 raise EngineError {
  grapheme_cluster_starts(source).length()
}

///|
/// The substring covering cluster offsets [from, to) of `chars`.
///
/// Offsets are cluster indices, and the cut points are the code-point offsets of those
/// clusters, so a multi-code-point cluster is never split.
fn grapheme_cluster_slice(
  chars : Array[Char],
  starts : Array[Int32],
  from : Int32,
  to : Int32,
) -> String {
  if from >= to || from >= starts.length() {
    return ""
  }
  let begin = starts[from]
  let end = if to < starts.length() { starts[to] } else { chars.length() }
  let out = StringBuilder()
  let mut i = begin
  while i < end {
    out.write_char(chars[i])
    i = i + 1
  }
  out.to_string()
}

///|
/// `length_grapheme(string)`: the number of extended grapheme clusters, as BIGINT.
///
/// Oracle-checked against 2.0.1: length_grapheme('') is 0, length_grapheme('🦆') is 1,
/// length_grapheme('e' + 30 combining marks) is 1, and a NULL argument answers NULL.
fn length_grapheme_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(source) => Scalar::Int(grapheme_cluster_count(source).to_int64())
    _ =>
      raise EngineError::Internal(
        message="length_grapheme was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `substring_grapheme(source, start [, count])`.
///
/// The window is the same one `substring` computes, with the string's length replaced by its
/// cluster count: a negative start counts from the end, a negative count selects characters to
/// the LEFT of the start, and the window is clipped to the string. Oracle-checked against
/// 2.0.1, including `substring_grapheme('ääääää', -10, 5)` = 'ä' and
/// `substring_grapheme('xyzwé', -6, 2)` = 'x'.
fn substring_grapheme_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(source) => {
      let raw_start = match integer_argument(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="substring_grapheme was bound with a non-integer start",
          )
      }
      let chars = source.to_array()
      let starts = grapheme_cluster_starts(source)
      let length = starts.length().to_int64()
      let position = substring_start_position(raw_start, length)
      let (from, to) = if args.length() == 3 {
        let count = match integer_argument(args[2]) {
          Some(value) => value
          None =>
            raise EngineError::Internal(
              message="substring_grapheme was bound with a non-integer count",
            )
        }
        if count < 0L {
          (sat_add(position, count), position)
        } else {
          (position, sat_add(position, count))
        }
      } else {
        (position, sat_add(length, 1L))
      }
      let begin = clamp_int64(from, 1L, sat_add(length, 1L))
      let end = clamp_int64(to, 1L, sat_add(length, 1L))
      Scalar::String(
        grapheme_cluster_slice(
          chars,
          starts,
          (begin - 1L).to_int(),
          (end - 1L).to_int(),
        ),
      )
    }
    _ =>
      raise EngineError::Internal(
        message="substring_grapheme was bound with a non-VARCHAR source",
      )
  }
}

///|
/// `left_grapheme(string, count)`: the first `count` clusters, or, for a negative count, the
/// clusters before the last `|count|`.
///
/// Oracle-checked against 2.0.1: left_grapheme('abc', 4) is 'abc', left_grapheme('abc', -1) is
/// 'ab', and INT64_MIN answers the empty string instead of overflowing when negated.
fn left_grapheme_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(source) => {
      let count = match integer_argument(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="left_grapheme was bound with a non-integer count",
          )
      }
      let chars = source.to_array()
      let starts = grapheme_cluster_starts(source)
      let length = starts.length().to_int64()
      let end = if count >= 0L {
        if count >= length {
          length
        } else {
          count
        }
      } else {
        clamp_int64(sat_add(length, count), 0L, length)
      }
      Scalar::String(grapheme_cluster_slice(chars, starts, 0, end.to_int()))
    }
    _ =>
      raise EngineError::Internal(
        message="left_grapheme was bound with a non-VARCHAR source",
      )
  }
}

///|
/// `right_grapheme(string, count)`: the last `count` clusters, or, for a negative count,
/// everything after the first `|count|` clusters.
///
/// Oracle-checked against 2.0.1: right_grapheme('abc', 4) is 'abc', right_grapheme('abc', -1)
/// is 'bc', and INT64_MIN answers the empty string.
fn right_grapheme_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(source) => {
      let count = match integer_argument(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="right_grapheme was bound with a non-integer count",
          )
      }
      let chars = source.to_array()
      let starts = grapheme_cluster_starts(source)
      let length = starts.length().to_int64()
      let begin = if count >= 0L {
        if count >= length {
          0L
        } else {
          length - count
        }
      } else if count == -9223372036854775808L {
        length
      } else {
        -count
      }
      Scalar::String(
        grapheme_cluster_slice(chars, starts, begin.to_int(), starts.length()),
      )
    }
    _ =>
      raise EngineError::Internal(
        message="right_grapheme was bound with a non-VARCHAR source",
      )
  }
}

///|
/// The logical types a `*_grapheme` count parameter binds to.
///
/// DuckDB declares those parameters BIGINT, and its binder does not implicitly narrow a HUGEINT
/// to BIGINT: `right_grapheme('a', 9223372036854775808)` is a Binder Error, not the saturated
/// count an `integer_argument_type` check would produce. A TINYINT/SMALLINT/INTEGER argument is
/// widened implicitly, and a NULL literal is legal (the call answers NULL).
fn grapheme_count_type(ty : LogicalType) -> Bool {
  match ty {
    TinyInt | SmallInt | Integer | BigInt | Null | Unknown => true
    _ => false
  }
}

///|
/// The binder error DuckDB reports for a grapheme call it cannot resolve.
fn grapheme_binder_error(name : String, signature : String) -> EngineError {
  Binder(
    message="No function matches the given name and argument types '" +
      name +
      "(...)': " +
      signature +
      " is the only accepted form",
  )
}
