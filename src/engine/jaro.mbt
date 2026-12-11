///|
/// DuckDB 2.0.1's `jaro_similarity` and `jaro_winkler_similarity`.
///
/// The algorithms are the vendored rapidfuzz implementation DuckDB compiles
/// (third_party/jaro_winkler/jaro_winkler.hpp and details/jaro_impl.hpp), transcribed as an
/// O(n*m) matcher rather than the bit-parallel original: the SEMANTICS are what the corpus
/// judges, and the semantics are the matching window, the greedy leftmost match, the
/// transposition count, the common-prefix boost and the score cutoff.
///
/// Two measured facts are load-bearing and are not derivable from the names:
///   * the comparison is over CHARACTERS, not bytes (`jaro_similarity('éabc','aébc')` is
///     0.9166666666666666 on 2.0.1); `String::to_array` already yields Unicode chars;
///   * the corpus writes rounded six-decimal cells under `query T`, so a correct answer needs
///     the SQLLogicTest comparator's ApproxEqual rule to be scored as PASS.

///|
/// One Jaro similarity over CHARACTER arrays, with rapidfuzz's filters and cutoff.
///
/// The order of the steps is the source's: length filter, the one-character special case, the
/// sliding-window bound (the longer string is truncated), removal of the common prefix (which
/// counts as matched characters), the greedy window match, the common-character filter, the
/// transposition count (integer division by two) and the final cutoff.
fn jaro_chars(
  pattern : Array[Char],
  text : Array[Char],
  cutoff : Double,
) -> Double {
  let p_len = pattern.length()
  let t_len = text.length()
  // jaro_length_filter: an empty side is never a match.
  if p_len == 0 || t_len == 0 {
    return 0.0
  }
  let min_len = if p_len < t_len { p_len } else { t_len }
  let length_similarity = (
      min_len.to_double() / p_len.to_double() +
      min_len.to_double() / t_len.to_double() +
      1.0
    ) /
    3.0
  if !(length_similarity >= cutoff) {
    return 0.0
  }
  if p_len == 1 && t_len == 1 {
    // The source returns the equality here BEFORE applying the cutoff; with one character the
    // value is 0 or 1, so the cutoff cannot change it.
    return if pattern[0] == text[0] { 1.0 } else { 0.0 }
  }
  // jaro_bounds: the bound comes from the LONGER side; a much longer other side is truncated
  // because its tail can never fall inside any window.
  let mut p_end = p_len
  let mut t_end = t_len
  let bound : Int32 = if t_len > p_len {
    let value = t_len / 2 - 1
    if t_len > p_len + value {
      t_end = p_len + value
    }
    value
  } else {
    let value = p_len / 2 - 1
    if p_len > t_len + value {
      p_end = t_len + value
    }
    value
  }
  // remove_common_prefix: the prefix is part of CommonChars, so it is counted and removed.
  let prefix_limit = if p_end < t_end { p_end } else { t_end }
  let mut common = 0
  while common < prefix_limit && pattern[common] == text[common] {
    common = common + 1
  }
  let p_from = common
  let t_from = common
  let p_view_len = p_end - common
  let t_view_len = t_end - common
  let matched_pattern : Array[Bool] = Array::make(p_view_len, false)
  // One entry per matched TEXT character, in text order, holding the view-relative pattern
  // index it matched. This is what the source's T_flag/P_flag pair encodes.
  let pairs : Array[(Int32, Int32)] = []
  let mut j = 0
  while j < t_view_len {
    let low = if j > bound { j - bound } else { 0 }
    let high_raw = j + bound
    let high = if high_raw < p_view_len - 1 { high_raw } else { p_view_len - 1 }
    let mut i = low
    while i <= high {
      // blsi(PM_j & BoundMask & ~P_flag): the LEFTMOST unmatched matching character in the
      // window, which is why the scan starts at the window's low end.
      if !matched_pattern[i] && pattern[p_from + i] == text[t_from + j] {
        matched_pattern[i] = true
        pairs.push((j, i))
        break
      }
      i = i + 1
    }
    j = j + 1
  }
  let common_chars = common + pairs.length()
  if common_chars == 0 {
    // The source divides 0 by 0 here and its result_cutoff turns the NaN into 0 for every
    // cutoff; the answer is 0.
    return 0.0
  }
  // jaro_common_char_filter: the best score this many matches can reach is
  // (C/P + C/T + 1)/3; if that is below the cutoff the answer is 0.
  let filter_similarity = (
      common_chars.to_double() / p_len.to_double() +
      common_chars.to_double() / t_len.to_double() +
      1.0
    ) /
    3.0
  if !(filter_similarity >= cutoff) {
    return 0.0
  }
  // count_transpositions: compare the matched pattern characters IN PATTERN ORDER with the
  // matched text characters IN TEXT ORDER, and halve the mismatch count with integer division.
  let pattern_order = pairs.copy()
  pattern_order.sort_by(fn(a, b) { a.1.compare(b.1) })
  let mut mismatched = 0
  let mut k = 0
  while k < pairs.length() {
    let (text_index, _) = pairs[k]
    let (_, pattern_index) = pattern_order[k]
    if pattern[p_from + pattern_index] != text[t_from + text_index] {
      mismatched = mismatched + 1
    }
    k = k + 1
  }
  let transpositions = mismatched / 2
  let similarity = (
      common_chars.to_double() / p_len.to_double() +
      common_chars.to_double() / t_len.to_double() +
      (common_chars.to_double() - transpositions.to_double()) /
      common_chars.to_double()
    ) /
    3.0
  result_cutoff(similarity, cutoff)
}

///|
/// rapidfuzz's `result_cutoff`: a score below the cutoff is reported as 0, not as the score.
fn result_cutoff(value : Double, cutoff : Double) -> Double {
  if value >= cutoff {
    value
  } else {
    0.0
  }
}

///|
/// Jaro-WINKLER: the Jaro score plus `prefix * 0.1 * (1 - score)` when the Jaro score is above
/// 0.7, with the source's cutoff transformation. The transformation is not cosmetic: with a
/// cutoff above 0.7 the Jaro pass uses a REDUCED cutoff (derived from the prefix weight) so the
/// boost can still lift a score to the requested value; applying the user's cutoff first would
/// answer 0 for a pair the oracle scores at 0.9938.
fn jaro_winkler_chars(
  pattern : Array[Char],
  text : Array[Char],
  cutoff : Double,
) -> Double {
  let p_len = pattern.length()
  let t_len = text.length()
  let min_len = if p_len < t_len { p_len } else { t_len }
  let max_prefix = if min_len < 4 { min_len } else { 4 }
  let mut prefix = 0
  while prefix < max_prefix && pattern[prefix] == text[prefix] {
    prefix = prefix + 1
  }
  let mut jaro_cutoff = cutoff
  if jaro_cutoff > 0.7 {
    let prefix_similarity = prefix.to_double() * 0.1
    if prefix_similarity >= 1.0 {
      jaro_cutoff = 0.7
    } else {
      let transformed = (prefix_similarity - jaro_cutoff) /
        (prefix_similarity - 1.0)
      jaro_cutoff = if transformed > 0.7 { transformed } else { 0.7 }
    }
  }
  let similarity = jaro_chars(pattern, text, jaro_cutoff)
  let boosted = if similarity > 0.7 {
    similarity + prefix.to_double() * 0.1 * (1.0 - similarity)
  } else {
    similarity
  }
  result_cutoff(boosted, cutoff)
}

///|
/// The apply rule for both functions. The cutoff is argument 3 when present; any NULL argument
/// answers NULL, which is also DuckDB's constant-NULL vector rule.
fn jaro_similarity_value(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  let cutoff = match args.length() {
    2 => 0.0
    3 =>
      match args[2] {
        Null => return Scalar::Null
        value =>
          match numeric_to_double(value) {
            Some(number) => number
            None =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "(VARCHAR, VARCHAR, " +
                  value.to_canonical_string() +
                  ")'. You might need to add explicit type casts.",
              )
          }
      }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "(...)'.",
      )
  }
  match (args[0], args[1]) {
    (String(left), String(right)) =>
      if name == "jaro_winkler_similarity" {
        Scalar::Double(
          jaro_winkler_chars(left.to_array(), right.to_array(), cutoff),
        )
      } else {
        Scalar::Double(jaro_chars(left.to_array(), right.to_array(), cutoff))
      }
    _ => Scalar::Null
  }
}
