///|
/// `list_mode(list)` / `list_entropy(list)`: DuckDB 2.0's LIST-level forms of the MODE and
/// ENTROPY aggregates.
///
/// Measured on the local CLI (v2.0.0; the corpus step that needs them is mode_rewrite.test,
/// judged by the pinned 2.0.1 recording):
/// - `list_mode` answers the most frequent NON-NULL element, in the element's own type. A tie
///   between different values keeps the FIRST occurrence: `list_mode([2, 1])` is 2 and
///   `list_mode([1, 2, 2, 3, 3])` is 2 (measured). That is why this function does NOT refuse a
///   tie the way the MODE aggregate does: the list spelling has a rule, the grouped one is
///   DuckDB's hash order.
/// - `list_mode` of an EMPTY list and of an all-NULL list is NULL (measured:
///   `list_mode([]::INT[])` and `list_mode([NULL::INT])` are both NULL); a NULL LIST is NULL too.
/// - `list_entropy` answers DOUBLE, the base-2 Shannon entropy of the elements' frequencies:
///   `list_entropy([1, 1, 1, 2, 2])` is 0.97095059445466869 and `list_entropy([1, 2])` is 1.0. An
///   empty or all-NULL list answers 0.0 -- the same "an empty group answers 0" rule the ENTROPY
///   aggregate has -- and a NULL list answers NULL.
/// - the buckets are the aggregate's: canonical value text, so every NaN is one value, -0.0
///   shares 0.0's bucket, and NULL elements are not counted at all.
///
/// The entropy SUMMATION is DuckDB's measured arrangement,
/// `sum((count / total) * log2(total / count))`. It reproduces the measured 2.0.0 answers bit for
/// bit on the sampled multisets {2,1}, {3,1}, {3,2}, {4,1,1,1}, {5,3,2} and {1,1,1}; one sampled
/// multiset, {6,1}, differs in the LAST BIT (...32736 measured, ...32747 here). The corpus cell is
/// `round(..., 6)` = 0.970951, which both arrangements round to, so no judged cell depends on that
/// bit; the arrangement is documented rather than silently picked.
fn list_mode_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(elements) => {
      let buckets = frequency_buckets_of_values(elements)
      if buckets.keys.is_empty() {
        return Scalar::Null
      }
      // First-occurrence tie-break: `keys` is in first-seen order and only a STRICTLY larger
      // count replaces the winner.
      let mut best = 0
      let mut best_count = 0
      let mut i = 0
      while i < buckets.keys.length() {
        let seen = buckets.counts.get(buckets.keys[i]).unwrap()
        if seen > best_count {
          best = i
          best_count = seen
        }
        i = i + 1
      }
      buckets.values.get(buckets.keys[best]).unwrap()
    }
    _ =>
      raise EngineError::Internal(
        message="list_mode was bound with a non-list argument",
      )
  }
}

///|
/// The DOUBLE answer of `list_entropy(list)`; the rules and the measured arrangement are on
/// `list_mode_value`.
fn list_entropy_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(elements) => {
      let buckets = frequency_buckets_of_values(elements)
      if buckets.total == 0 {
        return Scalar::Double(0.0)
      }
      let total = buckets.total.to_double()
      let mut entropy = 0.0
      for key in buckets.keys {
        let count = buckets.counts.get(key).unwrap().to_double()
        entropy = entropy + count / total * @math.log2(total / count)
      }
      Scalar::Double(entropy)
    }
    _ =>
      raise EngineError::Internal(
        message="list_entropy was bound with a non-list argument",
      )
  }
}
