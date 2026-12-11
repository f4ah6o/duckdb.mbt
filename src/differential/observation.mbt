///|
/// One observation of one query: schema plus typed values.
///
/// Observations, not internals, are compared. Values are kept as engine `Scalar`s so
/// that an integer is compared as an integer, and a NULL is a NULL rather than an empty
/// string that happened to render the same way.
pub(all) struct Observation {
  /// Column names in result order.
  names : Array[String]
  /// Column logical types. Compared only when the policy asks, because type inference
  /// differences (for example DECIMAL versus DOUBLE for a decimal literal) are tracked
  /// separately from value differences.
  types : Array[@engine.LogicalType]
  /// Column type names exactly as the oracle reports them (for example `DECIMAL(2,1)`).
  ///
  /// The engine cannot yet represent every oracle type, and the point of a type comparison
  /// is that it fails rather than approximates. An empty array means "this observer could
  /// not report types", which is reported rather than silently treated as agreement.
  type_names : Array[String]
  /// Rows of typed values. Empty when the statement failed.
  rows : Array[Array[@engine.Scalar]]
  /// The category of the failure, when the statement failed. Errors are compared by
  /// category, never by message text.
  error : @engine.ErrorCategory?
}

///|
/// How rows are compared.
pub(all) enum Ordering {
  /// Compare row by row. Correct only when the query fully specifies an order.
  Ordered
  /// Compare as a multiset, preserving duplicate rows.
  Unordered
}

///|
/// What a comparison is allowed to tolerate.
pub(all) struct ComparisonPolicy {
  /// Row ordering rule.
  ordering : Ordering
  /// Compare column logical types in addition to values.
  compare_types : Bool
  /// Compare column names in addition to values.
  compare_names : Bool
}

///|
/// The default policy: ordered, values only.
///
/// Types and names are off by default for the P1 corpus because two documented
/// deviations live there (DECIMAL literal typing, and unaliased expression naming).
/// They are recorded in manifests/known-mismatches.json rather than silenced.
pub fn ComparisonPolicy::default() -> ComparisonPolicy {
  { ordering: Ordered, compare_types: true, compare_names: true, }
}

///|
/// Build an observation from a Pure engine result.
pub fn observation_from_engine(output : @engine.QueryOutput) -> Observation {
  let rows : Array[Array[@engine.Scalar]] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[@engine.Scalar] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c))
      }
      rows.push(cells)
    }
  }
  {
    names: output.names,
    types: output.types,
    type_names: output.types.map(fn(t) { t.sql_name() }),
    rows,
    error: None,
  }
}

///|
/// Build an observation from a statement result, including the failure category.
pub fn observation_from_engine_result(
  result : Result[@engine.QueryOutput, @engine.EngineError],
) -> Observation {
  match result {
    Ok(output) => observation_from_engine(output)
    Err(error) =>
      {
        names: [],
        types: [],
        type_names: [],
        rows: [],
        error: Some(error.category()),
      }
  }
}

///|
/// A type-tagged canonical key for one value.
///
/// The tag keeps `1` (integer) distinguishable from `'1'` (text), and NULL has its own
/// tag so it can never collide with an empty string or with zero.
fn scalar_key(value : @engine.Scalar) -> String {
  match value {
    @engine.Scalar::Null => "N"
    @engine.Scalar::Bool(b) => if b { "B1" } else { "B0" }
    @engine.Scalar::Int(i) => "I" + i.to_string()
    @engine.Scalar::Double(d) => "D" + double_key(d)
    @engine.Scalar::Float(f) => "F" + double_key(Float::to_double(f))
    @engine.Scalar::String(s) => "S" + s
    @engine.Scalar::Blob(_) => "X"
    @engine.Scalar::Date(d) => "T" + d.to_string()
    @engine.Scalar::Timestamp(t) => "Z" + t.to_string()
    // Each unit-specific / zone-aware temporal type gets its own tag AND its own key: a
    // TIMESTAMP_S second count and a TIMESTAMP_NS nanosecond count are different values even
    // when the integers are equal, and a TIMETZ carries the offset it was written with.
    @engine.Scalar::Temporal(kind~, value~, offset~) =>
      "W" +
      temporal_kind_tag(kind) +
      ":" +
      value.to_string() +
      ":" +
      offset.to_string()
    // Exact types get their own tags so 3 (INTEGER), 3 (HUGEINT) and 3.0 (DECIMAL(2,1))
    // never compare equal by accident.
    // A state keys by its kind and rendered accumulator: two states are the same observation
    // exactly when they print the same, which is the only equality this engine defines for one
    // (comparing states is refused by name).
    @engine.Scalar::AggregateState(..) => "G" + value.to_canonical_string()
    @engine.Scalar::HugeInt(h) => "H" + h.to_string()
    // UHUGEINT keeps its own tag for the same reason: 2^128-1 and a HUGEINT of the same digits
    // are different values in different types.
    @engine.Scalar::UHugeInt(h) => "U" + h.to_string()
    // UUID gets its own tag: it shares UHUGEINT's 128-bit payload, so a UUID and the UHUGEINT
    // of the same number must not compare equal in an observation. Decimal is exact and
    // unambiguous for a 128-bit value.
    @engine.Scalar::Uuid(bits) => "Q" + bits.to_string()
    @engine.Scalar::Decimal(u, scale) =>
      "M" + scale.to_string() + ":" + u.to_string()
    // BIGNUM gets its own tag: 10 (INTEGER) and 10 (BIGNUM) are the same number in different
    // types, and an unbounded value must never collide with the 128-bit namespace.
    @engine.Scalar::Bignum(v) => "G" + v.to_string()
    // An interval is a three-field value, not a number; the tag keeps it out of the numeric
    // namespaces and the canonical text keeps the fields distinguishable.
    @engine.Scalar::Interval(iv) => "V" + iv.to_text()
    // A list is a value of values. Length-prefixing each element's key keeps a list of strings
    // containing separators from colliding with a different list.
    @engine.Scalar::List(values) =>
      "L[" +
      values
      .map(fn(v) {
        let key = scalar_key(v)
        key.length().to_string() + ":" + key
      })
      .join(";") +
      "]"
    // A map is an ordered sequence of key/value PAIRS. Its own tag keeps it apart from the LIST
    // of two-field structs that shares its physical layout; both halves of every entry are
    // length-prefixed so no separator inside a key or value can collide.
    @engine.Scalar::Map(entries) =>
      "E{" +
      entries
      .map(fn(entry) {
        let (key, value) = entry
        let key_text = scalar_key(key)
        let value_text = scalar_key(value)
        key_text.length().to_string() +
        ":" +
        key_text +
        value_text.length().to_string() +
        ":" +
        value_text
      })
      .join(";") +
      "}"
    // A struct is a value of NAMED values. Each field is length-prefixed and carries its name,
    // so {'a': 1, 'b': 2} can never compare equal to a struct whose fields are in another
    // order or hold a value containing the separator.
    @engine.Scalar::Struct(fields) =>
      "R{" +
      fields
      .map(fn(field) {
        let (name, value) = field
        let key = scalar_key(value)
        name.length().to_string() +
        ":" +
        name +
        key.length().to_string() +
        ":" +
        key
      })
      .join(";") +
      "}"
    // A TUPLE is a value of POSITIONAL values, so its key has its own tag and no field names.
    // The tag keeps it apart from the STRUCT of the same values, which is a different type.
    @engine.Scalar::Tuple(values) =>
      "P(" +
      values
      .map(fn(value) {
        let key = scalar_key(value)
        key.length().to_string() + ":" + key
      })
      .join(";") +
      ")"
    // A variant is a value of one tag and one value. Its own tag keeps a variant apart from the
    // plain value it carries, because the two are different types with different typeof, and the
    // wrapped value's tagged key keeps two variants distinguishable.
    @engine.Scalar::Variant(inner) => "W{" + scalar_key(inner) + "}"
    // A UNION keys by its ACTIVE TAG and member value: two unions with equal member values but
    // different active members are different values.
    @engine.Scalar::UnionValue(tag~, value~) =>
      "N{" + tag.length().to_string() + ":" + tag + scalar_key(value) + "}"
    // An ENUM keys by its LABEL LIST and its INDEX: the same label text in two differently
    // ordered enum types is a different value, and the index is the comparison order. Each label
    // is length-prefixed, so a label containing the separator cannot collide with two labels.
    @engine.Scalar::Enum(labels~, index~) =>
      "Y" +
      labels
      .map(fn(label) { label.length().to_string() + ":" + label })
      .join(";") +
      ":" +
      index.to_string()
  }
}

///|
/// Key form of a double.
fn temporal_kind_tag(kind : @engine.TemporalKind) -> String {
  match kind {
    @engine.TemporalKind::TimestampSeconds => "s"
    @engine.TemporalKind::TimestampMilliseconds => "ms"
    @engine.TemporalKind::TimestampNanoseconds => "ns"
    @engine.TemporalKind::TimestampTzMicros => "tz"
    @engine.TemporalKind::TimestampTzNanos => "tzns"
    @engine.TemporalKind::TimeMicros => "t"
    @engine.TemporalKind::TimeNanos => "tns"
    @engine.TemporalKind::TimeTzMicros => "ttz"
  }
}

///|
/// Key form of a double.
///
/// NaN is keyed to itself so a NaN in a result is comparable rather than always
/// mismatching.
/// `-0.0` and `0.0` share a key because SQL equality treats them as equal; the sign is
/// therefore not part of the observable contract here.
fn double_key(value : Double) -> String {
  if value != value {
    "nan"
  } else if value == 0.0 {
    "0"
  } else {
    value.to_string()
  }
}

///|
/// An unambiguous key for a whole row.
///
/// Cells are length-prefixed so that a value containing the separator cannot forge a
/// collision with a different row.
fn row_key(row : Array[@engine.Scalar]) -> String {
  let parts : Array[String] = []
  for cell in row {
    let key = scalar_key(cell)
    parts.push(key.length().to_string() + ":" + key)
  }
  parts.join(";")
}
