///|
/// The VARIANT that `STATS(expr)` returns, and the field reads that take it apart.
///
/// Why this is a separate file: every number below is oracle-pinned, and keeping them together
/// makes the pin readable. DuckDB's `STATS(expr)` is a scalar function that reports the
/// PLANNER's statistics for the expression -- its zonemaps, narrowed by filters -- as a VARIANT
/// whose field set depends on the expression's type. This engine has no statistics propagator,
/// so it answers the one case where the answer is a property of the value itself: a CONSTANT
/// expression. A non-constant argument is refused by name in the binder.
///
/// The VARIANT VALUE rules (cast in/out, comparison, display) are in variant_value.mbt; this file
/// only decides which statistics a value has.

///|
/// The statistics of a constant expression, as the VARIANT value `STATS` returns.
///
/// Oracle-pinned against DuckDB 2.0.1. The field set is the ARGUMENT TYPE's, not a fixed schema,
/// and the measurements that a plausible guess would get wrong are:
///   * a non-NULL VARCHAR has min/max/min_string_length/max_string_length and NO
///     total_string_length; a NULL-only string set has max_string_length = 0 and
///     total_string_length = 0 and NO min/max (and its child form keeps has_unicode);
///   * an ordered family (integers, BOOLEAN, DECIMAL, FLOAT/DOUBLE, DATE, TIMESTAMP, INTERVAL)
///     reports min/max only when no element is NULL: `STATS([3, NULL, 4])` has has_null = true
///     and no bounds, while `STATS([3, 4])` has both;
///   * a LIST reports child_stats INSTEAD of min/max, and its child_stats field set is the
///     element type's even when the list is NULL or empty;
///   * a NULL list's child_stats is has_no_null = false, has_null = false, while a NULL *scalar*
///     simply drops the bounds and keeps the type's other fields.
fn stats_of_constant(
  value : Scalar,
  type_ : LogicalType,
) -> Scalar raise EngineError {
  let fields : Array[(String, Scalar)] = [("approx_unique", stat_count(1L))]
  match type_ {
    List(inner) => {
      if !stats_element_type_supported(inner) {
        raise EngineError::NotSupported(
          feature="scalar function: STATS over " + type_.sql_name(),
          detail="STATS has no verified statistics shape for a list of " +
            inner.sql_name(),
        )
      }
      let is_null_list = value.is_null()
      fields.push(("has_no_null", Scalar::Bool(!is_null_list)))
      fields.push(("has_null", Scalar::Bool(is_null_list)))
      let elements : Array[Scalar] = if is_null_list {
        []
      } else {
        match value {
          List(values) => values
          _ =>
            raise EngineError::Internal(
              message="a LIST value did not carry its elements",
            )
        }
      }
      fields.push(
        (
          "child_stats",
          sorted_stats_struct(child_stats_fields(elements, inner)),
        ),
      )
    }
    _ =>
      for field in scalar_stats_fields(value, type_) {
        fields.push(field)
      }
  }
  Variant(sorted_stats_struct(fields))
}

///|
/// Whether a scalar type has a measured `STATS` shape.
///
/// The set is exactly the types whose statistics were read off the oracle: the numeric family,
/// BOOLEAN, DATE, TIMESTAMP, INTERVAL and VARCHAR. BLOB, STRUCT and the nested containers have
/// no measured shape here and are refused by name instead of being given a guessed one.
fn stats_scalar_type_supported(t : LogicalType) -> Bool {
  match t {
    TinyInt
    | UTinyInt
    | SmallInt
    | USmallInt
    | Integer
    | UInteger
    | BigInt
    | UBigInt
    | HugeInt
    | UHugeInt
    | Float
    | Double
    | Decimal(_, _)
    | Boolean
    | Date
    | Timestamp
    | Interval
    | Varchar => true
    _ => false
  }
}

///|
/// Whether a LIST's element type has a measured `STATS` shape.
///
/// Nested lists are excluded on purpose: DuckDB's child stats for a LIST of LIST drops
/// `approx_unique` and nests another `child_stats`, a shape this engine has not pinned.
fn stats_element_type_supported(t : LogicalType) -> Bool {
  // The untyped NULL element type is supported too: measured, STATS([NULL]) has a child_stats of
  // {has_no_null: false, has_null: true} and STATS([]) of {false, false}.
  t == LogicalType::Null || stats_scalar_type_supported(t)
}

///|
/// The statistics field list of one constant scalar value.
fn scalar_stats_fields(
  value : Scalar,
  t : LogicalType,
) -> Array[(String, Scalar)] raise EngineError {
  match t {
    // The untyped NULL literal has no type-derived fields at all: measured, STATS(NULL) is
    // {approx_unique, has_no_null, has_null} with no min/max and no string fields.
    Null =>
      [("has_no_null", Scalar::Bool(false)), ("has_null", Scalar::Bool(true))]
    Varchar => {
      let strings : Array[String] = match value {
        String(s) => [s]
        Null => []
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR value did not hold a string",
          )
      }
      string_stats_fields(strings, value.is_null())
    }
    _ =>
      if !stats_scalar_type_supported(t) {
        raise EngineError::NotSupported(
          feature="scalar function: STATS over " + t.sql_name(),
          detail="STATS has no verified statistics shape for " + t.sql_name(),
        )
      } else if value.is_null() {
        [("has_no_null", Scalar::Bool(false)), ("has_null", Scalar::Bool(true))]
      } else {
        [
          ("has_no_null", Scalar::Bool(true)),
          ("has_null", Scalar::Bool(false)),
          ("max", value),
          ("min", value),
        ]
      }
  }
}

///|
/// The statistics field list of the elements of one constant LIST.
///
/// A NULL or empty list has no elements, so every flag is false; for a VARCHAR element type the
/// string fields are still reported, because DuckDB derives the child field set from the TYPE.
fn child_stats_fields(
  elements : Array[Scalar],
  inner : LogicalType,
) -> Array[(String, Scalar)] raise EngineError {
  if inner == LogicalType::Varchar {
    let strings : Array[String] = []
    let mut has_null = false
    for element in elements {
      match element {
        String(s) => strings.push(s)
        Null => has_null = true
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR list element did not hold a string",
          )
      }
    }
    string_stats_fields(strings, has_null)
  } else if !stats_element_type_supported(inner) {
    raise EngineError::NotSupported(
      feature="scalar function: STATS over " + inner.sql_name() + "[]",
      detail="STATS has no verified statistics shape for a list of " +
        inner.sql_name(),
    )
  } else {
    ordered_child_stats_fields(elements)
  }
}

///|
/// The statistics field list of a set of ordered (non-VARCHAR) values.
///
/// Measured rule: bounds are present only when at least one value is non-NULL AND no value is
/// NULL. A single NULL among the values drops both bounds, which is what DuckDB answers for
/// `STATS([3, NULL, 4])` -- so min/max are NOT computed over the non-NULL subset.
fn ordered_child_stats_fields(
  elements : Array[Scalar],
) -> Array[(String, Scalar)] raise EngineError {
  let mut has_null = false
  let mut has_no_null = false
  let mut min_value : Scalar = Scalar::Null
  let mut max_value : Scalar = Scalar::Null
  for element in elements {
    if element.is_null() {
      has_null = true
    } else {
      has_no_null = true
      // Ties keep the FIRST value, which is what DuckDB does: STATS([interval '1 month',
      // interval '30 days']) reports '1 month' as both bounds although the two are equal.
      if min_value.is_null() || stat_compare(element, min_value) < 0 {
        min_value = element
      }
      if max_value.is_null() || stat_compare(element, max_value) > 0 {
        max_value = element
      }
    }
  }
  let fields : Array[(String, Scalar)] = [
    ("has_no_null", Scalar::Bool(has_no_null)),
    ("has_null", Scalar::Bool(has_null)),
  ]
  if has_no_null && !has_null {
    fields.push(("max", max_value))
    fields.push(("min", min_value))
  }
  fields
}

///|
/// Whether a string holds a non-ASCII code point -- STATS' `has_unicode` flag.
fn has_non_ascii(chars : Array[Char]) -> Bool {
  for c in chars {
    if c.to_int() > 127 {
      return true
    }
  }
  false
}

///|
/// The text DuckDB stores for one VARCHAR statistic bound: every byte outside printable ASCII,
/// plus `"` (0x22), `'` (0x27) and `\` (0x5C), written as `\xNN` with UPPER-case hex digits.
///
/// Oracle-checked byte by byte over every code point below 0x80 plus a few multi-byte ones.
/// Multi-byte code points escape per UTF-8 BYTE, so `'ü'` is `\xC3\xBC` and never `\xFC`.
fn stat_string_bound(text : String) -> String {
  let builder = StringBuilder()
  for c in text.to_array() {
    let code = c.to_int()
    let bytes : Array[Int32] = []
    if code < 0x80 {
      bytes.push(code)
    } else if code < 0x800 {
      bytes.push(0xC0 | (code >> 6))
      bytes.push(0x80 | (code & 0x3F))
    } else if code < 0x10000 {
      bytes.push(0xE0 | (code >> 12))
      bytes.push(0x80 | ((code >> 6) & 0x3F))
      bytes.push(0x80 | (code & 0x3F))
    } else {
      bytes.push(0xF0 | (code >> 18))
      bytes.push(0x80 | ((code >> 12) & 0x3F))
      bytes.push(0x80 | ((code >> 6) & 0x3F))
      bytes.push(0x80 | (code & 0x3F))
    }
    for byte in bytes {
      if byte >= 0x20 &&
        byte <= 0x7E &&
        byte != 0x22 &&
        byte != 0x27 &&
        byte != 0x5C {
        builder.write_char(byte.unsafe_to_char())
      } else {
        builder.write_view("\\x")
        builder.write_char(blob_hex_digit(byte / 16))
        builder.write_char(blob_hex_digit(byte % 16))
      }
    }
  }
  builder.to_string()
}

///|
/// The statistics field list of a set of VARCHAR values.
///
/// Oracle-pinned: `has_unicode` is always reported; the bounds and the two string lengths are
/// reported only when at least one non-NULL string exists; a set with no non-NULL string reports
/// a zero maximum length and a zero total length instead. String lengths are UTF-8 BYTE lengths,
/// not code points -- DuckDB answers `max_string_length` 9 for `'1234567ü'`.
///
/// The BOUND TEXT is stored ESCAPED, not raw: measured on 2.0.1, `STATS('1234567ü')` stores
/// `1234567\xC3\xBC`, so `.min` and `.max` print the escapes. The escaping is byte-wise and
/// covers everything printable ASCII excludes plus `"`, `'` and `\` (measured: `STATS('a"b')`
/// stores `a\x22b`, `STATS('a\b')` stores `a\x5Cb`, `STATS(E'a\tb')` stores `a\x09b`). Ordering
/// still runs on the RAW strings, which is why the escape happens after the min/max choice.
fn string_stats_fields(
  strings : Array[String],
  has_null : Bool,
) -> Array[(String, Scalar)] {
  let fields : Array[(String, Scalar)] = [
    ("has_no_null", Scalar::Bool(strings.length() > 0)),
    ("has_null", Scalar::Bool(has_null)),
    (
      "has_unicode",
      Scalar::Bool(strings.iter().any(fn(s) { has_non_ascii(s.to_array()) })),
    ),
  ]
  if strings.length() > 0 {
    let mut min_string = strings[0]
    let mut max_string = strings[0]
    let mut min_length = utf8_byte_length(strings[0])
    let mut max_length = min_length
    for i = 1; i < strings.length(); i = i + 1 {
      let text = strings[i]
      let length = utf8_byte_length(text)
      // Lexicographic, like DuckDB's min/max: MoonBit's built-in String comparison is SHORTLEX,
      // which would put 'z' before 'aa'.
      if compare_strings(text, min_string) < 0 {
        min_string = text
      }
      if compare_strings(text, max_string) > 0 {
        max_string = text
      }
      // The length fields are the MINIMUM and MAXIMUM lengths of the set, NOT the lengths of the
      // min and max strings. Measured: STATS(['aa','b']) reports min 'aa' with
      // min_string_length 1 and max 'b' with max_string_length 2.
      if length < min_length {
        min_length = length
      }
      if length > max_length {
        max_length = length
      }
    }
    fields.push(("max", Scalar::String(stat_string_bound(max_string))))
    fields.push(("max_string_length", stat_count(max_length.to_int64())))
    fields.push(("min", Scalar::String(stat_string_bound(min_string))))
    fields.push(("min_string_length", stat_count(min_length.to_int64())))
  } else {
    fields.push(("max_string_length", stat_count(0L)))
    fields.push(("total_string_length", stat_count(0L)))
  }
  fields
}

///|
/// A statistics STRUCT with its fields in DuckDB's VARIANT order: sorted by field name.
///
/// A VARIANT's object form is sorted, so rendering `STATS(...)` prints
/// `{'approx_unique': 1, 'child_stats': ..., 'has_no_null': true, ...}`. Sorting when the value
/// is BUILT keeps the stored struct and the rendered text in the same order, which is what makes
/// the value and its display agree.
fn sorted_stats_struct(fields : Array[(String, Scalar)]) -> Scalar {
  let names : Array[String] = fields.map(fn(field) {
    let (name, _) = field
    name
  })
  let order : Array[Int32] = Array::makei(names.length(), fn(i) { i })
  // compare_strings, not String::compare: MoonBit orders strings SHORTLEX (length first), and a
  // field list must sort by DuckDB's lexicographic name order.
  order.sort_by(fn(a, b) { compare_strings(names[a], names[b]) })
  Scalar::Struct(order.map(fn(i) { fields[i] }))
}

///|
/// An unsigned statistic count: DuckDB types approx_unique and the string lengths UBIGINT.
fn stat_count(n : Int64) -> Scalar {
  Scalar::UHugeInt(@big.BigInt::from_int64(n))
}

///|
/// Order two constant values for a min/max bound.
///
/// Every family but INTERVAL goes through the engine's own comparison, so the bounds agree with
/// ORDER BY. INTERVAL has no comparison operator in this engine yet, so its documented ordering
/// is applied here: see `interval_stat_compare`.
fn stat_compare(left : Scalar, right : Scalar) -> Int32 raise EngineError {
  match (left, right) {
    (Interval(a), Interval(b)) => interval_stat_compare(a, b)
    _ => compare_scalars(left, right)
  }
}

///|
/// DuckDB's INTERVAL ordering: a total order in microseconds with a MONTH counted as 30 days.
///
/// Oracle-checked against 2.0.1: `interval '1 month' = interval '30 days'` is true,
/// `'1 month' > '29 days'` is true, `'1 month' < '31 days'` is true, and
/// `-1 month < -29 days` is true. The total is computed in 128 bits because a month field of
/// 2^31 multiplied by a month's microseconds does not fit 64.
fn interval_stat_compare(a : Interval, b : Interval) -> Int32 {
  interval_stat_micros(a).compare(interval_stat_micros(b))
}

///|
/// An INTERVAL's position on DuckDB's total order, in microseconds, at 30 days per month.
fn interval_stat_micros(iv : Interval) -> @big.BigInt {
  @big.BigInt::from_int64(iv.months.to_int64())
  .mul(@big.BigInt::from_int64(2592000000000L))
  .add(
    @big.BigInt::from_int64(iv.days.to_int64()).mul(
      @big.BigInt::from_int64(86400000000L),
    ),
  )
  .add(@big.BigInt::from_int64(iv.micros))
}

///|
/// The number of UTF-8 bytes in a string.
///
/// MoonBit strings are Unicode code points, so the byte count is derived here: one byte below
/// 0x80, two below 0x800, three below 0x10000, four above. This is the length DuckDB's string
/// statistics report (measured: `max_string_length` is 6 for a five-code-point 'hello' whose
/// second code point is accented).
fn utf8_byte_length(text : String) -> Int32 {
  let mut count = 0
  for ch in text.to_array() {
    let code_point = ch.to_int()
    count = count +
      (if code_point < 0x80 {
        1
      } else if code_point < 0x800 {
        2
      } else if code_point < 0x10000 {
        3
      } else {
        4
      })
  }
  count
}

///|
/// Read one field of a VARIANT value, as a VARIANT.
///
/// Measured against 2.0.1: a field read on a VARIANT that does not hold a STRUCT, or that holds
/// one without that key, is NULL rather than an error -- the field set is not in the type, so a
/// missing key cannot be a binder error. The lookup is CASE-SENSITIVE, unlike a STRUCT field
/// read: a VARIANT's key is a JSON object key, not a SQL identifier, and the oracle answers NULL
/// for `(STATS([3, 4])).CHILD_STATS` while `.child_stats` is the struct.
fn variant_field(value : Scalar, field : String) -> Scalar {
  match value {
    Struct(fields) => {
      for entry in fields {
        let (name, field_value) = entry
        if name == field {
          return Variant(field_value)
        }
      }
      Scalar::Null
    }
    Variant(inner) => variant_field(inner, field)
    _ => Scalar::Null
  }
}
