///|
/// The unit and zone a `Scalar::Temporal` value is stored in.
///
/// The unit is part of the VALUE here, not a formatting flag: TIMESTAMP_S holds whole seconds,
/// TIMESTAMP_NS holds nanoseconds, and a cast between units is a real conversion with a
/// rounding rule. The zone-aware members hold a UTC instant (TIMESTAMPTZ, TIMESTAMPTZ_NS) or a
/// local time plus the offset it was written with (TIMETZ); the session time zone that turns a
/// UTC instant into display text is fixed to UTC by this engine (`civil.mbt`).
#derive(Eq, Debug)
pub(all) enum TemporalKind {
  /// TIMESTAMP_S: seconds since 1970-01-01 00:00:00.
  TimestampSeconds
  /// TIMESTAMP_MS: milliseconds since 1970-01-01 00:00:00.
  TimestampMilliseconds
  /// TIMESTAMP_NS: nanoseconds since 1970-01-01 00:00:00.
  TimestampNanoseconds
  /// TIMESTAMP WITH TIME ZONE: microseconds since the epoch, UTC.
  TimestampTzMicros
  /// TIMESTAMPTZ_NS: nanoseconds since the epoch, UTC.
  TimestampTzNanos
  /// TIME: microseconds since midnight.
  TimeMicros
  /// TIME_NS: nanoseconds since midnight.
  TimeNanos
  /// TIME WITH TIME ZONE: microseconds since midnight LOCAL, plus the written UTC offset.
  TimeTzMicros
}

///|
/// A single SQL value with its MoonBit representation, independent of the logical
/// type that gives it meaning.
///
/// `Scalar` is the boundary type: it appears in literals, in comparison results, and
/// when a column cell is materialized for observation. Execution hot paths work on
/// `Column` arrays instead, never on boxed `Scalar` cells.
pub(all) enum Scalar {
  /// SQL NULL. Distinct from every non-NULL value, including empty text and zero.
  Null
  /// BOOLEAN.
  Bool(Bool)
  /// Any integer logical type, widened to 64 bits for uniform arithmetic.
  Int(Int64)
  /// FLOAT.
  Float(Float)
  /// DOUBLE.
  Double(Double)
  /// VARCHAR.
  String(String)
  /// BLOB.
  Blob(Bytes)
  /// DATE, as days since 1970-01-01.
  Date(Int32)
  /// TIMESTAMP, as microseconds since 1970-01-01 00:00:00.
  Timestamp(Int64)
  /// One of the unit-specific or zone-aware temporal values. `offset` is the written UTC
  /// offset in seconds and is meaningful only for `TimeTzMicros`; every other kind stores 0.
  ///
  /// These are separate from `Timestamp` rather than a flagged Timestamp because their
  /// storage units differ: rendering TIMESTAMP_NS at nanosecond resolution and TIMESTAMP_S
  /// without a fraction are value rules, and a single microsecond payload could not hold a
  /// nanosecond timestamp exactly.
  Temporal(kind~ : TemporalKind, value~ : Int64, offset~ : Int32)
  /// INTERVAL, as DuckDB's independent months, days and microseconds. Never folded into a
  /// single unit, because a month and a day are not fixed lengths.
  Interval(Interval)
  /// HUGEINT, exact. Never widened to Double.
  HugeInt(@big.BigInt)
  /// UHUGEINT, exact: always in 0 .. 2^128-1, never widened to Double and never negative.
  UHugeInt(@big.BigInt)
  /// UUID: the natural 128-bit unsigned value of the identifier (the same number
  /// `UUID::UHUGEINT` returns), exact.
  ///
  /// A separate variant rather than a UHUGEINT with the column type deciding the display: the
  /// boundary type `Scalar` travels without a logical type (a query result cell, a list
  /// element, a STRUCT field), so a value that printed as a decimal integer would be a wrong
  /// rendering wherever the type is not at hand. Rendering, grouping and comparison are exact
  /// here, and the bit cast to UHUGEINT is an explicit copy of the same payload.
  Uuid(@big.BigInt)
  /// DECIMAL, as an exact unscaled integer plus the scale that interprets it. `2.50` at
  /// scale 2 is the integer 250; the value is never approximated through Double.
  Decimal(@big.BigInt, Int32)
  /// SQL LIST: the element values in order.
  ///
  /// Elements keep their own `Scalar` variant, including `Null`, so `[1, NULL]` is a list of
  /// two values rather than a list with a missing slot. The element type lives in the
  /// column's `LogicalType::List`, which is what gives an empty list a declared type.
  List(Array[Scalar])
  /// BIGNUM, an exact integer of unbounded width. Never approximated through Double.
  Bignum(@big.BigInt)
  /// SQL STRUCT: the field values in field order, each paired with its field name.
  ///
  /// The names travel with the value because a struct value is self-describing here, exactly
  /// as DuckDB's own nested Value carries its children's names: rendering and equality then
  /// need no type argument. The columnar payload is positional (see ColumnData::Struct), and
  /// Column::value_at re-attaches the COLUMN TYPE's field names, so a value whose order
  /// disagrees with its declared type shows up as a visibly mis-ordered struct instead of
  /// being masked by the value's own names.
  Struct(Array[(String, Scalar)])
  /// SQL MAP: the key/value entries in insertion order, with both sides unboxed as `Scalar`.
  ///
  /// The ORDER is the value: DuckDB's map preserves insertion order and its equality is
  /// order-sensitive (measured: `MAP {'a': 1, 'b': 2} = MAP {'b': 2, 'a': 1}` is false), so a
  /// sorted payload would silently answer a different question. A key is never NULL in a valid
  /// map -- DuckDB rejects a NULL key at construction -- while a value may be.
  Map(Array[(Scalar, Scalar)])
  /// SQL TUPLE: the field values in order, with no names. `ROW(1, 2)` produces one; DuckDB
  /// displays it as `(1, 2)` and treats it as a distinct type from a STRUCT with the same
  /// fields, though the two cast to each other positionally.
  Tuple(Array[Scalar])
  /// SQL AGGREGATE_STATE: one aggregate's intermediate state, produced by EXPORT_STATE, combined
  /// by combine/combine_aggr and consumed by finalize.
  ///
  /// The fields are the accumulator itself, in DuckDB's own field order and with the storage the
  /// aggregate uses (an exact HUGEINT for an integer sum, the UNSCALED integer for a DECIMAL sum,
  /// a DOUBLE for fsum's value/err pair). The kind travels with the value so rendering and
  /// finalize work wherever a state is handled, including inside a list or a boxed cell.
  AggregateState(kind~ : AggregateKind, fields~ : Array[(String, Scalar)])
  /// SQL ENUM: the declared label list and the index of this value's label.
  ///
  /// The LABELS travel with the value because `Scalar` is the boundary type: rendering and
  /// equality are decided without a logical type at hand (inside a list, a struct field, a
  /// result cell). The INDEX is the value: DuckDB orders enum values by label index, and a
  /// VARCHAR payload would sort them lexically instead, which is a different answer for
  /// `ORDER BY` and for `MIN`/`MAX`.
  Enum(labels~ : Array[String], index~ : Int32)
  /// SQL UNION: the active member's tag and its value.
  ///
  /// A union value is exactly one member, so the tag travels with the value (rendering and
  /// equality need no logical type at hand); the member VALUES are ordinary scalars.
  UnionValue(tag~ : String, value~ : Scalar)
  /// SQL VARIANT: a dynamically typed value.
  ///
  /// The engine produces one from `STATS(expr)` (wrapping the statistics it computed for a
  /// constant expression) and from any `value::VARIANT` cast. A STATS variant wraps a STRUCT
  /// whose fields are the statistics, which is what makes the field set depend on the argument
  /// instead of on a fixed schema; a cast variant wraps the value itself. Field access, rendering
  /// and the value's own order are DuckDB's (variant_value.mbt).
  Variant(Scalar)
}

///|
/// Whether this is SQL NULL.
pub fn Scalar::is_null(self : Scalar) -> Bool {
  match self {
    Null => true
    _ => false
  }
}

///|
/// Canonical text form, used for observation reports and snapshot files.
///
/// This is not DuckDB's display formatting; it is a stable, unambiguous encoding for
/// comparison. `NULL` is spelled `NULL` so it can never collide with the empty string
/// or with the text `""`.
pub fn Scalar::to_canonical_string(self : Scalar) -> String {
  match self {
    Null => "NULL"
    // A union's canonical form names the active tag, so a union can never collide with its own
    // member value; the display form renders the member alone (DuckDB's rule).
    UnionValue(tag~, value~) =>
      "union(" + tag + ": " + value.to_canonical_string() + ")"
    Bool(b) => if b { "true" } else { "false" }
    Int(i) => i.to_string()
    Float(f) => f.to_string()
    Double(d) => d.to_string()
    String(s) => s
    // A BLOB's canonical form is DuckDB's own escape rendering. It is injective (a literal
    // backslash always begins an escape), so it is a safe equality key for grouping and
    // set-operation deduplication as well as the display text.
    Blob(b) => blob_text(b)
    Date(d) => date_string(d.to_int64())
    Timestamp(t) => timestamp_string(t)
    // TIMESTAMP_S/MS/NS, TIMESTAMP[TZ], TIME, TIME_NS and TIMETZ each render in their own unit,
    // because the unit is part of the value: TIMESTAMP_S never prints a fraction and
    // TIMESTAMP_NS prints up to nine digits. A zone-aware kind renders in the engine's fixed
    // session zone (UTC), so the suffix is the session offset.
    Temporal(kind~, value~, offset~) => temporal_display(kind, value, offset)
    Interval(iv) => iv.to_text()
    HugeInt(h) => h.to_string()
    UHugeInt(h) => h.to_string()
    Uuid(bits) => uuid_text(bits)
    Decimal(u, scale) => decimal_canonical_string(u, scale)
    Bignum(v) => v.to_string()
    // An ENUM renders as its LABEL, never as the index; the label list is part of the value so
    // this needs no logical type.
    Enum(labels~, index~) => labels[index.to_int()]
    List(values) =>
      "[" + values.map(fn(v) { list_element_string(v) }).join(", ") + "]"
    // A map is rendered the way DuckDB prints one: `{key=value, ...}` in insertion order, with
    // the map's own quoting rule for each key and value (map_display_string).
    Map(entries) => map_display_string(entries)
    // A struct is rendered the way DuckDB prints one: field names in single quotes, in
    // declaration order, with the nested value rules of list_element_string. The canonical
    // form and the display form are the same text here because neither DOUBLE inside a
    // struct nor anything else has a second spelling.
    // A state renders as its accumulator: bare when it is one value, as a struct when it is
    // several. Measured on the pinned 2.0.1 oracle (see aggregate_state_text).
    AggregateState(fields~, ..) => aggregate_state_text(fields)
    Struct(fields) =>
      "{" +
      fields
      .map(fn(field) {
        let (name, value) = field
        struct_key_text(name) + ": " + list_element_string(value)
      })
      .join(", ") +
      "}"
    // A tuple renders positionally, with no field names: (1, 2). DuckDB writes a trailing
    // comma for a one-element tuple (ROW(1)::VARCHAR is "(1,)"), which is what keeps it
    // distinguishable from a parenthesised scalar.
    Tuple(values) => tuple_display_string(values)
    Variant(inner) => variant_display_string(inner)
  }
}

///|
/// Render one element the way DuckDB renders it inside a list.
///
/// A list is not a text value: DuckDB writes each element with the element type's own
/// rendering, separated by `, `, and only a TIMESTAMP element is quoted. That is exactly what
/// the oracle prints for `[true, false]`, `[a, b]`, `[1, NULL]`, and
/// `['1996-01-01 00:00:00']`, so the same rules are applied here rather than reusing the
/// scalar canonical form, which would print `1` where a DOUBLE element must print `1.0`.
fn list_element_string(value : Scalar) -> String {
  match value {
    Null => "NULL"
    // A union element renders as its active member, like the top-level display form.
    UnionValue(value~, ..) => list_element_string(value)
    Bool(b) => if b { "true" } else { "false" }
    Int(i) => i.to_string()
    Float(f) => duckdb_float_string(f)
    Double(d) => duckdb_double_string(d)
    String(s) => nested_string_text(s)
    // A blob element is the BLOB's escape text, then the ordinary VARCHAR element rule: quote
    // it when it contains a character the list syntax would misread, and double the backslashes
    // inside the quotes. Oracle-checked on 2.0.1: [BLOB '\x00', BLOB 'A', BLOB '{a: 1}']
    // renders ['\\x00', A, '{a: 1}'].
    Blob(b) => nested_string_text(blob_text(b))
    Date(d) => date_string(d.to_int64())
    // Oracle-checked against DuckDB 2.0.1: a TIMESTAMP element is quoted inside a list, while a
    // DATE or VARCHAR element is not.
    Timestamp(t) => "'" + timestamp_string(t) + "'"
    // The unit-specific and zone-aware temporal kinds are time-like values, so they follow the
    // TIMESTAMP quoting rule; DATE is the one temporal type DuckDB leaves unquoted.
    Temporal(kind~, value~, offset~) =>
      "'" + temporal_display(kind, value, offset) + "'"
    Interval(iv) => iv.to_text()
    HugeInt(h) => h.to_string()
    UHugeInt(h) => h.to_string()
    Uuid(bits) => uuid_text(bits)
    Decimal(u, scale) => decimal_canonical_string(u, scale)
    Bignum(v) => v.to_string()
    // Inside a list an ENUM is a VARCHAR-like element: unquoted unless the text would be
    // misread, exactly like a VARCHAR element (the corpus renders [sad] and [(happy,), (sad,)]).
    Enum(labels~, index~) => nested_string_text(labels[index.to_int()])
    List(values) =>
      "[" + values.map(fn(v) { list_element_string(v) }).join(", ") + "]"
    // A map element renders with the map display form, unquoted: measured on 2.0.1,
    // `[MAP {'a': 1}]::VARCHAR` is `[{a=1}]`, not `['{a=1}']`.
    Map(entries) => map_display_string(entries)
    Struct(fields) =>
      "{" +
      fields
      .map(fn(field) {
        let (name, value) = field
        struct_key_text(name) + ": " + list_element_string(value)
      })
      .join(", ") +
      "}"
    // A TUPLE element is positional and unquoted, so a list of tuples prints
    // [(1, 1), (2, 2)] -- the corpus's list_value_nested_lists.test value.
    Tuple(values) => tuple_display_string(values)
    // A VARIANT element renders as the value it carries, with the variant's own nested rule
    // (sorted keys, quoted temporal elements) applied by variant_nested_string.
    Variant(inner) => variant_nested_string(inner)
    // A state element renders the same way it renders at the top level; its fields are already
    // rendered with this nested rule, so there is no second spelling to keep in step.
    AggregateState(fields~, ..) => aggregate_state_text(fields)
  }
}

///|
/// Render a STRUCT field NAME the way DuckDB does: always single-quoted, with a backslash and an
/// apostrophe backslash-escaped.
///
/// A struct key is rendered with the STRUCT_KEY form of DuckDB's escaping, which ALWAYS quotes
/// (unlike a value, which is quoted only when it would be misread). Measured on 2.0.1: a field
/// named `backslash\\name` displays as `'backslash\\\\name'` and one named `{\'name\'}` as
/// `'{\\'name\\'}'`, so escaping the name is not cosmetic -- it is what tells the reader where
/// the name ends.
fn struct_key_text(name : String) -> String {
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in name {
    if ch == '\'' || ch == '\\' {
      sb.write_char('\\')
    }
    sb.write_char(ch)
  }
  sb.write_char('\'')
  sb.to_string()
}

///|
/// Render a MAP the way DuckDB displays one: `{key=value, ...}` in insertion order.
///
/// The rules are DuckDB's `MapToVarcharCast`: each key and value is first converted to VARCHAR
/// by its own type's cast, then a NON-nested text is single-quoted when it would be misread --
/// empty, leading or trailing whitespace, case-insensitive `null`, or any character in
/// `"'(),:=[]{}` -- and inside the quotes a backslash and an apostrophe are backslash-escaped.
/// A nested value (LIST/STRUCT/TUPLE/MAP) is written bare, at every depth. Measured against
/// 2.0.1: `{a=b}` for plain text, `{'a,b'='c,d'}` for commas, `{'NULL'='NULL'}` for the text
/// NULL, `{1=NULL}` for a NULL value, and `[{a=1}]` for a list of maps.
fn map_display_string(entries : Array[(Scalar, Scalar)]) -> String {
  let parts : Array[String] = []
  for entry in entries {
    let (key, value) = entry
    parts.push(map_value_text(key) + "=" + map_value_text(value))
  }
  "{" + parts.join(", ") + "}"
}

///|
/// One map key or value as the map display writes it.
fn map_value_text(value : Scalar) -> String {
  match value {
    Null => "NULL"
    // A nested value already IS its display text; DuckDB writes it bare, never quoted.
    List(_) | Struct(_) | Tuple(_) | Map(_) => value.to_duckdb_string()
    // Everything else goes through the VARCHAR cast and then the map quoting rule. A DATE, an
    // INTERVAL and a TIMESTAMP are scalars here, so their text is quoted when it needs it --
    // measured: `{a='2020-01-01 00:00:00'}` for a TIMESTAMP value (the colon quotes it).
    other => map_quote_text(other.to_duckdb_string())
  }
}

///|
/// DuckDB's map-text quoting rule for one non-nested key or value.
fn map_quote_text(text : String) -> String {
  if !map_text_needs_quotes(text) {
    return text
  }
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in text {
    if ch == '\'' || ch == '\\' {
      sb.write_char('\\')
    }
    sb.write_char(ch)
  }
  sb.write_char('\'')
  sb.to_string()
}

///|
/// Whether a map key/value text must be quoted: empty, leading or trailing space, the word
/// `null` in any case, or any byte in DuckDB's `NestedToVarcharCast::LOOKUP_TABLE`.
fn map_text_needs_quotes(text : String) -> Bool {
  let chars = text.to_array()
  if chars.length() == 0 {
    return true
  }
  if map_char_is_space(chars[0]) || map_char_is_space(chars[chars.length() - 1]) {
    return true
  }
  if chars.length() == 4 && text.to_lower() == "null" {
    return true
  }
  for ch in chars {
    if map_char_needs_quotes(ch) {
      return true
    }
  }
  false
}

///|
/// DuckDB's byte table for the characters a map key/value cannot contain unquoted:
/// `" ' ( ) , : = [ \ ] { }`.
fn map_char_needs_quotes(ch : Char) -> Bool {
  match ch {
    '"' | '\'' | '(' | ')' | ',' | ':' | '=' | '[' | '\\' | ']' | '{' | '}' =>
      true
    _ => false
  }
}

///|
/// DuckDB's `CharacterIsSpace`: the ASCII whitespace set.
fn map_char_is_space(ch : Char) -> Bool {
  match ch {
    ' ' | '\t' | '\n' | '\u{B}' | '\u{C}' | '\r' => true
    _ => false
  }
}

///|
/// Render a TUPLE value the way DuckDB displays one: positionally, in field order, with the
/// nested element rules of `list_element_string`, and a trailing comma when there is exactly
/// one field (`ROW(1)::VARCHAR` is `(1,)` on 2.0.1).
fn tuple_display_string(values : Array[Scalar]) -> String {
  let parts = values.map(fn(value) { list_element_string(value) })
  if parts.length() == 1 {
    "(" + parts[0] + ",)"
  } else {
    "(" + parts.join(", ") + ")"
  }
}

///|
/// Render a value the way DuckDB displays a VARIANT's value.
///
/// Two rules make this its own renderer rather than the column renderer:
///   * an OBJECT'S KEYS ARE SORTED. Oracle-checked against 2.0.1: `{'b': 1, 'a': 2}::VARIANT`
///     renders `{'a': 2, 'b': 1}`, while the same STRUCT value without the cast keeps its
///     declaration order; a nested object is sorted at every level and a list keeps its order;
///   * a TOP-LEVEL temporal scalar is UNQUOTED while a NESTED one is quoted, which is the one
///     place the top level and the element level disagree. Measured: TIMESTAMP
///     '2020-01-01'::VARIANT renders `2020-01-01 00:00:00`, but ['2020-01-01 00:00:00']::VARIANT
///     renders `['2020-01-01 00:00:00']` and {'a': TIMESTAMP '2020-01-01'}::VARIANT renders
///     `{'a': '2020-01-01 00:00:00'}`. DATE stays unquoted at both levels.
fn variant_display_string(value : Scalar) -> String {
  match value {
    Variant(inner) => variant_display_string(inner)
    Struct(_) | List(_) => variant_nested_string(value)
    // A top-level scalar keeps the plain column display: an unquoted TIMESTAMP, a bare VARCHAR,
    // and a DOUBLE with its floating-point spelling.
    other => other.to_duckdb_string()
  }
}

///|
/// Render one value NESTED inside a variant's list or object.
///
/// The element rules are DuckDB's list rules (an INTERVAL is `1 year`, a DOUBLE keeps its `.0`,
/// a TIMESTAMP is quoted), applied at every depth.
fn variant_nested_string(value : Scalar) -> String {
  match value {
    Variant(inner) => variant_nested_string(inner)
    Struct(fields) => {
      let names : Array[String] = fields.map(fn(field) {
        let (name, _) = field
        name
      })
      let order : Array[Int32] = Array::makei(names.length(), fn(i) { i })
      // compare_strings, not String::compare: MoonBit orders strings SHORTLEX (length first),
      // while DuckDB and this engine's SQL ordering are lexicographic.
      order.sort_by(fn(a, b) { compare_strings(names[a], names[b]) })
      "{" +
      order
      .map(fn(i) {
        let (name, field_value) = fields[i]
        "'" + name + "': " + variant_nested_string(field_value)
      })
      .join(", ") +
      "}"
    }
    List(values) =>
      "[" + values.map(fn(v) { variant_nested_string(v) }).join(", ") + "]"
    other => list_element_string(other)
  }
}

///|
/// DuckDB's display text for one scalar: the string `CAST(value AS VARCHAR)` produces.
///
/// This is a RENDERING contract, separate from `to_canonical_string`, which stays the stable
/// encoding used for grouping keys and set-operation deduplication. Keeping them apart is not
/// cosmetic: a canonical form must not change when DuckDB's display conventions change, and a
/// display form must not be used as an equality key (`-0.0` and `0.0` are the same SQL value but
/// different display texts). Only DOUBLE differs from the canonical form today; every other
/// variant is identical, and the list form already renders elements with the rules below.
pub fn Scalar::to_duckdb_string(self : Scalar) -> String {
  match self {
    Double(d) => duckdb_double_string(d)
    // A UNION displays its ACTIVE MEMBER (measured: union_value(name := 'Frank') renders Frank),
    // never the tag and never the canonical form's `union(tag: value)`.
    UnionValue(value~, ..) => value.to_duckdb_string()
    other => other.to_canonical_string()
  }
}

///|
/// Render a DOUBLE exactly as DuckDB does, including inside a list.
///
/// `Double::to_string` is shortest-round-trip but uses different notation thresholds and never
/// writes a trailing `.0`, so `1.0` would print as `1` and `0.00001` as `0.00001` where
/// DuckDB writes `1.0` and `1e-05`. The digits are taken from MoonBit's shortest form and only
/// the notation is recomputed, so no precision is invented or lost. The notation itself is
/// `duckdb_float_text`, shared with the FLOAT renderer.
fn duckdb_double_string(value : Double) -> String {
  if value != value {
    return "nan"
  }
  if value == 0.0 {
    // 0.0 == -0.0; the reciprocal is what distinguishes them. DuckDB prints the sign it stored.
    return if 1.0 / value < 0.0 { "-0.0" } else { "0.0" }
  }
  if value == 1.0 / 0.0 {
    return "inf"
  }
  if value == -1.0 / 0.0 {
    return "-inf"
  }
  duckdb_float_text(value.to_string())
}

///|
/// Render a FLOAT exactly as DuckDB does.
///
/// A FLOAT is not a DOUBLE with a shorter mantissa: DuckDB prints the shortest text that reads
/// back as the SAME 32-bit value, so `0.9::FLOAT` is `0.9` and `123456789::FLOAT` is
/// `123456790.0`, while the same values as DOUBLE print `0.9` and `123456789.0`. The DIGITS come
/// from MoonBit's `Float::to_string` (shortest round-trip for f32); the notation is the same
/// policy the DOUBLE renderer applies, which is why they share `duckdb_float_text`. Measured
/// against 2.0.1 on 0.9, 8, 1e10, 1e-5, 1e16, 3.4e38, 1.5e-45, 1e-4, 1e-6 and 123456789.
fn duckdb_float_string(value : Float) -> String {
  let as_double = Float::to_double(value)
  if as_double != as_double {
    return "nan"
  }
  if as_double == 0.0 {
    return if 1.0 / as_double < 0.0 { "-0.0" } else { "0.0" }
  }
  if as_double == 1.0 / 0.0 {
    return "inf"
  }
  if as_double == -1.0 / 0.0 {
    return "-inf"
  }
  duckdb_float_text(value.to_string())
}

///|
/// DuckDB's floating-point notation policy, applied to MoonBit's shortest-form digits.
///
/// The policy is width-independent, which is why FLOAT and DOUBLE share it: decimal notation
/// for decimal exponents -4 through 15, scientific notation outside that range, a two-or-more
/// digit signed exponent, and always at least one fractional digit in decimal notation.
fn duckdb_float_text(raw : String) -> String {
  let negative = raw.has_prefix("-")
  let body = if negative { raw[1:].to_owned() } else { raw }
  let (mantissa, explicit_exponent) = match body.find("e") {
    Some(index) => {
      let exponent_text = body[index + 1:].to_owned()
      let exponent_negative = exponent_text.has_prefix("-")
      let digits = if exponent_negative || exponent_text.has_prefix("+") {
        exponent_text[1:].to_owned()
      } else {
        exponent_text
      }
      let magnitude = match
        (Some(@str.parse_int64(digits)) catch { _ => None }) {
        Some(parsed) => parsed.to_int()
        None => 0
      }
      (
        body[:index].to_owned(),
        Some(if exponent_negative { -magnitude } else { magnitude }),
      )
    }
    None => (body, None)
  }
  let (integer_part, fraction_part) = match mantissa.find(".") {
    Some(index) =>
      (mantissa[:index].to_owned(), mantissa[index + 1:].to_owned())
    None => (mantissa, "")
  }
  let digits = integer_part + fraction_part
  // The first significant digit fixes the decimal exponent; leading zeros only shift it.
  let mut first = 0
  while first < digits.length() && digits[first] == '0' {
    first = first + 1
  }
  if first == digits.length() {
    return "0.0"
  }
  let mut significant = digits[first:].to_owned()
  // Trailing zeros carry magnitude, not precision, so they are restored by the notation below.
  let mut end = significant.length()
  while end > 1 && significant[end - 1] == '0' {
    end = end - 1
  }
  significant = significant[:end].to_owned()
  let mut exponent = integer_part.length() - 1 - first
  match explicit_exponent {
    Some(value) => exponent = exponent + value
    None => ()
  }
  let mut out = if negative { "-" } else { "" }
  if exponent <= -5 || exponent >= 16 {
    out = out + significant[:1].to_owned()
    let rest = significant[1:].to_owned()
    if rest.length() > 0 {
      out = out + "." + rest
    }
    let magnitude = if exponent < 0 { -exponent } else { exponent }
    let mut exponent_digits = magnitude.to_string()
    while exponent_digits.length() < 2 {
      exponent_digits = "0" + exponent_digits
    }
    out = out + "e" + (if exponent < 0 { "-" } else { "+" }) + exponent_digits
  } else if exponent >= 0 {
    let integer_digits = exponent + 1
    if significant.length() <= integer_digits {
      out = out + significant
      let mut written = significant.length()
      while written < integer_digits {
        out = out + "0"
        written = written + 1
      }
      out = out + ".0"
    } else {
      out = out +
        significant[:integer_digits].to_owned() +
        "." +
        significant[integer_digits:].to_owned()
    }
  } else {
    out = out + "0."
    let mut leading_zeros = -exponent - 1
    while leading_zeros > 0 {
      out = out + "0"
      leading_zeros = leading_zeros - 1
    }
    out = out + significant
  }
  out
}

///|
/// Canonical text for an exact DECIMAL: the unscaled digits with the decimal point
/// inserted at `scale` places from the right.
///
/// The value never passes through Double, so no digit is lost or invented; `2.50` at scale 2
/// and `2.5` at scale 1 render differently because they are different values to the binder.
fn decimal_canonical_string(unscaled : @big.BigInt, scale : Int32) -> String {
  let negative = unscaled.compare_int(0) < 0
  let magnitude = if negative { unscaled.abs() } else { unscaled }
  let digits = magnitude.to_string()
  let scale_int = scale.to_int()
  let mut padded = digits
  while padded.length() < scale_int + 1 {
    padded = "0" + padded
  }
  let cut = padded.length() - scale_int
  let mut body = if negative { "-" } else { "" }
  let mut index = 0
  for ch in padded {
    if index == cut && scale_int > 0 {
      body = body + "."
    }
    body = body + ch.to_string()
    index = index + 1
  }
  body
}

///|
/// Build an exact HUGEINT from its decimal text form.
///
/// Recordings carry exact integers as text because JSON numbers cannot hold 128 bits without
/// loss. Parsing here keeps the conversion in one place and keeps the harness free of BigInt.
pub fn Scalar::hugeint_of_text(text : String) -> Scalar {
  let parsed = match
    (Some(@str.parse_bigint(text, radix=10)) catch { _ => None }) {
    Some(value) => value
    // Recordings are generated from the oracle, so malformed text is a generator bug, not a
    // user error. Aborting is honest; substituting a value would be a silent wrong answer.
    None => abort("recorded HUGEINT is not an integer: " + text)
  }
  HugeInt(parsed)
}

///|
/// Build an exact DECIMAL from its unscaled digits and scale.
pub fn Scalar::decimal_of_text(unscaled : String, scale : Int32) -> Scalar {
  let parsed = match
    (Some(@str.parse_bigint(unscaled, radix=10)) catch { _ => None }) {
    Some(value) => value
    None =>
      abort("recorded DECIMAL unscaled value is not an integer: " + unscaled)
  }
  Decimal(parsed, scale)
}

///|
/// Nest a VARCHAR the way DuckDB renders one inside a LIST or STRUCT.
///
/// Measured against 2.0.1 character by character, not guessed. A string is single-quoted when
/// it is EMPTY, when its FIRST or LAST character is whitespace, when it is the word NULL in any
/// case, or when it contains one of: comma, apostrophe, double quote, brace, bracket, colon,
/// parenthesis, equals sign or backslash. Inside the quotes a backslash and an apostrophe are
/// backslash-escaped. Everything else is written bare, which is why the oracle prints [a b]
/// and [a|b] unquoted but ['a,b'], [''] and ['   a'] quoted. The quoting is what keeps a nested
/// value unambiguous: {'s': 'a,b'} is one field, not a field and then a second element.
///
/// The leading/trailing-space and NULL-word rules are NOT optional decoration: the splitter
/// trims an unquoted element, and a bare NULL element is SQL NULL, so without them a list could
/// not be written back as text and read again. Measured: [' a', 'a ', a, ' ', ''] and
/// [' null', 'null ', 'NULL', 'Null', 'null'].
pub fn nested_string_text(value : String) -> String {
  let mut quote = value.length() == 0
  if !quote {
    let chars : Array[Char] = []
    for ch in value {
      chars.push(ch)
    }
    // The first and last character are checked as WHITESPACE, not as a space: a tab at either
    // end would be trimmed by the splitter just the same.
    if list_text_space(chars[0]) || list_text_space(chars[chars.length() - 1]) {
      quote = true
    } else if list_text_is_null_keyword(value) {
      quote = true
    }
  }
  if !quote {
    for ch in value {
      if ch == ',' ||
        ch == '\'' ||
        ch == '"' ||
        ch == '{' ||
        ch == '}' ||
        ch == '[' ||
        ch == ']' ||
        ch == ':' ||
        ch == '(' ||
        ch == ')' ||
        ch == '=' ||
        ch == '\\' {
        quote = true
      }
    }
  }
  if !quote {
    return value
  }
  let sb = StringBuilder()
  sb.write_char('\'')
  for ch in value {
    if ch == '\'' || ch == '\\' {
      sb.write_char('\\')
    }
    sb.write_char(ch)
  }
  sb.write_char('\'')
  sb.to_string()
}

///|
/// Pair a positional struct row with its field NAMES, taken from the declared type.
///
/// The names come from the column's type, never from the stored row, so a mismatch between the
/// two surfaces as a value under the wrong name -- visible in a rendering -- rather than as a
/// value that silently renames itself to agree. A row shorter than the type answers NULL for
/// the missing field: the constructors prevent that, and answering NULL keeps the renderer total
/// without inventing a value.
pub fn struct_row(
  fields : Array[StructField],
  values : Array[Scalar],
) -> Scalar {
  Scalar::Struct(
    Array::makei(fields.length(), fn(i) {
      (
        fields[i].name,
        if i < values.length() {
          values[i]
        } else {
          Scalar::Null
        },
      )
    }),
  )
}

///|
/// The positional values of a struct scalar, with the field names dropped.
///
/// Used when a value goes back into columnar storage, which keeps one schema per chunk instead
/// of one per row.
pub fn Scalar::struct_values(self : Scalar) -> Array[Scalar] {
  match self {
    // A TUPLE is positional with no names, so its field values are exactly what a positional
    // column payload stores; sharing this accessor is what lets a TUPLE column reuse the STRUCT
    // payload instead of adding a second row-major nested storage class.
    Tuple(values) => values
    Struct(fields) => {
      let values : Array[Scalar] = []
      for field in fields {
        let (_, value) = field
        values.push(value)
      }
      values
    }
    _ => []
  }
}
