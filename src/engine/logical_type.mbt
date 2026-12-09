///|
/// One field of a STRUCT: an ordered name plus the field's own type.
///
/// The ORDER is part of the type rather than an implementation detail. DuckDB renders a struct
/// in declaration order, typeof lists the fields in that order, and two structs compare field by
/// field, so a map keyed by name would lose information the type is supposed to carry.
#derive(Eq, Debug)
pub(all) struct StructField {
  name : String
  /// The field's own type, which may itself be a STRUCT or a LIST.
  type_ : LogicalType
}

///|
/// SQL logical types supported by the Pure engine.
///
/// The subset is deliberate: P1 implements what the binder, cast rules, and
/// operators can actually execute. Types that DuckDB has but the engine does not
/// yet handle are absent rather than silently approximated.
#derive(Eq, Debug)
pub(all) enum LogicalType {
  /// SQL BOOLEAN.
  Boolean
  /// SQL TINYINT (8-bit signed).
  TinyInt
  /// SQL UTINYINT (8-bit unsigned, 0..255).
  ///
  /// The unsigned widths are separate logical types rather than a TINYINT with a flag: the
  /// range, the overflow direction and the casts differ, and storing 255 in a TINYINT-typed
  /// column would make every existing TINYINT rule silently wrong. They share physical storage
  /// with the signed type of the same width instead (Int32/Int64/HugeInt payloads), exactly as
  /// UHUGEINT shares HUGEINT's 128-bit payload.
  UTinyInt
  /// SQL SMALLINT (16-bit signed).
  SmallInt
  /// SQL USMALLINT (16-bit unsigned, 0..65535).
  USmallInt
  /// SQL INTEGER (32-bit signed).
  Integer
  /// SQL UINTEGER (32-bit unsigned, 0..4294967295).
  UInteger
  /// SQL BIGINT (64-bit signed).
  BigInt
  /// SQL UBIGINT (64-bit unsigned, 0..2^64-1), stored in the 128-bit payload.
  UBigInt
  /// SQL HUGEINT (128-bit signed).
  HugeInt
  /// SQL UHUGEINT (128-bit unsigned).
  ///
  /// A separate logical type rather than a HUGEINT with a flag: the range, the comparison
  /// order above 2^127-1, the overflow direction and the rendering of the name are all
  /// different, and storing a value above HUGEINT's maximum in a HUGEINT-typed column
  /// would make every existing HUGEINT rule silently wrong.
  UHugeInt
  /// SQL UUID: a 128-bit identifier, stored in the same 128-bit payload as HUGEINT/UHUGEINT.
  ///
  /// A separate logical type rather than a UHUGEINT with a flag: the display form is the
  /// canonical 8-4-4-4-12 text (never the decimal integer), the only accepted casts are the
  /// bit cast to UHUGEINT and the conversion to and from VARCHAR, and every other conversion is
  /// DuckDB's own `Unimplemented type for cast` conversion error. The payload is the NATURAL
  /// unsigned 128-bit value -- the same number `UUID::UHUGEINT` returns -- so the bit cast is
  /// the identity and ordering by the payload is the oracle's ordering.
  Uuid
  /// SQL DECIMAL: an exact fixed-point number with `width` total digits and `scale`
  /// fractional digits, stored as an unscaled integer.
  Decimal(Int32, Int32)
  /// SQL BIGNUM: an arbitrary-precision exact integer (DuckDB's VARINT is the same type).
  ///
  /// Added for literals wider than UHUGEINT's 2^128-1 and for string casts such as
  /// 'text'::BIGNUM. The VALUE is exact in every supported path; arithmetic and narrowing
  /// casts over it are refused by name because they are not implemented yet, never
  /// approximated.
  Bignum
  /// SQL FLOAT (32-bit IEEE-754).
  Float
  /// SQL DOUBLE (64-bit IEEE-754).
  Double
  /// SQL VARCHAR.
  Varchar
  /// SQL BLOB.
  Blob
  /// SQL BIT: a bitstring.
  ///
  /// The PAYLOAD is the bit text (`Varchar` storage), because every operation this engine
  /// implements over BIT is defined on the bit sequence itself: equality is length plus bits,
  /// order is the lexicographic 0<1 order (oracle-checked), and rendering is the same text. The
  /// logical type -- not the storage class -- is what keeps `BIT` from being treated as VARCHAR:
  /// every function and cast is dispatched on the type, and the casts to BLOB/integers parse the
  /// bits instead of reading text. This is stated as a limit: the representation is not a packed
  /// bitmap, so a BIT column costs one string per row.
  Bit
  /// SQL DATE: days since 1970-01-01.
  Date
  /// SQL TIMESTAMP: microseconds since 1970-01-01 00:00:00.
  Timestamp
  /// SQL TIMESTAMP_S: seconds since 1970-01-01 00:00:00, EXACTLY that unit.
  ///
  /// The unit is part of the type, as it is in DuckDB: a TIMESTAMP_S value is stored as a
  /// whole second count, never as microseconds with a zero fraction, so a cast to it rounds
  /// and a cast from it cannot invent sub-second digits. The rendering rules differ per unit
  /// (TIMESTAMP_S never prints a fraction, TIMESTAMP_NS prints up to nine digits), which is
  /// why the unit lives in the type instead of being a formatter flag.
  TimestampS
  /// SQL TIMESTAMP_MS: milliseconds since 1970-01-01 00:00:00.
  TimestampMs
  /// SQL TIMESTAMP_NS: nanoseconds since 1970-01-01 00:00:00.
  TimestampNs
  /// SQL TIMESTAMP WITH TIME ZONE (TIMESTAMPTZ): microseconds since the epoch, UTC.
  ///
  /// The instant is UTC; only the DISPLAY is zoned. This engine's session time zone is fixed
  /// to UTC (see `civil.mbt`), so display applies a +00 offset and `SET TimeZone` is refused
  /// rather than silently ignored.
  TimestampTz
  /// SQL TIMESTAMPTZ_NS: nanoseconds since the epoch, UTC, displayed through the same fixed
  /// UTC session zone.
  TimestampTzNs
  /// SQL TIME: microseconds since midnight, no zone.
  Time
  /// SQL TIME_NS: nanoseconds since midnight, no zone.
  TimeNs
  /// SQL TIME WITH TIME ZONE (TIMETZ): a local time of day plus the UTC offset it was written
  /// with. The offset is part of the VALUE, so two equal clock readings at different offsets
  /// are different values and neither is normalised away.
  TimeTz
  /// SQL INTERVAL: DuckDB's three independent month, day and microsecond fields.
  Interval
  /// SQL LIST: a variable-length sequence whose elements all have type `inner`.
  ///
  /// The element type is carried by the type, never inferred from a value, so an empty list
  /// still has a declared type. Nested lists are lists of lists and need no separate variant.
  List(LogicalType)
  /// SQL ARRAY: a FIXED-SIZE sequence of size elements, all of type inner.
  ///
  /// DuckDB spells it as a suffix -- INTEGER[3], and INTEGER[2][3] for a three-element array of
  /// two-element arrays -- and typeof prints exactly that. The SIZE is part of the type, not of
  /// the value: a cast between arrays of different sizes is a Conversion error, and an ARRAY
  /// column rejects a row of the wrong length. The VALUE is stored as Scalar::List, because the
  /// physical layout and display are a list's; only the type carries the size.
  Array(LogicalType, Int32)
  /// SQL STRUCT: an ordered sequence of named fields, each with its own type.
  ///
  /// Nested structs and lists are spelled by nesting this variant, so there is no separate
  /// nested-type family: STRUCT(a STRUCT(b INTEGER), c INTEGER[]) applies it twice. A row is
  /// positional -- field values in field order -- while the names live here in the type, which
  /// is what keeps one chunk from repeating every field name for every row.
  Struct(Array[StructField])
  /// SQL MAP: DuckDB's ordered sequence of key/value entries, with a declared key type and
  /// value type.
  ///
  /// A map is NOT a list of two-field structs in this engine: `typeof` prints `MAP(K, V)`, the
  /// display form is `{k=v, ...}` (not `[{k: v}]`), a lookup by key is `m[k]` (not an index), and
  /// the key type participates in casts. The entries are stored in INSERTION order because
  /// DuckDB preserves it (measured: `MAP {'b': 2, 'a': 1}` renders `{b=2, a=1}`), and the value
  /// is NULL-able per entry while the key never is.
  Map(LogicalType, LogicalType)
  /// SQL TUPLE: an anonymous, positional sequence of types. It is DuckDB's `ROW(...)` VALUE
  /// type and is NOT a STRUCT: its fields have no names, it spells as TUPLE(INTEGER, INTEGER),
  /// it renders as (1, 2), and a cast to STRUCT(a ..., b ...) is positional. Field extraction by
  /// name from a TUPLE is rejected by DuckDB, so there is no name to carry here.
  Tuple(Array[LogicalType])
  /// SQL VARIANT: DuckDB's dynamically typed value, whose run-time type is part of the VALUE
  /// rather than of this type.
  ///
  /// A VARIANT column holds a `Scalar::Variant`, every field read returns another VARIANT, and
  /// the value crosses the type system the way DuckDB's does: a cast in encodes any value, a cast
  /// out converts the carried value (or renders it for VARCHAR), and two variants compare through
  /// DuckDB's variant order -- a type rank first, the value second. The rules live in
  /// variant_value.mbt; what is NOT modelled is DuckDB's shredded sub-value representation, so a
  /// variant of a LIST/STRUCT does not remember its children's SQL types and the casts that need
  /// them are refused by name.
  Variant
  /// SQL AGGREGATE_STATE: the intermediate state of one aggregate, exported by EXPORT_STATE.
  ///
  /// It carries the aggregate KIND and BOTH types: `arg` is the aggregate's argument type, which
  /// says how the accumulator is stored (a DECIMAL sum keeps the unscaled integer, an INTERVAL
  /// average keeps months/days/micros), and `result` is what `finalize` returns. Both are needed
  /// statically: the result type of `finalize(state)` is decided at bind time from this type.
  ///
  /// Measured on the pinned 2.0.1 oracle: `typeof(sum(x) EXPORT_STATE)` is AGGREGATE_STATE, and
  /// the type is NOT spellable in SQL (`CAST(x AS AGGREGATE_STATE)` is "Type with name
  /// AGGREGATE_STATE does not exist!"). Its value renders as the accumulator (a bare number for a
  /// one-field state, a struct for a multi-field one), never as serialized bytes.
  AggregateState(
    kind~ : AggregateKind,
    arg~ : LogicalType,
    result~ : LogicalType,
  )
  /// SQL ENUM: a user-defined type whose values are drawn from a fixed, ORDERED label list.
  ///
  /// The LABEL ORDER is part of the type, not a rendering detail: DuckDB compares and sorts two
  /// enum values by their label's INDEX, so `ENUM('sad','ok','happy')` orders sad < ok < happy
  /// even though the labels are not in lexical order. Storing the labels as VARCHAR would sort
  /// them wrongly, which is why the type carries the list and the value carries the index.
  Enum(labels~ : Array[String])
  /// SQL GEOMETRY: the spatial extension's WKB value.
  ///
  /// The payload is the WKB bytes, rendered as DuckDB's escaped-byte text (`\x01\x01...`). The
  /// type exists here so a table produced by `test_all_types()` can carry its geometry column;
  /// the spatial functions themselves are not implemented.
  Geometry
  /// SQL UNION: an ordered set of named member types, exactly one of which is active in a value.
  ///
  /// The tag order is part of the type (DuckDB spells it UNION(name VARCHAR, age SMALLINT) in
  /// declaration order) and the VALUE carries the active tag with its member value.
  UnionType(Array[(String, LogicalType)])
  /// The type of the untyped NULL literal.
  Null
  /// A type the binder could not determine yet.
  Unknown
}

///|
/// The canonical SQL name used in plans, errors, and observations.
pub fn LogicalType::sql_name(self : LogicalType) -> String {
  match self {
    Boolean => "BOOLEAN"
    TinyInt => "TINYINT"
    UTinyInt => "UTINYINT"
    SmallInt => "SMALLINT"
    USmallInt => "USMALLINT"
    Integer => "INTEGER"
    UInteger => "UINTEGER"
    BigInt => "BIGINT"
    UBigInt => "UBIGINT"
    HugeInt => "HUGEINT"
    UHugeInt => "UHUGEINT"
    Uuid => "UUID"
    Bignum => "BIGNUM"
    // DuckDB's own name for the type, and the only spelling it accepts in typeof output. Measured:
    // `typeof(sum(x) EXPORT_STATE)` is AGGREGATE_STATE and the name is not a castable type.
    AggregateState(..) => "AGGREGATE_STATE"
    Decimal(width, scale) =>
      "DECIMAL(" + width.to_string() + "," + scale.to_string() + ")"
    Float => "FLOAT"
    Double => "DOUBLE"
    Varchar => "VARCHAR"
    Blob => "BLOB"
    Date => "DATE"
    Timestamp => "TIMESTAMP"
    // The unit-specific names are DuckDB's own `typeof` spellings (oracle-checked against
    // 2.0.1): TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_NS, TIMESTAMPTZ_NS, TIME, TIME_NS, and the
    // two zone-aware canonical names below.
    TimestampS => "TIMESTAMP_S"
    TimestampMs => "TIMESTAMP_MS"
    TimestampNs => "TIMESTAMP_NS"
    TimestampTz => "TIMESTAMP WITH TIME ZONE"
    TimestampTzNs => "TIMESTAMPTZ_NS"
    Time => "TIME"
    TimeNs => "TIME_NS"
    TimeTz => "TIME WITH TIME ZONE"
    Interval => "INTERVAL"
    Bit => "BIT"
    // DuckDB names a list by suffixing its element type: `INTEGER[]`, `DECIMAL(2,1)[]`, and
    // `INTEGER[][]` for a nested list. `typeof` compares against that spelling.
    List(inner) =>
      // DuckDB quotes the untyped NULL element type inside a list: `typeof([])` is `"NULL"[]`,
      // not `NULL[]`. Every other element type is spelled plainly.
      if inner == LogicalType::Null {
        "\"NULL\"[]"
      } else {
        inner.sql_name() + "[]"
      }
    // DuckDB spells a map by naming both of its type arguments: MAP(VARCHAR, INTEGER). A NULL
    // type argument is quoted like every other nested type, which is why each side goes through
    // nested_name rather than sql_name (oracle: typeof(MAP {1: NULL}) is MAP(INTEGER, "NULL")).
    Map(key, value) =>
      "MAP(" + key.nested_name() + ", " + value.nested_name() + ")"
    // DuckDB spells an array with the size as a suffix: INTEGER[3], and INTEGER[2][3] for an
    // array of arrays. The size lives in the type, so it is printed here rather than kept beside
    // the value. Oracle-checked on 2.0.1: typeof(NULL::INT[2][3]) is INTEGER[2][3] and
    // typeof(NULL::INT[][3]) is INTEGER[][3].
    Array(inner, size) => inner.sql_name() + "[" + size.to_string() + "]"
    // DuckDB spells a struct's type by naming every field and its type, in declaration order:
    // STRUCT(i INTEGER, s VARCHAR). A NULL field type is quoted, like a NULL list element,
    // which is why the field type goes through nested_name rather than sql_name.
    Struct(fields) =>
      "STRUCT(" +
      fields
      .map(fn(field) { field.name + " " + field.type_.nested_name() })
      .join(", ") +
      ")"
    // A TUPLE names only its ELEMENT types, positionally: typeof(ROW(1, 2)) is
    // TUPLE(INTEGER, INTEGER). A NULL element type is quoted, exactly as it is inside STRUCT and
    // LIST (oracle: typeof(ROW(NULL, 2)) is TUPLE("NULL", INTEGER)).
    Tuple(types) =>
      "TUPLE(" + types.map(fn(type_) { type_.nested_name() }).join(", ") + ")"
    // DuckDB spells the dynamically typed value's type VARIANT, whatever it holds: typeof of a
    // VARIANT is VARIANT at every level of field extraction.
    Variant => "VARIANT"
    // DuckDB spells an enum with its labels in declaration order, each single-quoted:
    // typeof('sad'::mood) is ENUM('sad', 'ok', 'happy'). The index order is the printed order.
    Enum(labels~) =>
      "ENUM(" +
      labels
      .map(fn(label) { "'" + label.replace_all(old="'", new="''") + "'" })
      .join(", ") +
      ")"
    // DuckDB spells a UNION by naming each member type in declaration order. A tag that is a
    // reserved word is quoted, as it had to be written (measured: typeof(NULL::UNION(name
    // VARCHAR, age SMALLINT)) is UNION("name" VARCHAR, age SMALLINT), while UNION(u INTEGER)
    // keeps u unquoted).
    UnionType(tags) =>
      "UNION(" +
      tags
      .map(fn(entry) {
        let (tag, type_) = entry
        let printed = if tag == "" || is_reserved_word(tag.to_lower()) {
          "\"" + tag.replace_all(old="\"", new="\"\"") + "\""
        } else {
          tag
        }
        printed + " " + type_.nested_name()
      })
      .join(", ") +
      ")"
    Geometry => "GEOMETRY"
    Null => "NULL"
    Unknown => "UNKNOWN"
  }
}

///|
/// The spelling of a type when it appears INSIDE another type.
///
/// DuckDB quotes the untyped-NULL type there: typeof([]) is "NULL"[] and typeof({'a': NULL}) is
/// STRUCT(a "NULL"), while a top-level NULL is spelled NULL. A struct field type is the case
/// this exists for; the LIST arm states the same rule inline, and both must keep agreeing.
pub fn LogicalType::nested_name(self : LogicalType) -> String {
  if self == LogicalType::Null {
    "\"NULL\""
  } else {
    self.sql_name()
  }
}

///|
/// Whether the type belongs to the numeric family, i.e. whether arithmetic and
/// numeric promotion apply.
pub fn LogicalType::is_numeric(self : LogicalType) -> Bool {
  match self {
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
    | Decimal(_, _) => true
    _ => false
  }
}

///|
/// Whether the type holds whole numbers only. Used by the integer-preserving
/// promotion rules and by integer division.
pub fn LogicalType::is_integer(self : LogicalType) -> Bool {
  match self {
    TinyInt
    | UTinyInt
    | SmallInt
    | USmallInt
    | Integer
    | UInteger
    | BigInt
    | UBigInt
    | HugeInt
    | UHugeInt => true
    _ => false
  }
}

///|
/// Numeric promotion rank; `-1` for non-numeric types.
///
/// The ordering encodes DuckDB's widening rule for the supported subset: any
/// integer widens into `BIGINT`, a mix of `BIGINT` with `FLOAT`/`DOUBLE` widens to
/// the floating type, and `FLOAT` widens into `DOUBLE`.
pub fn LogicalType::numeric_rank(self : LogicalType) -> Int32 {
  match self {
    TinyInt => 0
    SmallInt => 1
    Integer => 2
    BigInt => 3
    Float => 4
    Double => 5
    _ => -1
  }
}
