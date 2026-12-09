///|
/// DuckDB's `test_all_types([use_large_bignum := false])`: three rows -- the type's minimum, its
/// maximum and NULL -- for each of the 59 columns DuckDB 2.0.1 exposes.
///
/// Every cell is the pinned oracle's own value: the scalar cells go through the VARCHAR cast
/// (so the engine's pinned parsers produce them, including the infinity sentinels and the BC
/// dates), and the nested columns are built from the same components their display form shows.
/// `use_large_bignum := true` widens the bignum column to DuckDB's 8388607-byte bound, whose
/// values this engine does not construct, so that form is refused by name.
pub fn test_all_types_relation(
  use_large_bignum : Bool,
) -> Relation raise EngineError {
  let large_bignum = test_all_types_large_bignum(use_large_bignum)
  let names : Array[String] = [
    "bool", "tinyint", "smallint", "int", "bigint", "hugeint", "uhugeint", "utinyint",
    "usmallint", "uint", "ubigint", "bignum", "date", "time", "timestamp", "timestamp_s",
    "timestamp_ms", "timestamp_ns", "time_tz", "timestamp_tz", "timestamp_tz_ns",
    "float", "double", "dec_4_1", "dec_9_4", "dec_18_6", "dec38_10", "uuid", "interval",
    "varchar", "blob", "bit", "small_enum", "medium_enum", "large_enum", "int_array",
    "double_array", "date_array", "timestamp_array", "timestamptz_array", "varchar_array",
    "nested_int_array", "struct", "empty_struct", "struct_of_arrays", "array_of_structs",
    "map", "union", "fixed_int_array", "fixed_varchar_array", "fixed_nested_int_array",
    "fixed_nested_varchar_array", "fixed_struct_array", "struct_of_fixed_array",
    "fixed_array_of_int_list", "list_of_fixed_int_array", "time_ns", "geometry",
    "tuple",
  ]
  let types : Array[LogicalType] = [
    Boolean,
    TinyInt,
    SmallInt,
    Integer,
    BigInt,
    HugeInt,
    UHugeInt,
    UTinyInt,
    USmallInt,
    UInteger,
    UBigInt,
    Bignum,
    Date,
    Time,
    Timestamp,
    TimestampS,
    TimestampMs,
    TimestampNs,
    TimeTz,
    TimestampTz,
    TimestampTzNs,
    Float,
    Double,
    Decimal(4, 1),
    Decimal(9, 4),
    Decimal(18, 6),
    Decimal(38, 10),
    Uuid,
    Interval,
    Varchar,
    Blob,
    Bit,
    Enum(labels=test_all_types_small_enum()),
    Enum(labels=test_all_types_medium_enum()),
    Enum(labels=test_all_types_large_enum()),
    List(Integer),
    List(Double),
    List(Date),
    List(Timestamp),
    List(TimestampTz),
    List(Varchar),
    List(List(Integer)),
    Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
    Struct([]),
    Struct([
      { name: "a", type_: List(Integer), },
      { name: "b", type_: List(Varchar), },
    ]),
    List(
      Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
    ),
    Map(Varchar, Varchar),
    UnionType([("name", Varchar), ("age", SmallInt)]),
    Array(Integer, 3),
    Array(Varchar, 3),
    Array(Array(Integer, 3), 3),
    Array(Array(Varchar, 3), 3),
    Array(
      Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
      3,
    ),
    Struct([
      { name: "a", type_: Array(Integer, 3), },
      { name: "b", type_: Array(Varchar, 3), },
    ]),
    Array(List(Integer), 3),
    List(Array(Integer, 3)),
    TimeNs,
    Geometry,
    Tuple([Integer, Varchar]),
  ]
  let columns : Array[Column] = [
    column_from_scalars(Boolean, [
      Scalar::Bool(false),
      Scalar::Bool(true),
      Scalar::Null,
    ]),
    column_from_scalars(TinyInt, [
      test_all_types_text("-128", TinyInt),
      test_all_types_text("127", TinyInt),
      Scalar::Null,
    ]),
    column_from_scalars(SmallInt, [
      test_all_types_text("-32768", SmallInt),
      test_all_types_text("32767", SmallInt),
      Scalar::Null,
    ]),
    column_from_scalars(Integer, [
      test_all_types_text("-2147483648", Integer),
      test_all_types_text("2147483647", Integer),
      Scalar::Null,
    ]),
    column_from_scalars(BigInt, [
      test_all_types_text("-9223372036854775808", BigInt),
      test_all_types_text("9223372036854775807", BigInt),
      Scalar::Null,
    ]),
    column_from_scalars(HugeInt, [
      test_all_types_text("-170141183460469231731687303715884105728", HugeInt),
      test_all_types_text("170141183460469231731687303715884105727", HugeInt),
      Scalar::Null,
    ]),
    column_from_scalars(UHugeInt, [
      test_all_types_text("0", UHugeInt),
      test_all_types_text("340282366920938463463374607431768211455", UHugeInt),
      Scalar::Null,
    ]),
    column_from_scalars(UTinyInt, [
      test_all_types_text("0", UTinyInt),
      test_all_types_text("255", UTinyInt),
      Scalar::Null,
    ]),
    column_from_scalars(USmallInt, [
      test_all_types_text("0", USmallInt),
      test_all_types_text("65535", USmallInt),
      Scalar::Null,
    ]),
    column_from_scalars(UInteger, [
      test_all_types_text("0", UInteger),
      test_all_types_text("4294967295", UInteger),
      Scalar::Null,
    ]),
    column_from_scalars(UBigInt, [
      test_all_types_text("0", UBigInt),
      test_all_types_text("18446744073709551615", UBigInt),
      Scalar::Null,
    ]),
    column_from_scalars(Bignum, [large_bignum.0, large_bignum.1, Scalar::Null]),
    column_from_scalars(Date, [
      test_all_types_text("5877642-06-25 (BC)", Date),
      test_all_types_text("5881580-07-10", Date),
      Scalar::Null,
    ]),
    column_from_scalars(Time, [
      test_all_types_text("00:00:00", Time),
      test_all_types_text("24:00:00", Time),
      Scalar::Null,
    ]),
    column_from_scalars(Timestamp, [
      test_all_types_text("290309-12-22 (BC) 00:00:00", Timestamp),
      test_all_types_text("294247-01-10 04:00:54.775806", Timestamp),
      Scalar::Null,
    ]),
    column_from_scalars(TimestampS, [
      test_all_types_text("290309-12-22 (BC) 00:00:00", TimestampS),
      test_all_types_text("294247-01-10 04:00:54", TimestampS),
      Scalar::Null,
    ]),
    column_from_scalars(TimestampMs, [
      test_all_types_text("290309-12-22 (BC) 00:00:00", TimestampMs),
      test_all_types_text("294247-01-10 04:00:54.775", TimestampMs),
      Scalar::Null,
    ]),
    column_from_scalars(TimestampNs, [
      test_all_types_text("1677-09-22 00:00:00", TimestampNs),
      test_all_types_text("2262-04-11 23:47:16.854775806", TimestampNs),
      Scalar::Null,
    ]),
    column_from_scalars(TimeTz, [
      test_all_types_text("00:00:00+15:59:59", TimeTz),
      test_all_types_text("24:00:00-15:59:59", TimeTz),
      Scalar::Null,
    ]),
    column_from_scalars(TimestampTz, [
      test_all_types_text("290309-12-22 (BC) 00:00:00+00", TimestampTz),
      test_all_types_text("294247-01-10 04:00:54.775806+00", TimestampTz),
      Scalar::Null,
    ]),
    column_from_scalars(TimestampTzNs, [
      test_all_types_text("1677-09-22 00:00:00+00", TimestampTzNs),
      test_all_types_text("2262-04-11 23:47:16.854775806+00", TimestampTzNs),
      Scalar::Null,
    ]),
    column_from_scalars(Float, [
      test_all_types_text("-3.4028234663852886e+38", Float),
      test_all_types_text("3.4028234663852886e+38", Float),
      Scalar::Null,
    ]),
    column_from_scalars(Double, [
      test_all_types_text("-1.7976931348623157e+308", Double),
      test_all_types_text("1.7976931348623157e+308", Double),
      Scalar::Null,
    ]),
    column_from_scalars(Decimal(4, 1), [
      test_all_types_text("-999.9", Decimal(4, 1)),
      test_all_types_text("999.9", Decimal(4, 1)),
      Scalar::Null,
    ]),
    column_from_scalars(Decimal(9, 4), [
      test_all_types_text("-99999.9999", Decimal(9, 4)),
      test_all_types_text("99999.9999", Decimal(9, 4)),
      Scalar::Null,
    ]),
    column_from_scalars(Decimal(18, 6), [
      test_all_types_text("-999999999999.999999", Decimal(18, 6)),
      test_all_types_text("999999999999.999999", Decimal(18, 6)),
      Scalar::Null,
    ]),
    column_from_scalars(Decimal(38, 10), [
      test_all_types_text(
        "-9999999999999999999999999999.9999999999",
        Decimal(38, 10),
      ),
      test_all_types_text(
        "9999999999999999999999999999.9999999999",
        Decimal(38, 10),
      ),
      Scalar::Null,
    ]),
    column_from_scalars(Uuid, [
      test_all_types_text("00000000-0000-0000-0000-000000000000", Uuid),
      test_all_types_text("ffffffff-ffff-ffff-ffff-ffffffffffff", Uuid),
      Scalar::Null,
    ]),
    column_from_scalars(Interval, [
      Scalar::Interval(parse_interval_literal("00:00:00").unwrap()),
      Scalar::Interval(
        parse_interval_literal("83 years 3 months 999 days 00:16:39.999999").unwrap(),
      ),
      Scalar::Null,
    ]),
    column_from_scalars(Varchar, [
      Scalar::String("🦆🦆🦆🦆🦆🦆"),
      Scalar::String("goo\u{0}se"),
      Scalar::Null,
    ]),
    column_from_scalars(Blob, [
      test_all_types_text("thisisalongblob\\x00withnullbytes", Blob),
      test_all_types_text("\\x00\\x00\\x00a", Blob),
      Scalar::Null,
    ]),
    column_from_scalars(Bit, [
      test_all_types_text("0010001001011100010101011010111", Bit),
      test_all_types_text("10101", Bit),
      Scalar::Null,
    ]),
    column_from_scalars(Enum(labels=test_all_types_small_enum()), [
      Scalar::Enum(labels=test_all_types_small_enum(), index=0),
      Scalar::Enum(labels=test_all_types_small_enum(), index=1),
      Scalar::Null,
    ]),
    column_from_scalars(Enum(labels=test_all_types_medium_enum()), [
      Scalar::Enum(labels=test_all_types_medium_enum(), index=0),
      Scalar::Enum(labels=test_all_types_medium_enum(), index=299),
      Scalar::Null,
    ]),
    column_from_scalars(Enum(labels=test_all_types_large_enum()), [
      Scalar::Enum(labels=test_all_types_large_enum(), index=0),
      Scalar::Enum(labels=test_all_types_large_enum(), index=69999),
      Scalar::Null,
    ]),
    column_from_scalars(List(Integer), [
      Scalar::List([]),
      Scalar::List([
        Scalar::Int(42),
        Scalar::Int(999),
        Scalar::Null,
        Scalar::Null,
        Scalar::Int(-42),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(Double), [
      Scalar::List([]),
      Scalar::List([
        test_all_types_text("42", Double),
        test_all_types_text("NaN", Double),
        test_all_types_text("Infinity", Double),
        test_all_types_text("-Infinity", Double),
        Scalar::Null,
        test_all_types_text("-42", Double),
      ]),
      Scalar::Null,
    ]),
    // DuckDB's date_array prints one day BEYOND its own parseable DATE range (the array's max is
    // the int32 day bound), so the two extreme elements are built from the day counts instead of
    // text the parser would (correctly) reject.
    column_from_scalars(List(Date), [
      Scalar::List([]),
      Scalar::List([
        Scalar::Date(0),
        Scalar::Date(2147483647),
        Scalar::Date(-2147483648),
        Scalar::Null,
        test_all_types_text("2022-05-12", Date),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(Timestamp), [
      Scalar::List([]),
      Scalar::List([
        test_all_types_text("1970-01-01 00:00:00", Timestamp),
        test_all_types_text("infinity", Timestamp),
        test_all_types_text("-infinity", Timestamp),
        Scalar::Null,
        test_all_types_text("2022-05-12 16:23:45", Timestamp),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(TimestampTz), [
      Scalar::List([]),
      Scalar::List([
        test_all_types_text("1970-01-01 00:00:00+00", TimestampTz),
        test_all_types_text("infinity", TimestampTz),
        test_all_types_text("-infinity", TimestampTz),
        Scalar::Null,
        test_all_types_text("2022-05-12 23:23:45+00", TimestampTz),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(Varchar), [
      Scalar::List([]),
      Scalar::List([
        Scalar::String("🦆🦆🦆🦆🦆🦆"),
        Scalar::String("goose"),
        Scalar::Null,
        Scalar::String(""),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(List(Integer)), [
      Scalar::List([]),
      Scalar::List([
        Scalar::List([]),
        Scalar::List([
          Scalar::Int(42),
          Scalar::Int(999),
          Scalar::Null,
          Scalar::Null,
          Scalar::Int(-42),
        ]),
        Scalar::Null,
        Scalar::List([]),
        Scalar::List([
          Scalar::Int(42),
          Scalar::Int(999),
          Scalar::Null,
          Scalar::Null,
          Scalar::Int(-42),
        ]),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(
      Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
      [
        Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
        Scalar::Struct([
          ("a", Scalar::Int(42)),
          ("b", Scalar::String("🦆🦆🦆🦆🦆🦆")),
        ]),
        Scalar::Null,
      ],
    ),
    column_from_scalars(Struct([]), [
      Scalar::Struct([]),
      Scalar::Struct([]),
      Scalar::Null,
    ]),
    column_from_scalars(
      Struct([
        { name: "a", type_: List(Integer), },
        { name: "b", type_: List(Varchar), },
      ]),
      [
        Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
        Scalar::Struct([
          (
            "a",
            Scalar::List([
              Scalar::Int(42),
              Scalar::Int(999),
              Scalar::Null,
              Scalar::Null,
              Scalar::Int(-42),
            ]),
          ),
          (
            "b",
            Scalar::List([
              Scalar::String("🦆🦆🦆🦆🦆🦆"),
              Scalar::String("goose"),
              Scalar::Null,
              Scalar::String(""),
            ]),
          ),
        ]),
        Scalar::Null,
      ],
    ),
    column_from_scalars(
      List(
        Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
      ),
      [
        Scalar::List([]),
        Scalar::List([
          Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
          Scalar::Struct([
            ("a", Scalar::Int(42)),
            ("b", Scalar::String("🦆🦆🦆🦆🦆🦆")),
          ]),
          Scalar::Null,
        ]),
        Scalar::Null,
      ],
    ),
    column_from_scalars(Map(Varchar, Varchar), [
      Scalar::Map([]),
      Scalar::Map([
        (Scalar::String("key1"), Scalar::String("🦆🦆🦆🦆🦆🦆")),
        (Scalar::String("key2"), Scalar::String("goose")),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(UnionType([("name", Varchar), ("age", SmallInt)]), [
      Scalar::UnionValue(tag="name", value=Scalar::String("Frank")),
      Scalar::UnionValue(tag="age", value=Scalar::Int(5)),
      Scalar::Null,
    ]),
    column_from_scalars(Array(Integer, 3), [
      Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
      Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
      Scalar::Null,
    ]),
    column_from_scalars(Array(Varchar, 3), [
      Scalar::List([Scalar::String("a"), Scalar::Null, Scalar::String("c")]),
      Scalar::List([
        Scalar::String("d"),
        Scalar::String("e"),
        Scalar::String("f"),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(Array(Array(Integer, 3), 3), [
      Scalar::List([
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
        Scalar::Null,
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
      ]),
      Scalar::List([
        Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
        Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(Array(Array(Varchar, 3), 3), [
      Scalar::List([
        Scalar::List([Scalar::String("a"), Scalar::Null, Scalar::String("c")]),
        Scalar::Null,
        Scalar::List([Scalar::String("a"), Scalar::Null, Scalar::String("c")]),
      ]),
      Scalar::List([
        Scalar::List([
          Scalar::String("d"),
          Scalar::String("e"),
          Scalar::String("f"),
        ]),
        Scalar::List([Scalar::String("a"), Scalar::Null, Scalar::String("c")]),
        Scalar::List([
          Scalar::String("d"),
          Scalar::String("e"),
          Scalar::String("f"),
        ]),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(
      Array(
        Struct([{ name: "a", type_: Integer, }, { name: "b", type_: Varchar, }]),
        3,
      ),
      [
        Scalar::List([
          Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
          Scalar::Struct([
            ("a", Scalar::Int(42)),
            ("b", Scalar::String("🦆🦆🦆🦆🦆🦆")),
          ]),
          Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
        ]),
        Scalar::List([
          Scalar::Struct([
            ("a", Scalar::Int(42)),
            ("b", Scalar::String("🦆🦆🦆🦆🦆🦆")),
          ]),
          Scalar::Struct([("a", Scalar::Null), ("b", Scalar::Null)]),
          Scalar::Struct([
            ("a", Scalar::Int(42)),
            ("b", Scalar::String("🦆🦆🦆🦆🦆🦆")),
          ]),
        ]),
        Scalar::Null,
      ],
    ),
    column_from_scalars(
      Struct([
        { name: "a", type_: Array(Integer, 3), },
        { name: "b", type_: Array(Varchar, 3), },
      ]),
      [
        Scalar::Struct([
          ("a", Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)])),
          (
            "b",
            Scalar::List([
              Scalar::String("a"),
              Scalar::Null,
              Scalar::String("c"),
            ]),
          ),
        ]),
        Scalar::Struct([
          ("a", Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)])),
          (
            "b",
            Scalar::List([
              Scalar::String("d"),
              Scalar::String("e"),
              Scalar::String("f"),
            ]),
          ),
        ]),
        Scalar::Null,
      ],
    ),
    column_from_scalars(Array(List(Integer), 3), [
      Scalar::List([
        Scalar::List([]),
        Scalar::List([
          Scalar::Int(42),
          Scalar::Int(999),
          Scalar::Null,
          Scalar::Null,
          Scalar::Int(-42),
        ]),
        Scalar::List([]),
      ]),
      Scalar::List([
        Scalar::List([
          Scalar::Int(42),
          Scalar::Int(999),
          Scalar::Null,
          Scalar::Null,
          Scalar::Int(-42),
        ]),
        Scalar::List([]),
        Scalar::List([
          Scalar::Int(42),
          Scalar::Int(999),
          Scalar::Null,
          Scalar::Null,
          Scalar::Int(-42),
        ]),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(List(Array(Integer, 3)), [
      Scalar::List([
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
        Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
      ]),
      Scalar::List([
        Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
        Scalar::List([Scalar::Null, Scalar::Int(2), Scalar::Int(3)]),
        Scalar::List([Scalar::Int(4), Scalar::Int(5), Scalar::Int(6)]),
      ]),
      Scalar::Null,
    ]),
    column_from_scalars(TimeNs, [
      test_all_types_text("00:00:00", TimeNs),
      test_all_types_text("24:00:00", TimeNs),
      Scalar::Null,
    ]),
    column_from_scalars(Geometry, [
      Scalar::Blob(
        test_all_types_bytes("0101000000000000000000F87F000000000000F87F"),
      ),
      Scalar::Blob(
        test_all_types_bytes(
          "01070000000D0000000101000000000000000000F03F00000000000000400101000000000000000000F87F000000000000F87F01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F01020000000000000001030000000100000005000000000000000000000000000000000000000000000000000000000000000000F03F000000000000F03F000000000000F03F000000000000F03F0000000000000000000000000000000000000000000000000103000000000000000104000000020000000101000000000000000000144000000000000018400101000000000000000000F87F000000000000F87F01050000000400000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F010200000000000000010200000002000000000000000000004000000000000000400000000000000840000000000000084001020000000000000001050000000000000001060000000400000001030000000100000005000000000000000000000000000000000000000000000000000000000000000000F03F000000000000F03F000000000000F03F000000000000F03F000000000000000000000000000000000000000000000000010300000000000000010300000001000000050000000000000000000000000000000000000000000000000000000000000000000040000000000000004000000000000000400000000000000040000000000000000000000000000000000000000000000000010300000000000000010600000000000000010700000001000000010100000000000000000014400000000000001840010700000000000000",
        ),
      ),
      Scalar::Null,
    ]),
    column_from_scalars(Tuple([Integer, Varchar]), [
      Scalar::Tuple([Scalar::Null, Scalar::Null]),
      Scalar::Tuple([
        Scalar::Int(42),
        Scalar::String("🦆🦆🦆🦆🦆🦆"),
      ]),
      Scalar::Null,
    ]),
  ]
  { names, types, columns, row_count: 3, }
}

///|
/// One cell parsed through the VARCHAR cast: the engine's own parser produces the value,
/// exactly as `CAST(text AS type)` would.
fn test_all_types_text(
  text : String,
  type_ : LogicalType,
) -> Scalar raise EngineError {
  cast_scalar(Scalar::String(text), Varchar, type_)
}

///|
fn test_all_types_small_enum() -> Array[String] {
  ["DUCK_DUCK_ENUM", "GOOSE"]
}

///|
fn test_all_types_medium_enum() -> Array[String] {
  test_all_types_enum_labels(300)
}

///|
fn test_all_types_large_enum() -> Array[String] {
  test_all_types_enum_labels(70000)
}

///|
fn test_all_types_enum_labels(count : Int32) -> Array[String] {
  let labels : Array[String] = []
  for i = 0; i < count; i = i + 1 {
    labels.push("enum_" + i.to_string())
  }
  labels
}

///|
/// The WKB bytes of a GEOMETRY value, from the oracle's hex: the engine's own from_hex parser
/// produces the bytes, so this shares the pinned digit rule instead of restating it.
fn test_all_types_bytes(hex : String) -> Bytes raise EngineError {
  match unhex_value([Scalar::String(hex)], 16) {
    Blob(bytes) => bytes
    _ => Bytes::make(0, b'\x00')
  }
}

///|
/// The BIGNUM cells `test_all_types(use_large_bignum := true)` reports: the type's minimum and
/// maximum, whose magnitude is 8 388 607 data bytes of 0xFF (2^67108856 - 1).
///
/// Measured through the corpus's own steps (test_bignum_sum.test): `min - 1` raises `Underflow in
/// Bignum Operation ... Current bignum has 8388608 bytes.` and `max + 1` the matching Overflow,
/// which pins the magnitude at the byte bound; any smaller magnitude would keep 8 388 607 bytes.
/// `False` reports the ordinary three-row column (the parameter's default spelling).
fn test_all_types_large_bignum(
  use_large_bignum : Bool,
) -> (Scalar, Scalar) raise EngineError {
  if !use_large_bignum {
    return (
      test_all_types_text(
        "-179769313486231570814527423731704356798070567525844996598917476803157260780028538760589558632766878171540458953514382464234321326889464182768467546703537516986049910576551282076245490090389328944075868508455133942304583236903222948165808559332123348274797826204144723168738177180919299881250404026184124858368",
        Bignum,
      ),
      test_all_types_text(
        "179769313486231570814527423731704356798070567525844996598917476803157260780028538760589558632766878171540458953514382464234321326889464182768467546703537516986049910576551282076245490090389328944075868508455133942304583236903222948165808559332123348274797826204144723168738177180919299881250404026184124858368",
        Bignum,
      ),
    )
  }
  let magnitude = @big.BigInt::from_octets(
    Bytes::make(8388607, b'\xFF').exact_view(),
    signum=1,
  )
  (Scalar::Bignum(magnitude.neg()), Scalar::Bignum(magnitude))
}
