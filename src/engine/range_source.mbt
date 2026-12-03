///|
/// A generated `range()` source: the parameters, the row count, and the column name.
///
/// Why a source rather than rows in the AST: a million-row range used to become a million
/// `Literal` nodes at parse time, which is why the parser capped it at 100000 rows. Here the
/// scan generates the rows it is asked for, so a LIMIT or a `count(*)` that never reads the
/// values costs nothing, and the parse-time cap is gone without a larger materialisation.
///
/// The count is part of the data, not of the values, so an empty range still has a schema:
/// `range(0) t(i)` has zero rows and a BIGINT column `i`, and `SELECT i` must bind to it.
pub(all) struct RangeSource {
  start : Int64
  step : Int64
  count : Int32
  /// The output column's name.
  name : String
  /// The function that generated the rows, `range` or `generate_series`.
  ///
  /// Carried because the two sources share one generator and one materialisation bound, and a
  /// refusal that said "range()" for a `generate_series` query would name the wrong construct.
  base : String
}

///|
/// The column name of a range source, following DuckDB 2.0.1: an explicit column alias wins,
/// then the table alias, then `range` itself. Verified against the oracle (`range(3) r` reports
/// `r`). DuckDB also keeps the base name reachable through the table alias; this engine carries
/// one name per column, so that spelling is not available (it is a binder error, not a value).
pub fn range_column_name(
  as_name : String?,
  column_names : Array[String],
) -> String {
  // DuckDB 2.0.1 uses the FIRST column alias and ignores any extras (`range(3) r(i, j)` reports
  // `i` and answers 0,1,2); matching that keeps this a naming rule rather than a new refusal.
  if column_names.length() >= 1 {
    return column_names[0]
  }
  match as_name {
    Some(name) => name
    None => "range"
  }
}

///|
/// The most range rows a plan that MATERIALISES its input may hold.
///
/// `range()` itself does not materialise, so this is not the old parse-time cap: a LIMIT takes
/// a prefix and `count(*)` takes only the count, and both stream any size the row counter can
/// represent. Blocking operators (GROUP BY, ORDER BY, a derived table) still read every row
/// into columns before they run, and this bound is the honest limit of that executor. It is the
/// same 100000 the parse-time cap used, deliberately not raised: a generator makes the rows
/// cheaper, not free, and this project will not trade a wrong refusal for an out-of-memory.
let max_materialised_range_rows : Int32 = 100000

///|
/// Materialise a range source, or refuse by name when the consumer needs more rows than the
/// executor can hold.
pub fn range_relation(source : RangeSource) -> Relation raise EngineError {
  if source.count > max_materialised_range_rows {
    raise EngineError::NotSupported(
      feature=source.base + "() materialisation",
      detail="this plan needs all " +
        source.count.to_string() +
        " rows of " +
        source.base +
        "(), and the executor materialises every row for a blocking operator; at most " +
        max_materialised_range_rows.to_string() +
        " rows are materialised. count(*) and a LIMIT over " +
        source.base +
        "() are generated without materialising and are not limited by this bound",
    )
  }
  // Every generated value lies between start and stop, so it is representable as Int64 even
  // when `i * step` alone would overflow: modular arithmetic gives the exact value of
  // `start + i*step` whenever that value itself fits, which the row count guarantees.
  let values : Array[Scalar] = Array::makei(source.count, fn(i) {
    Scalar::Int(source.start + i.to_int64() * source.step)
  })
  {
    names: [source.name],
    types: [BigInt],
    columns: [column_from_scalars(BigInt, values)],
    row_count: source.count,
  }
}
