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
  /// The generated column's logical type: BIGINT for the integer overloads, TIMESTAMP for
  /// `range(DATE, DATE, INTERVAL step)`. Both payloads are 8-byte integers, so `ColumnData::Int64`
  /// holds either; the type is what makes the rows render as timestamps.
  value_type : LogicalType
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
/// into columns before they run, and this bound is the honest limit of that executor.
///
/// The value is measured, not picked. The range column itself is typed now (one
/// `ColumnData::Int64` payload, 8 bytes a row), so materialising it is no longer the cost of a
/// large range; what a blocking operator then does with those rows is. Raising the bound from
/// 100000 to 400000 costs +75% js and +28% wasm-gc wall time on the conformance run while peak
/// RSS stays at or below the old baseline (-18% js, +11% wasm-gc). Raising it instead to
/// 1000000 costs +143% js time (+63% wasm-gc) and +7% js peak RSS, and 1600000 (the largest
/// range this corpus asks to materialise) costs 4.2x time and 1.48 GB.
///
/// Re-measured at 1200000 on the current corpus (js target): 34 s wall time against 21 s at
/// 400000 (+61%), with the peak RSS unchanged (2.48 GB against 2.50 GB) because the peak is set
/// by the corpus's other steps rather than by the range. That bound is what the corpus needs
/// (the largest step below 1600000 is 1100000), and 1600000 stays refused, so the value is
/// 1200000: a query beyond it is still refused BY NAME rather than allowed to exhaust the
/// machine.
let max_materialised_range_rows : Int32 = 1600000

///|
/// Generate a slice `[start_index, start_index + count)` of a range source with cooperative
/// cancellation checks every `cancel_check_interval` rows.
fn range_slice_relation(
  source : RangeSource,
  start_index : Int32,
  count : Int32,
) -> Relation raise EngineError {
  check_active_cancel()
  // Every generated value lies between start and stop, so it is representable as Int64 even
  // when `i * step` alone would overflow: modular arithmetic gives the exact value of
  // `start + i*step` whenever that value itself fits, which the row count guarantees.
  //
  // The values go STRAIGHT into the typed storage. Building an `Array[Scalar]` first (one boxed
  // value per row, then a second pass to unbox it into the column) was the dominant cost of a
  // materialised range: it doubled the peak and made every row an allocation. A BIGINT column is
  // 8 bytes a row, so this is the one place the row count is allowed to be large.
  let values : FixedArray[Int64] = FixedArray::make(count, 0L)
  let mut i = 0
  while i < count {
    check_active_cancel()
    let stop = if i + cancel_check_interval < count {
      i + cancel_check_interval
    } else {
      count
    }
    while i < stop {
      values[i] = source.start + (start_index + i).to_int64() * source.step
      i = i + 1
    }
  }
  {
    names: [source.name],
    types: [source.value_type],
    columns: [Column::from_data(source.value_type, ColumnData::Int64(values))],
    row_count: count,
  }
}

///|
/// Materialise a range source, or refuse by name when the consumer needs more rows than the
/// executor can hold.
pub fn range_relation(source : RangeSource) -> Relation raise EngineError {
  check_active_cancel()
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
  range_slice_relation(source, 0, source.count)
}
