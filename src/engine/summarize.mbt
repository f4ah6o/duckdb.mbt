///|
/// The column names of DuckDB's SUMMARIZE relation, in order (measured on 2.0.1).
fn summarize_names() -> Array[String] {
  [
    "column_name", "column_type", "min", "max", "approx_unique", "avg", "std", "q25",
    "q50", "q75", "count", "null_percentage",
  ]
}

///|
/// The SUMMARIZE relation's column types (measured on 2.0.1): every statistic that prints a value
/// is VARCHAR, the two counts are BIGINT and `null_percentage` is DECIMAL(9,2).
fn summarize_types() -> Array[LogicalType] {
  let varchar = LogicalType::Varchar
  [
    varchar,
    varchar,
    varchar,
    varchar,
    LogicalType::BigInt,
    varchar,
    varchar,
    varchar,
    varchar,
    varchar,
    LogicalType::BigInt,
    LogicalType::Decimal(9, 2),
  ]
}

///|
/// The aggregate item one SUMMARIZE statistic is computed with.
fn summarize_item(func : AggFunc, name : String) -> SelectItem {
  let aggregate : Expr = Aggregate(
    func~,
    arg=Some(Column(name~, qualifier=None)),
    extra=None,
    distinct=false,
    order_by=[],
    filter=None,
  )
  Item(expr=aggregate, as_name=None)
}

///|
/// A statistic RENDERED as VARCHAR, which is what SUMMARIZE's min/max/avg/std/quantile columns
/// hold.
///
/// The value comes from the engine's own aggregate over a one-column relation, so `avg`, `std`
/// and the quantiles carry the same rules they have when written by hand. A statistic whose
/// aggregate does not exist for the column's type renders NULL, exactly as SUMMARIZE does
/// (measured: `std` is NULL for a TIMESTAMP column, `avg` is NULL for a VARCHAR one and every
/// quantile is NULL for VARCHAR).
fn summarize_rendered(single : Relation, item : SelectItem) -> Scalar {
  let result = execute_aggregate(single, [item], []) catch {
    _ => return Scalar::Null
  }
  let value = result.columns[0].value_at(0)
  if value.is_null() {
    return Scalar::Null
  }
  let rendered = cast_scalar(value, result.types[0], LogicalType::Varchar) catch {
    _ => return Scalar::Null
  }
  rendered
}

///|
/// `100 * nulls / total` as SUMMARIZE's DECIMAL(9,2) percentage.
fn summarize_null_percentage(nulls : Int32, total : Int32) -> Scalar {
  let unscaled = if total == 0 {
    0L
  } else {
    let percent = nulls.to_double() * 100.0 / total.to_double()
    (percent * 100.0 + 0.5).floor().to_int64()
  }
  Scalar::Decimal(@big.BigInt::from_int64(unscaled), 2)
}

///|
/// COUNT(DISTINCT ...) over one column, which is what SUMMARIZE's `approx_unique` holds.
///
/// Computed by sorting the non-NULL values and counting the changes of value, which is exact and
/// needs no hash table. DuckDB answers `approx_count_distinct` here; this engine answers the
/// exact distinct count for that function too (see the aggregate's rule), so the two agree below
/// the sketch's threshold and this column stays the exact quantity above it.
fn summarize_distinct_values(
  column : Column,
  total : Int32,
) -> Int32 raise EngineError {
  let values : Array[Scalar] = []
  for row = 0; row < total; row = row + 1 {
    if column.validity.is_valid(row) {
      let value = column.value_at(row)
      if !value.is_null() {
        values.push(value)
      }
    }
  }
  if values.is_empty() {
    return 0
  }
  scalar_sort(values)
  let mut unique = 1
  for index = 1; index < values.length(); index = index + 1 {
    let ordered = compare_scalars(values[index], values[index - 1]) catch {
      _ => 1
    }
    if ordered != 0 {
      unique = unique + 1
    }
  }
  unique
}

///|
/// The twelve SUMMARIZE cells of ONE input column, in `summarize_names` order.
fn summarize_column(
  input : Relation,
  index : Int32,
) -> Array[Scalar] raise EngineError {
  let name = input.names[index]
  let logical_type = input.types[index]
  let column = input.columns[index]
  let total = input.row_count
  let mut nulls = 0
  for row = 0; row < total; row = row + 1 {
    if !column.validity.is_valid(row) {
      nulls = nulls + 1
    }
  }
  let single : Relation = {
    names: [name],
    types: [logical_type],
    columns: [column],
    row_count: total,
  }
  let unique = summarize_distinct_values(column, total)
  [
    Scalar::String(name),
    Scalar::String(logical_type.sql_name()),
    summarize_rendered(single, summarize_item(AggFunc::Min, name)),
    summarize_rendered(single, summarize_item(AggFunc::Max, name)),
    Scalar::Int(unique.to_int64()),
    summarize_rendered(single, summarize_item(AggFunc::Avg, name)),
    summarize_rendered(single, summarize_item(AggFunc::StddevSamp, name)),
    summarize_rendered(
      single,
      summarize_item(AggFunc::ApproxQuantile(0.25), name),
    ),
    summarize_rendered(
      single,
      summarize_item(AggFunc::ApproxQuantile(0.5), name),
    ),
    summarize_rendered(
      single,
      summarize_item(AggFunc::ApproxQuantile(0.75), name),
    ),
    Scalar::Int(total.to_int64()),
    summarize_null_percentage(nulls, total),
  ]
}

///|
/// DuckDB's SUMMARIZE over a materialised relation: one row per column of its input.
///
/// The relation's shape is the one measured on 2.0.1 (`DESCRIBE (FROM (SUMMARIZE t))`): the
/// twelve columns of `summarize_names`, all nullable. The input is MATERIALISED because the
/// statistics are computed from its values; `SUMMARIZE <table>` parses as
/// `SUMMARIZE (SELECT * FROM <table>)`, so there is one implementation for both spellings.
///
/// KNOWN DIVERGENCE, measured: over a DOUBLE column holding `inf` and `2.0`, DuckDB's q25/q50/q75
/// are 2.0/2.0/2.0 while this engine's `approx_quantile` interpolates the infinity and answers
/// 2.0/inf/inf. The corpus's step that covers that table is `statement ok` (the values are
/// unobserved), and the finite-data rule is the measured `approx_quantile` one; the infinity
/// case would need DuckDB's sketch to be reproduced, which this engine refuses to guess at.
fn summarize_relation(input : Relation) -> Relation raise EngineError {
  let names = summarize_names()
  let types = summarize_types()
  let width = input.names.length()
  let cells : Array[Array[Scalar]] = []
  for slot = 0; slot < 12; slot = slot + 1 {
    cells.push([])
  }
  for index = 0; index < width; index = index + 1 {
    let stats = summarize_column(input, index)
    for slot = 0; slot < 12; slot = slot + 1 {
      cells[slot].push(stats[slot])
    }
  }
  let columns : Array[Column] = []
  for slot = 0; slot < 12; slot = slot + 1 {
    columns.push(column_from_scalars(types[slot], cells[slot]))
  }
  { names, types, columns, row_count: width, }
}
