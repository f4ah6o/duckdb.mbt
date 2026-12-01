///|
/// Whether an expression contains an aggregate call.
pub fn contains_aggregate(expr : Expr) -> Bool {
  match expr {
    Aggregate(..) => true
    Unary(operand~, ..) => contains_aggregate(operand)
    Binary(left~, right~, ..) =>
      contains_aggregate(left) || contains_aggregate(right)
    Cast(expr~, ..) => contains_aggregate(expr)
    IsNull(expr~, ..) => contains_aggregate(expr)
    Literal(..) | Column(..) => false
  }
}

///|
/// A group under construction: its key, a representative row, and its member rows.
priv struct GroupState {
  first_row : Int32
  rows : Array[Int32]
}

///|
/// Evaluate one aggregate over one group.
fn eval_aggregate(
  rel : Relation,
  func : AggFunc,
  arg : Expr?,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let argument = match (func, arg) {
    (AggFunc::Count, None) => None
    (_, None) =>
      raise EngineError::Binder(message="this aggregate requires an argument")
    (_, Some(expr)) => Some(eval_expr(rel, expr))
  }
  match func {
    AggFunc::Count =>
      match argument {
        None => Scalar::Int(rows.length().to_int64())
        Some(column) => {
          let mut count = 0L
          for row in rows {
            if !column.value_at(row).is_null() {
              count = count + 1L
            }
          }
          Scalar::Int(count)
        }
      }
    AggFunc::Sum => {
      let column = argument.unwrap()
      // Integer SUM is exact 128-bit arithmetic and yields HUGEINT, as DuckDB does. The
      // previous version accumulated into a Double and converted back, which both lost
      // precision and reported the wrong result type.
      let mut int_total = @big.BigInt::from_int64(0L)
      let mut float_total = 0.0
      let mut integral = true
      let mut saw_integer = false
      let mut any = false
      for row in rows {
        match column.value_at(row) {
          Int(value) => {
            any = true
            saw_integer = true
            if !integral {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            int_total = int_total.add(@big.BigInt::from_int64(value))
          }
          Double(value) => {
            any = true
            if saw_integer {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            integral = false
            float_total = float_total + value
          }
          Null => ()
          _ =>
            raise EngineError::NotSupported(
              feature="SUM over non-numeric values",
              detail="only integer and double sums are implemented",
            )
        }
      }
      // SUM over no rows, or over only NULLs, is NULL rather than zero.
      if !any {
        Scalar::Null
      } else if integral {
        Scalar::HugeInt(int_total)
      } else {
        Scalar::Double(float_total)
      }
    }
    AggFunc::Avg => {
      let column = argument.unwrap()
      let mut total = 0.0
      let mut count = 0
      for row in rows {
        match numeric_value(column.value_at(row)) {
          Some(value) => {
            total = total + value
            count = count + 1
          }
          None => ()
        }
      }
      if count == 0 {
        Scalar::Null
      } else {
        Scalar::Double(total / count.to_double())
      }
    }
    AggFunc::Min | AggFunc::Max => {
      let column = argument.unwrap()
      let mut best = Scalar::Null
      for row in rows {
        let value = column.value_at(row)
        if value.is_null() {
          continue
        }
        if best.is_null() {
          best = value
        } else {
          let ordering = compare_scalars(value, best) catch {
            _ =>
              raise EngineError::NotSupported(
                feature="MIN/MAX over this type",
                detail="only ordered scalar types are implemented",
              )
          }
          if (func == AggFunc::Min && ordering < 0) ||
            (func == AggFunc::Max && ordering > 0) {
            best = value
          }
        }
      }
      best
    }
  }
}

///|
/// Group rows by the GROUP BY keys. NULL keys group together, as in SQL.
fn build_groups(rel : Relation, keys : Array[Column]) -> Array[GroupState] {
  let groups : Array[GroupState] = []
  // Hash lookup instead of a linear scan: the previous version compared every row against every
  // existing group, which is O(rows x groups) and was the entire cost of GROUP BY.
  let index : Map[String, Int32] = Map([], capacity=64)
  for row = 0; row < rel.row_count; row = row + 1 {
    let combined = if keys.length() == 1 {
      // Single-column keys are the common case and the one the benchmark measures; render the
      // one value directly rather than building an array and joining it.
      keys[0].value_at(row).to_canonical_string()
    } else {
      let parts : Array[String] = []
      for key in keys {
        parts.push(key.value_at(row).to_canonical_string())
      }
      parts.join("|")
    }
    match index.get(combined) {
      Some(found) => groups[found].rows.push(row)
      None => {
        index.set(combined, groups.length())
        groups.push({ first_row: row, rows: [row], })
      }
    }
  }
  groups
}

///|
/// Resolve GROUP BY expressions. P2 restricts them to plain column references.
fn group_key_columns(
  rel : Relation,
  group_by : Array[Expr],
) -> Array[Column] raise EngineError {
  let keys : Array[Column] = []
  let schema : Schema = { names: rel.names, types: rel.types, }
  for expr in group_by {
    match expr {
      // Bound once, so an unknown grouping column is a binder error here rather than during
      // the hash build, and the name is not resolved again for every evaluation.
      Column(..) => keys.push(eval_bound(rel, bind_expr(schema, expr)))
      _ =>
        raise EngineError::NotSupported(
          feature="GROUP BY expression",
          detail="P2 groups by column references only",
        )
    }
  }
  keys
}

///|
/// Execute a grouped or whole-relation aggregation.
///
/// Without GROUP BY there is one implicit group, which on empty input still yields exactly
/// one row: `SELECT count(*)` over nothing is 0 and `SELECT sum(x)` over nothing is NULL.
pub fn execute_aggregate(
  rel : Relation,
  items : Array[SelectItem],
  group_by : Array[Expr],
) -> Relation raise EngineError {
  let keys = group_key_columns(rel, group_by)
  let groups = if keys.length() == 0 {
    let rows : Array[Int32] = []
    for row = 0; row < rel.row_count; row = row + 1 {
      rows.push(row)
    }
    [{ first_row: 0, rows, }]
  } else {
    build_groups(rel, keys)
  }
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let data : Array[Array[Scalar]] = []
  let mut position = 0
  for item in items {
    match item {
      Star =>
        raise EngineError::NotSupported(
          feature="SELECT * with GROUP BY",
          detail="list the grouped columns explicitly in P2",
        )
      Item(expr~, as_name~) => {
        let name = match as_name {
          Some(value) => value
          None => default_output_name(expr, position)
        }
        match expr {
          Aggregate(func~, arg~, distinct~) => {
            if distinct {
              raise EngineError::NotSupported(
                feature="DISTINCT inside an aggregate",
                detail="scheduled with the set-semantics work in P2",
              )
            }
            let values : Array[Scalar] = []
            for group in groups {
              values.push(eval_aggregate(rel, func, arg, group.rows))
            }
            let type_ = match func {
              AggFunc::Count => BigInt
              AggFunc::Avg => Double
              AggFunc::Sum =>
                match arg {
                  Some(inner) =>
                    // Oracle-checked: SUM over an integer column is HUGEINT in DuckDB.
                    match infer_expr_type(rel, inner) {
                      TinyInt | SmallInt | Integer | BigInt | HugeInt => HugeInt
                      other => other
                    }
                  None => BigInt
                }
              _ =>
                match arg {
                  Some(inner) => infer_expr_type(rel, inner)
                  None => BigInt
                }
            }
            names.push(name)
            types.push(type_)
            data.push(values)
          }
          Column(name~, ..) => {
            let mut matched : Column? = None
            for i = 0; i < group_by.length(); i = i + 1 {
              match group_by[i] {
                Column(name=key_name, ..) =>
                  if key_name.to_lower() == name.to_lower() {
                    matched = Some(keys[i])
                  }
                _ => ()
              }
            }
            match matched {
              Some(column) => {
                let values : Array[Scalar] = []
                for group in groups {
                  values.push(column.value_at(group.first_row))
                }
                names.push(name)
                types.push(column.logical_type)
                data.push(values)
              }
              None =>
                raise EngineError::Binder(
                  message="column '" +
                    name +
                    "' must appear in the GROUP BY clause or be used in an aggregate",
                )
            }
          }
          _ =>
            raise EngineError::Binder(
              message="expression must be a grouping key or an aggregate in a grouped query",
            )
        }
      }
    }
    position = position + 1
  }
  // `data` is column-major here: one array per output column, already in group order.
  Relation::from_columns(names, types, data)
}
