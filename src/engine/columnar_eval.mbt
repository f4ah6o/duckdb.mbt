///|
/// Typed binary evaluation for the common numeric shapes.
///
/// Why this exists: the generic path evaluates one row at a time, producing a `Scalar` per cell
/// only to convert it straight back into a column. That boxing is the dominant cost of the
/// engine's hot path, and P0 item 6 requires it to leave.
///
/// The fast path is deliberately narrow: same-width numeric columns and the operators the
/// benchmarks and the corpus actually exercise. Anything else falls back to the boxing path. A
/// fallback that is chosen rather than forgotten is acceptable; a fast path that quietly
/// disagreed would not be, so the corpus runs every case on every target.
fn binary_column_fast(
  op : BinaryOp,
  left : Column,
  right : Column,
  result_type : LogicalType,
) -> Column? raise EngineError {
  // An unsigned width is never computed by the typed integer path: that path returns an INTEGER
  // column with the raw 64-bit result, while UINT8/UINT16/UINT32 arithmetic must be range-checked
  // against its own width and keep its own type. The generic path below owns those rules.
  if is_unsigned_type(left.logical_type) || is_unsigned_type(right.logical_type) {
    return None
  }
  // A TEMPORAL operand shares its storage kind with a plain integer (DATE is an Int32 day count,
  // TIMESTAMP an Int64 microsecond count), so the storage kind alone would route DATE + INTEGER
  // here and add the day field as a raw Int32 -- wrapping instead of reporting the date range
  // error, and returning a DATE column the arithmetic did not produce. Arithmetic on a temporal
  // value belongs to the generic path, which applies each type's own rules. Comparisons are
  // exempt: comparing two values of the same temporal type compares their payloads, which is
  // exactly what the payload means.
  if !is_comparison(op) &&
    (
      is_temporal_type(left.logical_type) ||
      is_temporal_type(right.logical_type)
    ) {
    return None
  }
  match (left.kind, right.kind) {
    (Flat(ColumnData::Int32(a)), Flat(ColumnData::Int32(b))) =>
      if integer_op_supported(op) {
        Some(int32_binary(op, left, right, a, b, result_type))
      } else {
        None
      }
    (Flat(ColumnData::Int64(a)), Flat(ColumnData::Int64(b))) =>
      if integer_op_supported(op) {
        Some(int64_binary(op, left, right, a, b, result_type))
      } else {
        None
      }
    (Flat(ColumnData::Double(a)), Flat(ColumnData::Double(b))) =>
      if float_op_supported(op) {
        Some(double_binary(op, left, right, a, b))
      } else {
        None
      }
    _ => None
  }
}

///|
/// Operators the typed integer path implements. Integer `/` is excluded on purpose: SQL
/// integer division differs from the floating-point operation, so the generic path keeps
/// owning it until it is ported deliberately.
fn integer_op_supported(op : BinaryOp) -> Bool {
  match op {
    Add | Subtract | Multiply | Modulo => true
    Eq | NotEq | Lt | LtEq | Gt | GtEq => true
    _ => false
  }
}

///|
fn float_op_supported(op : BinaryOp) -> Bool {
  match op {
    Add | Subtract | Multiply | Divide => true
    Eq | NotEq | Lt | LtEq | Gt | GtEq => true
    _ => false
  }
}

///|
fn is_comparison(op : BinaryOp) -> Bool {
  match op {
    Eq | NotEq | Lt | LtEq | Gt | GtEq => true
    _ => false
  }
}

///|
/// A row is NULL when either input is NULL.
fn binary_validity(left : Column, right : Column) -> ValidityBitmap {
  let n = if left.row_count() < right.row_count() {
    left.row_count()
  } else {
    right.row_count()
  }
  let validity = ValidityBitmap::new(n, true)
  // Views share a payload-wide validity, so the row index has to carry the offset.
  for i = 0; i < n; i = i + 1 {
    if !left.validity.is_valid(left.offset + i) ||
      !right.validity.is_valid(right.offset + i) {
      validity.set(i, false)
    }
  }
  validity
}

///|
fn int32_compare(op : BinaryOp, a : Int32, b : Int32) -> Bool {
  match op {
    Eq => a == b
    NotEq => a != b
    Lt => a < b
    LtEq => a <= b
    Gt => a > b
    _ => a >= b
  }
}

///|
fn int64_compare(op : BinaryOp, a : Int64, b : Int64) -> Bool {
  match op {
    Eq => a == b
    NotEq => a != b
    Lt => a < b
    LtEq => a <= b
    Gt => a > b
    _ => a >= b
  }
}

///|
fn double_compare(op : BinaryOp, a : Double, b : Double) -> Bool {
  match op {
    Eq => a == b
    NotEq => a != b
    Lt => a < b
    LtEq => a <= b
    Gt => a > b
    _ => a >= b
  }
}

///|
fn int32_binary(
  op : BinaryOp,
  left : Column,
  right : Column,
  a : FixedArray[Int32],
  b : FixedArray[Int32],
  result_type : LogicalType,
) -> Column raise EngineError {
  let n = left.row_count()
  let validity = binary_validity(left, right)
  if is_comparison(op) {
    let data = FixedArray::make(n, false)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      data[i] = int32_compare(op, a[left.offset + i], b[right.offset + i])
    }
    {
      logical_type: Boolean,
      kind: ColumnKind::Flat(ColumnData::Bool(data)),
      validity,
      offset: 0,
      length: n,
    }
  } else {
    let data = FixedArray::make(n, 0)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      // The 32-bit payload is widened to 64 bits for the operation and then checked against the
      // RESULT type's range: DuckDB raises an out-of-range error instead of wrapping
      // (1819832341 - (-2039202523) overflows INTEGER), and that error is what TRY sees as NULL.
      let value = match op {
        Add =>
          checked_add(
            a[left.offset + i].to_int64(),
            b[right.offset + i].to_int64(),
          )
        Subtract =>
          checked_sub(
            a[left.offset + i].to_int64(),
            b[right.offset + i].to_int64(),
          )
        Multiply =>
          checked_mul(
            a[left.offset + i].to_int64(),
            b[right.offset + i].to_int64(),
          )
        Modulo =>
          if b[right.offset + i] == 0 {
            // Oracle-checked: integer modulo by zero is an error in DuckDB 2.x by default, and
            // NULL when the session sets `error_on_division_by_zero=false`.
            if division_by_zero_raises() {
              raise EngineError::InvalidInput(message="division by zero")
            }
            validity.set(i, false)
            0L
          } else if a[left.offset + i].to_int64() == -2147483648L &&
            b[right.offset + i].to_int64() == -1L {
            // INT32_MIN % -1 is 0, but the remainder would use a 32-bit idiv on x86-64 and
            // raise SIGFPE. See the INT64_MIN modulo -1 note in eval.mbt.
            0L
          } else {
            a[left.offset + i].to_int64() % b[right.offset + i].to_int64()
          }
        _ =>
          raise EngineError::NotSupported(
            feature="columnar binary operator",
            detail="the typed fast path covers comparisons, Add, Subtract, Multiply, Modulo and Divide only; the generic path handles the rest",
          )
      }
      data[i] = integer_range_checked(value, result_type).to_int()
    }
    {
      logical_type: result_type,
      kind: ColumnKind::Flat(ColumnData::Int32(data)),
      validity,
      offset: 0,
      length: n,
    }
  }
}

///|
fn int64_binary(
  op : BinaryOp,
  left : Column,
  right : Column,
  a : FixedArray[Int64],
  b : FixedArray[Int64],
  result_type : LogicalType,
) -> Column raise EngineError {
  let n = left.row_count()
  let validity = binary_validity(left, right)
  if is_comparison(op) {
    let data = FixedArray::make(n, false)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      data[i] = int64_compare(op, a[left.offset + i], b[right.offset + i])
    }
    {
      logical_type: Boolean,
      kind: ColumnKind::Flat(ColumnData::Bool(data)),
      validity,
      offset: 0,
      length: n,
    }
  } else {
    let data = FixedArray::make(n, 0L)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      data[i] = match op {
        Add => checked_add(a[left.offset + i], b[right.offset + i])
        Subtract => checked_sub(a[left.offset + i], b[right.offset + i])
        Multiply => checked_mul(a[left.offset + i], b[right.offset + i])
        Modulo =>
          if b[right.offset + i] == 0L {
            if division_by_zero_raises() {
              raise EngineError::InvalidInput(message="division by zero")
            }
            validity.set(i, false)
            0L
          } else if a[left.offset + i] == -9223372036854775808L &&
            b[right.offset + i] == -1L {
            // INT64_MIN % -1 is 0 in DuckDB, but the remainder raises SIGFPE on x86-64. The
            // corpus executes this pair through this columnar path, not only through eval.mbt.
            0L
          } else {
            a[left.offset + i] % b[right.offset + i]
          }
        _ =>
          raise EngineError::NotSupported(
            feature="columnar binary operator",
            detail="the typed fast path covers comparisons, Add, Subtract, Multiply, Modulo and Divide only; the generic path handles the rest",
          )
      }
    }
    {
      logical_type: result_type,
      kind: ColumnKind::Flat(ColumnData::Int64(data)),
      validity,
      offset: 0,
      length: n,
    }
  }
}

///|
fn double_binary(
  op : BinaryOp,
  left : Column,
  right : Column,
  a : FixedArray[Double],
  b : FixedArray[Double],
) -> Column raise EngineError {
  let n = left.row_count()
  let validity = binary_validity(left, right)
  if is_comparison(op) {
    let data = FixedArray::make(n, false)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      data[i] = double_compare(op, a[left.offset + i], b[right.offset + i])
    }
    {
      logical_type: Boolean,
      kind: ColumnKind::Flat(ColumnData::Bool(data)),
      validity,
      offset: 0,
      length: n,
    }
  } else {
    let data = FixedArray::make(n, 0.0)
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      data[i] = match op {
        Add => a[left.offset + i] + b[right.offset + i]
        Subtract => a[left.offset + i] - b[right.offset + i]
        Multiply => a[left.offset + i] * b[right.offset + i]
        // Oracle-checked: floating point division by zero yields infinity under IEEE 754. With
        // `ieee_floating_point_ops=false` it raises instead, and with `integer_division=true`
        // DuckDB routes `/` through the integer division operator, which checks the divisor for
        // every type; either way a session that turned division by zero into NULL answers NULL.
        Divide =>
          if b[right.offset + i] == 0.0 &&
            !floating_zero_divisor_is_ieee(Divide) {
            if division_by_zero_raises() {
              raise EngineError::InvalidInput(message="division by zero")
            }
            validity.set(i, false)
            0.0
          } else {
            a[left.offset + i] / b[right.offset + i]
          }
        _ =>
          raise EngineError::NotSupported(
            feature="columnar binary operator",
            detail="the typed fast path covers comparisons, Add, Subtract, Multiply, Modulo and Divide only; the generic path handles the rest",
          )
      }
    }
    {
      logical_type: Double,
      kind: ColumnKind::Flat(ColumnData::Double(data)),
      validity,
      offset: 0,
      length: n,
    }
  }
}
