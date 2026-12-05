///|
/// Operators added with the parser-grammar work: `||`, the bitwise family, and the LIST
/// containment family. They live in one file so the type rule, the refusal, and the value
/// rule for each operator are next to each other; the evaluator and binder delegate here.

///|
/// Bits in an integer logical type; `0` means the type is not an integer.
fn integer_bit_width(ty : LogicalType) -> Int32 {
  match ty {
    TinyInt => 8
    SmallInt => 16
    Integer => 32
    BigInt => 64
    HugeInt | UHugeInt => 128
    _ => 0
  }
}

///|
/// One, as an exact integer. Building shift ranges from BigInt keeps the boundary checks
/// exact for every width including 128 bits, where Int64 arithmetic would overflow.
fn bigint_one() -> @big.BigInt {
  @big.BigInt::from_int(1)
}

///|
/// The smallest value an integer type can hold.
fn integer_min_value(ty : LogicalType) -> @big.BigInt {
  if ty == UHugeInt {
    @big.BigInt::from_int(0)
  } else {
    bigint_one().shl(integer_bit_width(ty) - 1).neg()
  }
}

///|
/// The largest value an integer type can hold.
fn integer_max_value(ty : LogicalType) -> @big.BigInt {
  if ty == UHugeInt {
    bigint_one().shl(128).sub(bigint_one())
  } else {
    bigint_one().shl(integer_bit_width(ty) - 1).sub(bigint_one())
  }
}

///|
/// An integer scalar as an exact integer. `None` for a non-integer, which the type rule has
/// already refused; the caller turns it into an internal error rather than a wrong value.
fn integer_operand(value : Scalar) -> @big.BigInt? {
  match value {
    Int(v) => Some(@big.BigInt::from_int64(v))
    HugeInt(v) => Some(v)
    UHugeInt(v) => Some(v)
    _ => None
  }
}

///|
/// A scalar of `ty` holding `value`, which the caller has already range-checked.
fn integer_scalar_of(ty : LogicalType, value : @big.BigInt) -> Scalar {
  match ty {
    UHugeInt => UHugeInt(value)
    HugeInt => HugeInt(value)
    _ => Int(value.to_int64())
  }
}

///|
/// Result type of `||`.
///
/// Oracle-checked against 2.0.1: two VARCHARs (or any scalar pair) concatenate as VARCHAR and
/// list-shaped operands concatenate into a LIST of their common element type. An ARRAY
/// (`INTEGER[3]`) is a fixed-size list and concatenates the same way, and its answer is a LIST
/// even when both operands are ARRAYs: measured on 2.0.1, typeof(NULL::INT[3] || NULL::INT[2])
/// and typeof(NULL::INT[3] || [2]) are both INTEGER[]. An UNTYPED NULL beside any operand
/// answers an untyped NULL instead of borrowing the other side's type: measured,
/// typeof(NULL || 'z'), typeof([1] || NULL), typeof(1 || NULL) and typeof('z'::BLOB || NULL) are
/// all NULL, while a TYPED null keeps the other side's type (typeof(NULL::VARCHAR || 'z') is
/// VARCHAR, typeof([1] || NULL::INT[]) is INTEGER[] and typeof(NULL::INT[3] || NULL) is NULL).
/// DuckDB rejects a list-shaped operand against a non-list at BIND time with "Cannot concatenate
/// types X and Y - an explicit cast is required"; the same rejection is raised here, because
/// DuckDB has no query in which that concatenation has a value.
fn concat_result_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  match (left, right) {
    // Before every other rule: an untyped NULL is not a type to borrow from.
    (Null, _) | (_, Null) => LogicalType::Null
    (List(a), List(b)) => List(list_element_type([a, b]))
    // ARRAY || LIST, LIST || ARRAY and ARRAY || ARRAY all answer a LIST whose element type is
    // the two element types unified. A size mismatch is IRRELEVANT here (unlike in a list
    // literal), because the answer is not an ARRAY: only the element types have to unify.
    (Array(a, _), List(b))
    | (List(a), Array(b, _))
    | (Array(a, _), Array(b, _)) => List(list_element_type([a, b]))
    (List(_) | Array(_, _), _) | (_, List(_) | Array(_, _)) =>
      raise EngineError::Binder(
        message="Cannot concatenate types " +
          left.sql_name() +
          " and " +
          right.sql_name() +
          " - an explicit cast is required",
      )
    // BLOB concatenation. Two BLOBs concatenate BYTES and answer a BLOB; a BLOB against a
    // VARCHAR answers a VARCHAR, because DuckDB's implicit BLOB-to-VARCHAR cast wins over
    // concatenating bytes. Both are measured on the pinned lane: `typeof('z'::BLOB || 'z'::BLOB)`
    // is BLOB while `typeof('z'::BLOB || 'z')` is VARCHAR, and an untyped NULL beside a BLOB
    // keeps BLOB (`typeof(NULL::BLOB || NULL::BLOB)` is BLOB). Anything else has no implicit
    // cast to make the pair one type, so it stays refused by name rather than rendered as text.
    (Blob, Blob) => Blob
    (Blob, Varchar) | (Varchar, Blob) => Varchar
    (Blob, _) | (_, Blob) =>
      raise EngineError::NotSupported(
        feature="`||` between BLOB and this type",
        detail="DuckDB concatenates two BLOBs as bytes and widens a BLOB beside VARCHAR to VARCHAR; other pairs have no implicit cast to a common type here",
      )
    _ => Varchar
  }
}

///|
/// Result type of the bitwise operators. Both operands must be integers; an untyped integer
/// literal is coerced to the other operand's type, which is why `typeof(1::TINYINT | 1)` is
/// TINYINT in DuckDB and not INTEGER.
fn bitwise_result_type(
  left : LogicalType,
  right : LogicalType,
  left_is_integer_literal : Bool,
  right_is_integer_literal : Bool,
) -> LogicalType raise EngineError {
  let left_integer = integer_bit_width(left) > 0
  let right_integer = integer_bit_width(right) > 0
  if !(left_integer || left == Null) || !(right_integer || right == Null) {
    raise EngineError::NotSupported(
      feature="bitwise operator over a non-integer",
      detail="operands are " +
        left.sql_name() +
        " and " +
        right.sql_name() +
        "; only integer types have a bitwise representation here",
    )
  }
  // DuckDB's bitwise operators have no UHUGEINT/signed overload: mixing them is a binder
  // error, so a promoted DOUBLE would be a wrong type. Refuse the mixed pair by name.
  if left == UHugeInt || right == UHugeInt {
    if left == UHugeInt && right == UHugeInt {
      return UHugeInt
    }
    if left == Null || right == Null {
      return UHugeInt
    }
    raise EngineError::NotSupported(
      feature="bitwise operator between UHUGEINT and a signed integer",
      detail="DuckDB does not bind this pair, and widening it to DOUBLE would have no bits to operate on",
    )
  }
  if left == Null || left == LogicalType::Null {
    return right
  }
  if right == Null || right == LogicalType::Null {
    return left
  }
  if right_is_integer_literal && !left_is_integer_literal {
    return left
  }
  if left_is_integer_literal && !right_is_integer_literal {
    return right
  }
  promote_numeric(left, right)
}

///|
/// Apply `&` or `|` to two non-NULL scalars of the same integer type.
fn eval_bitwise_scalar(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  match (left, right) {
    (Int(a), Int(b)) => if op == BitAnd { Int(a & b) } else { Int(a | b) }
    (HugeInt(a), HugeInt(b)) =>
      if op == BitAnd {
        HugeInt(a.land(b))
      } else {
        HugeInt(a.lor(b))
      }
    (UHugeInt(a), UHugeInt(b)) =>
      if op == BitAnd {
        UHugeInt(a.land(b))
      } else {
        UHugeInt(a.lor(b))
      }
    _ =>
      raise EngineError::Internal(
        message="bitwise operator reached evaluation without integer operands",
      )
  }
}

///|
/// Apply `~` to one scalar. The complement is taken in the operand's own width: DuckDB's
/// `~0::TINYINT` is -1, not BIGINT's complement. Because the stored value is already
/// sign-extended from that width, the 64-bit complement is the same value; HUGEINT and
/// UHUGEINT are computed exactly with BigInt.
fn eval_bit_not_scalar(value : Scalar) -> Scalar raise EngineError {
  match value {
    Null => Null
    Int(a) => Int(a ^ -1L)
    HugeInt(a) => HugeInt(a.neg().sub(bigint_one()))
    UHugeInt(a) => UHugeInt(integer_max_value(UHugeInt).sub(a))
    _ =>
      raise EngineError::NotSupported(
        feature="bitwise NOT over a non-integer",
        detail="the operand has no bitwise representation here",
      )
  }
}

///|
/// The shift count, or `None` when it does not even fit in 64 bits. A count that large is
/// treated as out of range for a left shift and as "all bits shifted out" for a right
/// shift, which is exactly what DuckDB answers for the corpus's huge-count shifts.
fn shift_count(value : Scalar) -> Int64? {
  match value {
    Int(v) => Some(v)
    HugeInt(v) | UHugeInt(v) =>
      if v.compare_int64(9223372036854775807L) > 0 {
        None
      } else if v.compare_int64(0L) < 0 {
        Some(-1L)
      } else {
        Some(v.to_int64())
      }
    _ => None
  }
}

///|
/// Floor of an exact integer divided by 2^count, which is DuckDB's arithmetic right shift
/// for negative values too (`-27::HUGEINT >> 1` is -14, not -13).
fn floor_shift_right(value : @big.BigInt, count : Int64) -> @big.BigInt {
  let divisor = bigint_one().shl(count.to_int())
  let quotient = value.div(divisor)
  let remainder = value.sub(quotient.mul(divisor))
  if remainder.compare_int(0) < 0 {
    quotient.sub(bigint_one())
  } else {
    quotient
  }
}

///|
/// Apply `<<` or `>>` to two non-NULL scalars, producing `result_type`.
///
/// The rules are the ones the pinned oracle shows: a negative left operand, a negative count,
/// a count at or beyond the operand's width, and an overflowing result are all errors for
/// `<<`; for `>>` a negative or over-wide count answers 0 while a negative operand keeps its
/// sign.
fn eval_shift_scalar(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
  result_type : LogicalType,
) -> Scalar raise EngineError {
  let width = integer_bit_width(result_type)
  let value = match integer_operand(left) {
    Some(v) => v
    None =>
      raise EngineError::Internal(
        message="shift reached evaluation without an integer operand",
      )
  }
  let count = shift_count(right)
  match op {
    ShiftLeft => {
      if value.compare_int(0) < 0 {
        raise EngineError::InvalidInput(
          message="Cannot left-shift negative number " + value.to_string(),
        )
      }
      let shift = match count {
        None => -1L
        Some(c) => c
      }
      if shift < 0L || shift >= width.to_int64() {
        raise EngineError::InvalidInput(
          message="Left-shift value " + shift.to_string() + " is out of range",
        )
      }
      let shifted = value.shl(shift.to_int())
      if shifted.compare(integer_min_value(result_type)) < 0 ||
        shifted.compare(integer_max_value(result_type)) > 0 {
        raise EngineError::InvalidInput(
          message="Overflow in left shift (" +
            value.to_string() +
            " << " +
            shift.to_string() +
            ")",
        )
      }
      integer_scalar_of(result_type, shifted)
    }
    _ => {
      let shift = match count {
        None => -1L
        Some(c) => c
      }
      if shift < 0L || shift >= width.to_int64() {
        integer_scalar_of(result_type, @big.BigInt::from_int(0))
      } else if shift == 0L {
        integer_scalar_of(result_type, value)
      } else {
        integer_scalar_of(result_type, floor_shift_right(value, shift))
      }
    }
  }
}

///|
/// Result type of `@>`, `<@` and `&&`, which are BOOLEAN predicates over two LISTs.
fn list_operator_result_type(
  op : BinaryOp,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  match (left, right) {
    (List(_), List(_)) => Boolean
    (List(_), Null) | (Null, List(_)) => Boolean
    (Null, Null) => Boolean
    // A VARCHAR beside a LIST is the one pair DuckDB resolves: it picks the list overload and
    // then fails to cast the text to the element type, which the oracle reports as a
    // CONVERSION error. Measured on 2.0.1: `SELECT 'hello' && [1,2,3]` is "Conversion Error:
    // Type VARCHAR with value 'hello' can't be cast to the destination type INTEGER[]". The
    // value is not known at bind time, so this message names the types instead.
    (Varchar, List(element)) | (List(element), Varchar) =>
      raise EngineError::Conversion(
        message="Type VARCHAR can't be cast to the destination type " +
          LogicalType::List(element).sql_name(),
      )
    // Every other pair has no overload at all, which DuckDB reports as a binder error. That is
    // a rejection of invalid SQL, not a missing feature: the operators themselves are
    // implemented for LIST operands, so a `statement error` step is a correct rejection here.
    _ =>
      // Measured on 2.0.1: every pair without two LISTs is REJECTED, and DuckDB's own wording
      // is a binder error -- "No function matches the given name and argument types
      // '&&(INTEGER_LITERAL, INTEGER[])'" -- including `1 && 2`. A VARCHAR operand reaches a
      // conversion error instead ("Type VARCHAR with value 'hello' can't be cast to the
      // destination type INTEGER[]"), which is still an error rather than an answer, so the
      // VARCHAR arm above reports that conversion while every other pair reports the binder
      // error below. Both are rejections, not refusals: claiming the feature is missing would
      // turn `select 'hello' && l1` from a correctly rejected statement into a pass for the
      // wrong reason.
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          list_operator_symbol(op) +
          "(" +
          left.sql_name() +
          ", " +
          right.sql_name() +
          ")'",
      )
  }
}

///|
/// The symbol DuckDB prints for a LIST containment operator, used only in the binder error above.
fn list_operator_symbol(op : BinaryOp) -> String {
  match op {
    ListOverlaps => "&&"
    ListContains => "@>"
    ListContainedBy => "<@"
    _ => "?"
  }
}

///|
/// The symbol DuckDB prints for an arithmetic operator, used only in the binder errors that report
/// an operator with no overload. It covers every operator that reaches those errors; the fallback
/// is unreachable because the callers match on the arithmetic operators first.
fn arithmetic_operator_symbol(op : BinaryOp) -> String {
  match op {
    Add => "+"
    Subtract => "-"
    Multiply => "*"
    Divide => "/"
    IntDivide => "//"
    Modulo => "%"
    _ => "?"
  }
}

///|
/// Apply `@>`, `<@` or `&&`. The element rules are `list_has_all`/`list_has_any`'s rules,
/// because DuckDB implements all five through the same template: a NULL element never
/// matches, a NULL list answers NULL, and `list_has_all` ignores NULL required elements.
fn eval_list_operator_scalar(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  match (left, right) {
    (List(a), List(b)) =>
      Bool(
        match op {
          ListContains => list_has_apply(true, a, b)
          ListContainedBy => list_has_apply(true, b, a)
          _ => list_has_apply(false, a, b)
        },
      )
    _ =>
      raise EngineError::Internal(
        message="list containment reached evaluation without two LISTs",
      )
  }
}

///|
/// Apply `||`. Two LISTs concatenate, two BLOBs concatenate their BYTES, and every other pair
/// renders both sides with DuckDB's VARCHAR cast and joins the text.
fn eval_concat_scalar(left : Scalar, right : Scalar) -> Scalar {
  match (left, right) {
    (List(a), List(b)) => {
      let out : Array[Scalar] = []
      for value in a {
        out.push(value)
      }
      for value in b {
        out.push(value)
      }
      List(out)
    }
    // `BLOB || BLOB` is byte concatenation and the result keeps the BLOB type, so it must not
    // go through the text join: that would answer a VARCHAR (or a hex rendering) instead of
    // the bytes DuckDB keeps.
    (Blob(a), Blob(b)) => {
      let out : Array[Byte] = []
      for i = 0; i < a.length(); i = i + 1 {
        out.push(a[i])
      }
      for i = 0; i < b.length(); i = i + 1 {
        out.push(b[i])
      }
      Blob(Bytes::from_array(out))
    }
    _ => String(left.to_duckdb_string() + right.to_duckdb_string())
  }
}

///|
/// `list + list`: DuckDB's list concatenation through the `+` operator. It is the same rule as
/// `||` for two lists, and a NULL side contributes nothing (`[1, 2] + NULL` is `[1, 2]`, which is
/// what `list_concat` answers too). The binder has already refused every other shape, so a
/// non-LIST operand here is an internal error rather than a value.
fn eval_list_plus(left : Scalar, right : Scalar) -> Scalar raise EngineError {
  match (left, right) {
    (List(a), List(b)) => {
      let out : Array[Scalar] = []
      for value in a {
        out.push(value)
      }
      for value in b {
        out.push(value)
      }
      List(out)
    }
    (List(a), Null) => List(a.copy())
    (Null, List(b)) => List(b.copy())
    _ =>
      raise EngineError::Internal(
        message="list concatenation received an operand that is not a list",
      )
  }
}

///|
/// Whether a scalar is a LIST value, for the `+` dispatch above.
fn is_list_value(value : Scalar) -> Bool {
  match value {
    List(_) => true
    _ => false
  }
}
