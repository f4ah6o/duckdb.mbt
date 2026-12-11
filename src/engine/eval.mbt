///|
/// Result type of a binary operator, rejecting ill-typed operand combinations.

///|
/// Whether `ty` can be implicitly cast to BOOLEAN in logical operators and CASE conditions.
fn can_coerce_to_boolean(ty : LogicalType) -> Bool {
  ty == Boolean ||
  ty == Null ||
  ty == Varchar ||
  ty.is_numeric() ||
  ty == Bignum
}

///|
fn binary_result_type(
  op : BinaryOp,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  // The operators that ARE defined over LISTs: concatenation (`||` and, for two lists, `+`),
  // the three containment predicates, and the six comparisons. Every other operator over a LIST
  // has no overload in DuckDB and is a binder error, not a missing feature.
  match op {
    Concat | ListContains | ListContainedBy | ListOverlaps => ()
    Eq | NotEq | Lt | LtEq | Gt | GtEq => ()
    Add => ()
    _ =>
      match (left, right) {
        (List(_), _) | (_, List(_)) =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              arithmetic_operator_symbol(op) +
              "(" +
              left.sql_name() +
              ", " +
              right.sql_name() +
              ")'",
          )
        _ => ()
      }
  }
  // INTERVAL has ADD, SUBTRACT, MULTIPLY by an integer, DIVIDE by a number and the six
  // comparisons. Its addition and subtraction are FIELDWISE (months, days and microseconds never
  // renormalise into each other), and it combines with DATE, TIMESTAMP, TIME and TIMETZ, each
  // measured on 2.0.1. Every other operator over an interval has no overload here; the ones that
  // are real DuckDB features are refused by name rather than reported as a type error.
  if left == Interval || right == Interval {
    match op {
      Eq | NotEq | Lt | LtEq | Gt | GtEq =>
        return if interval_comparison_operand(left) &&
          interval_comparison_operand(right) {
          Boolean
        } else {
          raise EngineError::Binder(
            message="cannot compare " +
              left.sql_name() +
              " with " +
              right.sql_name(),
          )
        }
      Add | Subtract => return interval_arithmetic_result_type(op, left, right)
      Multiply =>
        // interval * <integer> is fieldwise: the multiplier is cast to INT32 and each field is
        // scaled independently (measured: INTERVAL '1 day 12:00:00' * 2 is 2 days 48:00:00).
        // DuckDB also has interval * DOUBLE, which CARRIES the fraction of a field into the
        // next one; that carrying rule is a different computation, so it stays refused by name
        // rather than approximated with the integer rule.
        return match (left, right) {
          (Interval, other) if other.is_integer() => LogicalType::Interval
          (other, Interval) if other.is_integer() => LogicalType::Interval
          (Interval, Null) | (Null, Interval) => LogicalType::Interval
          _ =>
            raise EngineError::NotSupported(
              feature="INTERVAL multiplication by a non-integer",
              detail="interval * integer multiplies each field independently; DuckDB's interval * DOUBLE carries a field's fraction into the next field, which this engine does not implement",
            )
        }
      Divide =>
        // DuckDB's ONLY division overload over an interval is INTERVAL / DOUBLE: every numeric
        // right operand is cast to DOUBLE and an untyped NULL is that cast's NULL (measured on
        // 2.0.1: INTEGER, BIGINT, HUGEINT, DECIMAL, FLOAT and DOUBLE divisors all answer
        // INTERVAL). INTERVAL / INTERVAL, INTEGER / INTERVAL and INTERVAL / BOOLEAN have no
        // overload and are DuckDB binder errors.
        return match (left, right) {
          (Interval, Null) => LogicalType::Interval
          (Interval, other) if interval_division_divisor(other) =>
            LogicalType::Interval
          (Interval, Varchar) =>
            // DuckDB casts a VARCHAR divisor to DOUBLE, which is why the string literal
            // INTERVAL '1 day' / '2' works there. This engine has no implicit VARCHAR-to-number
            // cast in arithmetic (`7 / '2'` is refused too), so the real feature is refused by
            // name instead of being reported as a DuckDB binder error.
            raise EngineError::NotSupported(
              feature="INTERVAL division by VARCHAR",
              detail="DuckDB casts the VARCHAR divisor to DOUBLE, and this engine does not implicitly cast VARCHAR to a number in arithmetic",
            )
          (_, _) => interval_arithmetic_refusal(left, right)
        }
      IntDivide | Modulo =>
        // Measured on 2.0.1: DuckDB has no INTERVAL overload for these operators, so the pair is
        // a binder error rather than a missing feature.
        return interval_arithmetic_refusal(left, right)
      _ =>
        raise EngineError::NotSupported(
          feature="INTERVAL arithmetic and comparison",
          detail="addition, subtraction, comparison, multiplication and division over intervals are implemented; the remaining operators are not",
        )
    }
  }
  // DATE arithmetic with an INTEGER counts DAYS, and subtracting two DATEs answers the number of
  // days between them. DuckDB's overloads are exact (measured on 2.0.1): only INTEGER qualifies,
  // so DATE + 3::BIGINT and DATE + 3.5 are binder errors, and the pair is commutative only for
  // addition (there is no INTEGER - DATE). A pair outside this set falls through to the ordinary
  // rule, which reports it as the binder error DuckDB reports for the same pair.
  if left == LogicalType::Date || right == LogicalType::Date {
    match (op, left, right) {
      (Add | Subtract, LogicalType::Date, Integer) => return LogicalType::Date
      (Add, Integer, LogicalType::Date) => return LogicalType::Date
      (Subtract, LogicalType::Date, LogicalType::Date) =>
        return LogicalType::BigInt
      (Add, LogicalType::Date, Null) | (Add, Null, LogicalType::Date) =>
        return LogicalType::Date
      (Subtract, LogicalType::Date, Null)
      | (Subtract, Null, LogicalType::Date) => return LogicalType::Date
      _ => ()
    }
  }
  match op {
    And | Or =>
      if can_coerce_to_boolean(left) && can_coerce_to_boolean(right) {
        Boolean
      } else {
        raise EngineError::Binder(
          message="logical operators require BOOLEAN operands, got " +
            left.sql_name() +
            " and " +
            right.sql_name(),
        )
      }
    Eq | NotEq | Lt | LtEq | Gt | GtEq =>
      if left == LogicalType::Variant || right == LogicalType::Variant {
        // A VARIANT compares through DuckDB's variant order (rank first, value second); the
        // binder coerces the other operand to VARIANT, so `1::VARIANT = 1` is a comparison of
        // two variants. comparable() accepts the pair and the evaluator does the rest.
        if comparable(left, right) {
          Boolean
        } else {
          raise EngineError::Binder(
            message="cannot compare " +
              left.sql_name() +
              " with " +
              right.sql_name(),
          )
        }
      } else {
        // LIST comparison is lexicographic with NULL-element-equals-NULL-element semantics,
        // which is measured on 2.0.1 and shared with STRUCT (see compare_scalars). It is exact
        // when the two element types are comparable, which is the same rule the scalar
        // comparators use, so `[1] = [1.0]`, `[1::INTEGER] < [1::BIGINT]` and
        // `[[1],[2]] < [[1],[3]]` all decide without a cast. Two lists whose ELEMENT types are
        // incomparable are refused by name: DuckDB answers `[1] = ['a']` (it compares the
        // rendered lists) and rejects `[1] < ['a']`, so neither operator can be reproduced from
        // one rule here.
        match (left, right) {
          (List(left_inner), List(right_inner)) =>
            if list_elements_comparable(left_inner, right_inner) {
              Boolean
            } else {
              // A VARCHAR element absorbs the other side for EQUALITY only: DuckDB compares
              // the two lists as TEXT (`"="(['a'], [1])` is false, `"="([1], ['1'])` is true,
              // `"="([1], ['01'])` is false), while ORDERING such a pair is its Binder rejection
              // ("Cannot compare values of type INTEGER[] and type VARCHAR[] - an explicit
              // cast is required", measured on 2.0.1). `coerce_pair` performs the cast.
              match list_text_comparison_element(left_inner, right_inner) {
                Some(_) =>
                  match op {
                    Eq | NotEq => Boolean
                    _ =>
                      raise EngineError::Binder(
                        message="Cannot compare values of type " +
                          left.sql_name() +
                          " and type " +
                          right.sql_name() +
                          " - an explicit cast is required",
                      )
                  }
                None =>
                  raise EngineError::NotSupported(
                    feature="comparison over LISTs of different element types",
                    detail="elements are " +
                      left_inner.sql_name() +
                      " and " +
                      right_inner.sql_name() +
                      "; DuckDB orders same-family elements and, for equality only, compares the rendered lists, which is not implemented",
                  )
              }
            }
          (List(_), Null) | (Null, List(_)) =>
            // An untyped NULL beside a LIST is SQL's ordinary NULL comparison: DuckDB answers
            // NULL for both `NULL < [1]` and `[1] = NULL`, and the operand is never cast. The
            // refusal below is about a CONCRETE non-list operand, which DuckDB rejects.
            Boolean
          // An ARRAY beside a LIST compares after coerce_pair casts the ARRAY to the LIST type;
          // the only question left is whether the ELEMENT types compare exactly.
          (Array(left_inner, _), List(right_inner))
          | (List(left_inner), Array(right_inner, _)) =>
            if comparable(left_inner, right_inner) {
              Boolean
            } else {
              raise EngineError::Binder(
                message="cannot compare " +
                  left.sql_name() +
                  " with " +
                  right.sql_name(),
              )
            }
          (List(_), _) | (_, List(_)) =>
            // DuckDB tries to cast the other operand to a LIST and fails ("Unimplemented type
            // for cast (INTEGER -> INTEGER[])"), so the statement is invalid rather than
            // unimplemented.
            raise EngineError::Binder(
              message="cannot compare " +
                left.sql_name() +
                " with " +
                right.sql_name(),
            )
          // A BIGNUM beside a VARCHAR compares after coerce_pair casts the VARCHAR to BIGNUM
          // (measured: '1' = 1::BIGNUM is true, 'abc' = 1::BIGNUM is the cast's conversion
          // error).
          (Bignum, Varchar) | (Varchar, Bignum) => Boolean
          _ =>
            if comparable(left, right) {
              Boolean
            } else {
              raise EngineError::Binder(
                message="cannot compare " +
                  left.sql_name() +
                  " with " +
                  right.sql_name(),
              )
            }
        }
      }
    Add | Subtract | Multiply | Divide | IntDivide | Modulo => {
      // DuckDB defines exactly one arithmetic operator over two LISTs: `+` is list
      // concatenation, with the same rules (and the same element-type rule) as `||`. Every
      // other arithmetic operator over a LIST has no overload at all ("No function matches the
      // given name and argument types '-(INTEGER[], INTEGER[])'"), so it is a binder error, not
      // a missing feature.
      match (left, right) {
        (List(_), List(_)) | (List(_), Null) | (Null, List(_)) =>
          if op == Add {
            return concat_result_type(left, right)
          } else {
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                arithmetic_operator_symbol(op) +
                "(" +
                left.sql_name() +
                ", " +
                right.sql_name() +
                ")'",
            )
          }
        (List(_), _) | (_, List(_)) =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              arithmetic_operator_symbol(op) +
              "(" +
              left.sql_name() +
              ", " +
              right.sql_name() +
              ")'",
          )
        _ => ()
      }
      // DuckDB implements arithmetic over VARIANT by resolving the run-time numeric type
      // (measured: 1::VARIANT + 1 is 2). That resolution is not this engine's numeric promotion,
      // so the operator is refused by name instead of inventing a result type.
      if left == LogicalType::Variant || right == LogicalType::Variant {
        raise EngineError::NotSupported(
          feature="arithmetic over VARIANT",
          detail="DuckDB resolves a variant's run-time numeric type for +, -, *, /, // and %; this engine does not, so the operator is refused rather than given a guessed type",
        )
      }
      // BIGNUM is exact, and DuckDB has its own result-type rule for it (measured on 2.0.1):
      // `+` and `-` stay BIGNUM beside a BIGNUM, any integer or an untyped NULL, while every
      // other operator -- `*`, `/`, `//` and `%` -- resolves the pair to DOUBLE even when both
      // operands are BIGNUM, so DuckDB evaluates those in floating point. The rule lives in
      // bignum_arithmetic_type; the exact `+`/`-` values are computed in eval_arith_scalar.
      if left == Bignum || right == Bignum {
        return bignum_arithmetic_type(
          op,
          if left == Bignum {
            right
          } else {
            left
          },
        )
      }
      // An untyped NULL beside an INTEGER takes the integer's type: oracle-checked against
      // 2.0.1, typeof(NULL + 1) is INTEGER, typeof(NULL + 1::BIGINT) is BIGINT, and
      // typeof(NULL + NULL) is BIGINT. Only the TYPE was missing here: eval_binary_scalar
      // already answers NULL for any NULL operand, so the binder used to reject the legal query
      // before evaluation. A NULL beside a floating or DECIMAL operand is a different rule --
      // DuckDB types typeof(NULL + 1.5) as NULL, not as DECIMAL -- so it is refused by name
      // instead of being given a plausible type this engine cannot justify.
      if left == Null || right == Null {
        if left == Null && right == Null {
          // Measured on 2.0.1: typeof(NULL/NULL) is BIGINT under `integer_division` and
          // DOUBLE without it, because `/` became the integer division operator.
          return if op == Divide && !integer_division_enabled() {
            Double
          } else {
            BigInt
          }
        }
        let other = if left == Null { right } else { left }
        if other.is_integer() {
          return if op == Divide && !integer_division_enabled() {
            Double
          } else {
            other
          }
        }
        raise EngineError::NotSupported(
          feature="arithmetic with an untyped NULL",
          detail="an integer beside an untyped NULL is implemented; DuckDB's type rule for a NULL beside a " +
            other.sql_name() +
            " operand is not",
        )
      }
      if left.is_numeric() && right.is_numeric() {
        // A DECIMAL operand with a non-floating partner fixes the result type by DuckDB's
        // width/scale rules, and the exact value arithmetic lives in eval_arith_decimal.
        // Deciding the TYPE here is what makes `typeof(decimal_expr)` agree with DuckDB, because
        // the binder folds typeof from the type it just computed.
        if (left is Decimal(_, _) || right is Decimal(_, _)) &&
          !left.is_floating() &&
          !right.is_floating() {
          match op {
            Add | Subtract | Multiply | Modulo =>
              return decimal_arithmetic_type(op, left, right)
            _ => ()
          }
        }
        // `/` is floating point division by default. With `integer_division` on, DuckDB makes
        // it the INTEGER division operator for two integer operands only: measured on 2.0.1,
        // `7/2` is 3 INTEGER while `7/2.0`, `7.0/2` and `DECIMAL/INTEGER` stay DOUBLE and 3.5.
        // The type is what tells the evaluator which of the two it is, so it is decided here.
        if op == Divide {
          if integer_division_enabled() &&
            left.is_integer() &&
            right.is_integer() {
            promote_numeric(left, right)
          } else if left == Float && right == Float {
            Float
          } else {
            Double
          }
        } else if op == IntDivide {
          // `//` is DuckDB's integer division, and it is DEFINED for every numeric pair: with a
          // non-integer operand its VALUE is ordinary division, but a zero divisor still raises
          // "Division by zero" for every type. The result type follows `/`'s measured rule:
          // DOUBLE if a DOUBLE is involved, else FLOAT if a FLOAT is involved, else DOUBLE for a
          // DECIMAL pair (measured on 2.0.1: 7.5//2 is 3.75 DOUBLE, 7.5::FLOAT//2 is FLOAT,
          // 7::DECIMAL(4,1)//2 is 3.5 DOUBLE, and DECIMAL//FLOAT is FLOAT). The evaluator then
          // takes the floating path, where `IntDivide` divides and checks the divisor.
          if left.is_integer() && right.is_integer() {
            promote_numeric(left, right)
          } else if left == Double || right == Double {
            Double
          } else if left == Float || right == Float {
            Float
          } else {
            Double
          }
        } else {
          promote_numeric(left, right)
        }
      } else {
        raise EngineError::Binder(
          message="arithmetic requires numeric operands, got " +
            left.sql_name() +
            " and " +
            right.sql_name(),
        )
      }
    }
    Concat => concat_result_type(left, right)
    BitAnd | BitOr =>
      // The literal-aware rule is applied by `binary_result_type_with_literals`, which every
      // caller in this engine uses; the plain entry point can only promote.
      bitwise_result_type(left, right, false, false)
    ShiftLeft | ShiftRight => bitwise_result_type(left, right, false, false)
    ListContains | ListContainedBy | ListOverlaps =>
      list_operator_result_type(op, left, right)
  }
}

///|
/// Result type of an arithmetic operator with one BIGNUM operand.
///
/// DuckDB 2.0.1 has no generic "BIGNUM is numeric" promotion; each operator binds its own
/// overload, and the measured rule is:
///
/// * `+` and `-` stay exact: beside a BIGNUM, any integer type or an untyped NULL they resolve
///   to BIGNUM, so the value is a BigInt addition/subtraction with no rounding;
/// * `*`, `/`, `//` and `%` resolve to DOUBLE even when BOTH operands are BIGNUM
///   (`typeof(2::BIGNUM * 3::BIGNUM)` is DOUBLE), so DuckDB evaluates them after a BIGNUM to
///   DOUBLE conversion;
/// * beside a DOUBLE or DECIMAL operand, `+` and `-` also resolve to DOUBLE (the BIGNUM is
///   converted to DOUBLE), never to the DECIMAL type;
/// * a FLOAT operand on `+`/`-` resolves to BIGNUM, because DuckDB 2.0.1 has a BIGNUM/FLOAT
///   overload that implicitly casts the FLOAT to BIGNUM. The FLOAT is therefore rounded to the
///   integer half to even first: `1::BIGNUM + 1.5::FLOAT` is 3 and `2::BIGNUM + 2.5::FLOAT` is
///   4 (oracle-checked), and a non-finite FLOAT raises the CAST's Conversion error.
fn bignum_arithmetic_type(
  op : BinaryOp,
  other : LogicalType,
) -> LogicalType raise EngineError {
  let numeric_other = other == Bignum ||
    other.is_integer() ||
    other == Null ||
    other == Float ||
    other == Double ||
    other is Decimal(_, _)
  if !numeric_other {
    raise EngineError::Binder(
      message="arithmetic requires numeric operands, got BIGNUM and " +
        other.sql_name(),
    )
  }
  match op {
    Add | Subtract =>
      if other == Bignum ||
        other.is_integer() ||
        other == Null ||
        other == Float {
        Bignum
      } else {
        // DOUBLE or DECIMAL: the BIGNUM side is converted to DOUBLE and the value follows the
        // ordinary floating path.
        Double
      }
    Multiply | Divide | IntDivide | Modulo => Double
    _ =>
      raise EngineError::Internal(
        message="a non-arithmetic operator reached the BIGNUM type rule",
      )
  }
}

///|
/// Whether a type can be the non-INTERVAL side of an INTERVAL comparison. A VARCHAR is cast to
/// INTERVAL first (DuckDB: `INTERVAL '1 day' = '1 day'` is true), and NULL is the ordinary
/// three-valued comparison.
fn interval_comparison_operand(type_ : LogicalType) -> Bool {
  match type_ {
    Interval | Varchar | Null | Unknown => true
    _ => false
  }
}

///|
/// Whether a type can be the divisor of `INTERVAL / x`.
///
/// DuckDB's only overload is `INTERVAL / DOUBLE`, and its binder casts every numeric operand to
/// DOUBLE (measured on 2.0.1). BOOLEAN and INTERVAL are not numeric and have no overload;
/// VARCHAR is handled separately because a string LITERAL is castable there.
fn interval_division_divisor(type_ : LogicalType) -> Bool {
  match type_ {
    Bignum => true
    _ => type_.is_numeric()
  }
}

///|
/// Result type of INTERVAL addition and subtraction, for the operand types DuckDB accepts.
///
/// `DATE` becomes `TIMESTAMP` (oracle: typeof(DATE '2024-01-01' + INTERVAL 1 DAY) is TIMESTAMP),
/// while `TIME` and `TIMETZ` keep their type. Only ADD is commutative: `INTERVAL - DATE` is not a
/// DuckDB operator and stays a binder error.
fn interval_arithmetic_result_type(
  op : BinaryOp,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  let commutes = op == Add
  match (left, right) {
    (Interval, Interval) => Interval
    (Date, Interval) => Timestamp
    (Timestamp, Interval) => Timestamp
    (Time, Interval) => Time
    (TimeTz, Interval) => TimeTz
    (Interval, Date) =>
      if commutes {
        Timestamp
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (Interval, Timestamp) =>
      if commutes {
        Timestamp
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (Interval, Time) =>
      if commutes {
        Time
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (Interval, TimeTz) =>
      if commutes {
        TimeTz
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (other, Interval) =>
      // Other unit-specific temporal types (TIMESTAMP_S/MS/NS, TIMESTAMPTZ) DO support this
      // operator in DuckDB, so a date-shaped refusal would be wrong; the missing feature is named.
      if is_temporal_type(other) {
        raise EngineError::NotSupported(
          feature="INTERVAL arithmetic with " + other.sql_name(),
          detail="only DATE, TIMESTAMP, TIME and TIMETZ are implemented for interval arithmetic",
        )
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (Interval, other) =>
      if is_temporal_type(other) {
        raise EngineError::NotSupported(
          feature="INTERVAL arithmetic with " + other.sql_name(),
          detail="only DATE, TIMESTAMP, TIME and TIMETZ are implemented for interval arithmetic",
        )
      } else {
        interval_arithmetic_refusal(left, right)
      }
    (_, _) => interval_arithmetic_refusal(left, right)
  }
}

///|
/// The refusal for a pair DuckDB itself rejects with a binder error.
fn interval_arithmetic_refusal(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  raise EngineError::Binder(
    message="No function matches the given name and argument types '(" +
      left.sql_name() +
      ", " +
      right.sql_name() +
      ")'",
  )
}

///|
/// Result type of a binary operator, with the operand EXPRESSIONS available.
///
/// It exists for one rule: DuckDB binds an untyped integer literal beside an UHUGEINT as
/// UHUGEINT, so `'340...'::UHUGEINT + 1` stays exact, while a TYPED signed operand widens the
/// pair to DOUBLE (`typeof(1::INTEGER + 1::UHUGEINT)` is DOUBLE). Deciding that from types alone
/// is impossible -- INTEGER and an integer literal share a type -- so the literals are inspected
/// before the ordinary promotion rule runs.
fn binary_result_type_exprs(
  op : BinaryOp,
  left : Expr,
  left_type : LogicalType,
  right : Expr,
  right_type : LogicalType,
) -> LogicalType raise EngineError {
  binary_result_type_with_literals(
    op,
    left_type,
    integer_literal_is_unsigned(left),
    integer_literal_is_integer(left),
    right_type,
    integer_literal_is_unsigned(right),
    integer_literal_is_integer(right),
  )
}

///|
/// The binary result type, with only the operand LITERALNESS known.
///
/// The binder has bound expressions rather than expressions, so the literal flag is passed in
/// instead of re-deriving it from an Expr; both callers share the one rule.
fn binary_result_type_with_literals(
  op : BinaryOp,
  left_type : LogicalType,
  left_is_unsigned_literal : Bool,
  left_is_integer_literal : Bool,
  right_type : LogicalType,
  right_is_unsigned_literal : Bool,
  right_is_integer_literal : Bool,
) -> LogicalType raise EngineError {
  // The bitwise operators and shifts follow a different rule from arithmetic: an untyped
  // integer literal is bound as the OTHER operand's integer type (DuckDB keeps
  // `typeof(1::TINYINT | 1)` as TINYINT), so the literal flags are the ones that decide.
  match op {
    BitAnd | BitOr | ShiftLeft | ShiftRight =>
      return bitwise_result_type(
        left_type, right_type, left_is_integer_literal, right_is_integer_literal,
      )
    _ => ()
  }
  let arithmetic = match op {
    Add | Subtract | Multiply | Divide | IntDivide | Modulo => true
    _ => false
  }
  if arithmetic && left_type == UHugeInt && right_is_unsigned_literal {
    return UHugeInt
  }
  if arithmetic && right_type == UHugeInt && left_is_unsigned_literal {
    return UHugeInt
  }
  binary_result_type(op, left_type, right_type)
}

///|
/// Whether this expression is an untyped, non-negative integer literal.
///
/// Only a literal node qualifies: `-1` parses as a negation of a literal, and a column or a
/// computed value of the same type must keep its DOUBLE promotion.
fn integer_literal_is_unsigned(expr : Expr) -> Bool {
  match expr {
    Literal(value~, logical_type~) =>
      match (value, logical_type) {
        (Int(v), TinyInt | SmallInt | Integer | BigInt) => v >= 0L
        (UHugeInt(_), _) => true
        _ => false
      }
    _ => false
  }
}

///|
/// Whether this expression is an integer LITERAL of any sign. The bitwise rule binds such a
/// literal as the other operand's integer type, which is why `1::TINYINT | 1` stays TINYINT.
fn integer_literal_is_integer(expr : Expr) -> Bool {
  match expr {
    Literal(value~, ..) =>
      match value {
        Int(_) => true
        HugeInt(_) => true
        UHugeInt(_) => true
        _ => false
      }
    _ => false
  }
}

///|
/// The STRUCT type two structs of DIFFERENT shape are compared AS: the union of their fields, by
/// NAME, with the left operand's fields first.
///
/// DuckDB compares two structs by casting both to a common struct type (measured on 2.0.1): a
/// field only one side has becomes NULL on the other, a field pair keeps its type when the two
/// agree, and the compared order is the LEFT operand's field order followed by the names only the
/// right operand has. That order is observable -- `{a:0,b:9} < {b:5,a:1}` is true because `a` is
/// the first compared field, and it would be false under the right operand's order.
///
/// `None` means the pair has no common type this engine can name. A field pair with DIFFERENT
/// types is such a pair: DuckDB widens those (numeric promotion, VARCHAR absorption), and each of
/// those widening rules would need its own measurement before it could be asserted, so the pair
/// keeps its named refusal instead.
fn struct_comparison_union(
  left : Array[StructField],
  right : Array[StructField],
) -> LogicalType? {
  let fields : Array[StructField] = []
  for field in left {
    let partner = find_struct_field(right, field.name)
    let type_ = match partner {
      // A name-matched pair of the SAME type needs no cast, so the field keeps its type. (The
      // common-type rule below answers `None` for an equal pair: no cast means no new type.)
      Some(other) =>
        if field.type_ == other.type_ {
          field.type_
        } else {
          match comparison_common_type(field.type_, other.type_) {
            Some(common) => common
            None => return None
          }
        }
      None => field.type_
    }
    fields.push({ name: field.name, type_, })
  }
  for field in right {
    match find_struct_field(left, field.name) {
      Some(_) => ()
      None => fields.push(field)
    }
  }
  Some(LogicalType::Struct(fields))
}

///|
/// One struct field by name, matched case-insensitively like DuckDB's by-name field pairing.
fn find_struct_field(
  fields : Array[StructField],
  name : String,
) -> StructField? {
  let lower = name.to_lower()
  for field in fields {
    if field.name.to_lower() == lower {
      return Some(field)
    }
  }
  None
}

///|
/// Whether a type has a defined rendering as VARCHAR, and therefore participates in DuckDB's
/// VARCHAR-absorbs-the-other-side rule for LISTs of different element types.
///
/// The nested types are excluded on purpose: DuckDB renders a struct or a list to text as well,
/// but neither rule has been measured here, so a nested element beside a VARCHAR keeps the named
/// refusal instead of a guessed text comparison.
fn text_renders(value_type : LogicalType) -> Bool {
  match value_type {
    Varchar
    | Boolean
    | TinyInt
    | SmallInt
    | Integer
    | BigInt
    | UTinyInt
    | USmallInt
    | UInteger
    | UBigInt
    | HugeInt
    | UHugeInt
    | Bignum
    | Float
    | Double
    | Decimal(_, _)
    | Date
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs
    | TimeTz
    | Interval
    | Uuid
    | Blob
    | Bit
    | Enum(_)
    | Null => true
    _ => false
  }
}

///|
/// The type two LISTs with DIFFERENT element types are compared AS under EQUALITY, following
/// DuckDB's rule that a VARCHAR element absorbs the other side.
///
/// Measured on 2.0.1: `"="(['a'], [1])` is false (the lists compare as TEXT, so 'a' is not '1'),
/// `"="([1], ['1'])` is true, and `"="([1], ['01'])` is false -- a numeric comparison would have
/// answered that last one true. ORDERING such a pair is a Binder error in DuckDB ("Cannot compare
/// values of type INTEGER[] and type VARCHAR[] - an explicit cast is required"), which is why this
/// rule is consulted for equality only.
fn list_text_comparison_element(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  if left == Varchar && text_renders(right) {
    Some(Varchar)
  } else if right == Varchar && text_renders(left) {
    Some(Varchar)
  } else {
    None
  }
}

///|
/// The type two operands of a comparison are coerced to when their written types differ, or
/// `None` when this engine has no rule for the pair.
///
/// This is the one place the comparison's coercion is decided, so the infix operator
/// (`coerce_pair`), the quoted-function spelling (`"="(a, b)`, which evaluates VALUES and has no
/// bound expressions to cast) and a LIST's element rule cannot disagree about what a pair means.
///
/// The rules, each measured on 2.0.1:
/// - two STRUCTs of different shape cast to the union of their fields (see
///   `struct_comparison_union`);
/// - two temporal types cast to the FINER resolution (see `temporal_comparison_type`);
/// - two LISTs whose element types differ cast to the list of their elements' common type, which
///   is the VARCHAR rule above for a text pair;
/// - anything else has no common type here.
fn comparison_common_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  if left == right {
    return None
  }
  match (left, right) {
    (Struct(left_fields), Struct(right_fields)) =>
      struct_comparison_union(left_fields, right_fields)
    (List(left_inner), List(right_inner)) =>
      match comparison_common_type(left_inner, right_inner) {
        Some(common) => Some(LogicalType::List(common))
        None =>
          match list_text_comparison_element(left_inner, right_inner) {
            Some(common) => Some(LogicalType::List(common))
            None => None
          }
      }
    _ => temporal_comparison_type(left, right)
  }
}

///|
/// Whether two types may be compared directly.

///|
/// Whether a type may stand beside a BIGNUM in a comparison.
///
/// Another BIGNUM or any integer type: both sides are exact integers, so the comparison needs no
/// rounding rule. A FLOAT or DOUBLE partner is comparable too, through DuckDB's implicit casts,
/// which are DIRECTIONAL and therefore decided by `coerce_pair` (a FLOAT becomes a BIGNUM, a
/// DOUBLE makes the BIGNUM a DOUBLE). A DECIMAL, text or temporal partner stays a rejection:
/// measured on 2.0.1, `1.5::DECIMAL(2,1) < 1::BIGNUM` is the Binder error "Cannot compare values
/// of type DECIMAL(2,1) and type BIGNUM - an explicit cast is required".
fn bignum_comparable(type_ : LogicalType) -> Bool {
  type_ == Bignum || type_.is_integer() || type_.is_floating()
}

///|
fn comparable(left : LogicalType, right : LogicalType) -> Bool {
  if left == LogicalType::Variant || right == LogicalType::Variant {
    // Every type this engine can represent is encodable as a VARIANT (and a NULL beside one
    // keeps DuckDB's NULL answer), so a pair with a variant on either side is comparable: the
    // binder casts the other side to VARIANT and the two values compare dynamically.
    true
  } else {
    // Two list types compare element by element, so the element rule decides whether the pair
    // is comparable at all. The binding `is` test cannot be used as a boolean here, so the pair
    // is taken apart by a match and everything else keeps the scalar rule below.
    match (left, right) {
      (List(left_inner), List(right_inner)) =>
        list_elements_comparable(left_inner, right_inner)
      // Two maps compare entry by entry, so the pair is comparable exactly when both component
      // types are: a map beside a non-map stays a binder error, as it does in DuckDB.
      (Map(left_key, left_value), Map(right_key, right_value)) =>
        comparable(left_key, right_key) && comparable(left_value, right_value)
      // Two ARRAYs compare exactly when their SIZES are equal and their element types are
      // comparable: an ARRAY beside a LIST is a different type in DuckDB and stays a binder error
      // here, exactly as a LIST beside a non-list does.
      (Array(left_inner, left_size), Array(right_inner, right_size)) =>
        left_size == right_size && comparable(left_inner, right_inner)
      // An ARRAY beside a LIST compares after the ARRAY is cast to the LIST type (coerce_pair
      // inserts that cast), so the pair is comparable exactly when the element types are.
      (Array(left_inner, _), List(right_inner))
      | (List(left_inner), Array(right_inner, _)) =>
        comparable(left_inner, right_inner)
      // A TUPLE compares positionally, so the pair is comparable when every position is. The
      // same rule lets a STRUCT compare with a TUPLE (DuckDB: {'a': 1} = ROW(1) is true),
      // which is the pairwise test with the struct's field types in declaration order.
      (Tuple(left_types), Tuple(right_types)) =>
        positioned_types_comparable(left_types, right_types)
      (Struct(fields), Tuple(types)) | (Tuple(types), Struct(fields)) =>
        positioned_types_comparable(
          fields.map(fn(field) { field.type_ }),
          types,
        )
      _ => comparable_non_list(left, right)
    }
  }
}

///|
/// Whether two positional type sequences compare exactly, position by position.
fn positioned_types_comparable(
  left : Array[LogicalType],
  right : Array[LogicalType],
) -> Bool {
  if left.length() != right.length() {
    // DuckDB refuses a comparison between nested values of different arity ("Cannot cast
    // STRUCTs of different size"), so the pair is not comparable here either.
    return false
  }
  let mut same = true
  let mut i = 0
  while same && i < left.length() {
    if !(left[i] == Null || right[i] == Null || comparable(left[i], right[i])) {
      same = false
    }
    i = i + 1
  }
  same
}

///|
/// The scalar comparability rule: whether two non-LIST types compare exactly.
fn comparable_non_list(left : LogicalType, right : LogicalType) -> Bool {
  if left.is_numeric() && right.is_numeric() {
    true
  } else if left == Bit && right == Bit {
    // Two BITs compare by their bit text: equality is length plus bits, and order is the
    // lexicographic 0 < 1 order with a shorter prefix first (both oracle-checked).
    true
  } else if (left == Bit && right == Varchar) ||
    (right == Bit && left == Varchar) {
    // DuckDB casts the VARCHAR side to BIT (validating its digits); coerce_pair inserts that
    // cast, so the comparison itself is BIT against BIT.
    true
  } else if left == Bignum || right == Bignum {
    // BIGNUM compares exactly with another BIGNUM or with any integer type: both sides are exact
    // integers, so the comparison is a BigInt comparison with no floating point in the path. A
    // FLOAT or DOUBLE partner is comparable through DuckDB's implicit casts (see
    // `bignum_comparable` and `coerce_pair`); a text, DECIMAL or temporal partner is refused
    // rather than approximated.
    bignum_comparable(left) && bignum_comparable(right)
  } else if left == Varchar && right == Varchar {
    true
  } else if (
      left == Varchar &&
      (right.is_numeric() || right == Date || right == Timestamp)
    ) ||
    (
      right == Varchar &&
      (left.is_numeric() || left == Date || left == Timestamp)
    ) {
    true
  } else if left == Blob && right == Blob {
    // Two BLOBs compare bytewise, which is exactly what compare_scalars implements, so every
    // comparison operator is exact. A BLOB beside a VARCHAR stays a binder error here: DuckDB
    // implicitly casts the VARCHAR to BLOB (decoding its escapes), and this engine has no
    // implicit string-to-type coercion, so the pair is not compared as text.
    true
  } else if left is Enum(_) && right is Enum(_) {
    // Two enums compare when they declare the SAME label list: the index is then the shared
    // order, which is exactly DuckDB's label-index ordering. Two DIFFERENT enum types have no
    // common order this engine has derived, so the pair stays a named refusal rather than being
    // compared by text (which would sort 'happy' before 'ok').
    left == right
  } else if (left is Enum(_) && right == Varchar) ||
    (right is Enum(_) && left == Varchar) {
    // DuckDB compares an enum with a VARCHAR as TEXT: measured on 2.0.1,
    // 'ok'::ENUM('sad','ok') < 'sad' is true (lexical 'ok' < 'sad'), which the label-index order
    // would answer false. coerce_pair casts the enum side to VARCHAR.
    true
  } else if left == Uuid && right == Uuid {
    // A UUID orders by its natural unsigned 128-bit value, which is exactly what the stored
    // payload holds (see compare_scalars), so every comparison operator over two UUIDs is
    // exact. A UUID beside any other type stays incomparable here: DuckDB implicitly casts a
    // VARCHAR operand to UUID, and this engine has no implicit string-to-type coercion, so the
    // pair is refused at bind time instead of being compared as text.
    true
  } else if left == Boolean && right == Boolean {
    true
  } else if (left == Boolean && right.is_numeric()) ||
    (right == Boolean && left.is_numeric()) {
    // DuckDB casts the BOOLEAN side to the numeric type and compares numbers: `true = 1` is
    // true, `true = 2` is false and `true = 1.5` is false, all measured on 2.0.1.
    true
  } else if (left == Boolean && right == Varchar) ||
    (right == Boolean && left == Varchar) {
    // The other direction: DuckDB casts the TEXT to BOOLEAN, so `true = 'yes'` is true and
    // `true = 'x'` is a conversion error. See compare_scalars for the value rule.
    true
  } else if left is Struct(_) && right is Struct(_) {
    // DuckDB compares structs field by field. This engine does that for two structs of the same
    // shape, for the exact widening VALUES unification produces (a NULL field type beside the
    // concrete one), which changes no value, and for two structs of DIFFERENT shape after both
    // are cast to the union of their fields (see `struct_comparison_union`, which is also what
    // `coerce_pair` casts to). A field pair whose TYPES differ is still refused: DuckDB widens
    // those with rules this engine has not measured.
    match (left, right) {
      (Struct(left_fields), Struct(right_fields)) =>
        type_cast_is_exact(left, right) ||
        type_cast_is_exact(right, left) ||
        struct_comparison_union(left_fields, right_fields) is Some(_)
      _ => false
    }
  } else if left is Struct(_) || right is Struct(_) {
    false
  } else if is_temporal_type(left) && is_temporal_type(right) {
    // Two values of the SAME temporal type compare exactly: the stored unit is the order for an
    // instant, and TIMETZ's (time, offset) order is the one DuckDB uses. Two DIFFERENT types
    // compare after a cast to the finer resolution, for the DATE / TIMESTAMP family this engine
    // has measured (`temporal_comparison_type`); a pair outside that family -- TIME beside a
    // DATE, a zone-aware type beside a local one -- falls through to `false`, because DuckDB
    // either coerces it with a rule this engine has not measured or rejects it.
    left == right || temporal_comparison_type(left, right) is Some(_)
  } else {
    left == Null || right == Null
  }
}

///|
/// Whether two LIST element types compare exactly with the scalar comparison rules.
///
/// A NULL element type (an empty list or a list of only NULLs) is comparable with any element
/// type: DuckDB answers `[NULL] = [1]` as false and `[] < [1]` as true, and both decisions only
/// need the "NULL equals NULL and sorts last" rule, not a cast.
fn list_elements_comparable(left : LogicalType, right : LogicalType) -> Bool {
  if (
      left == Varchar &&
      (right.is_numeric() || right == Date || right == Timestamp)
    ) ||
    (
      right == Varchar &&
      (left.is_numeric() || left == Date || left == Timestamp)
    ) {
    return false
  }
  left == Null || right == Null || comparable(left, right)
}

///|
/// Three-valued NOT.
fn not_scalar(value : Scalar) -> Scalar {
  match value {
    Bool(b) => Bool(!b)
    _ => Null
  }
}

///|
/// Three-valued AND. `false AND NULL` is `false`; `true AND NULL` is NULL.
fn and_scalar(left : Scalar, right : Scalar) -> Scalar {
  match (left, right) {
    (Bool(false), _) => Bool(false)
    (_, Bool(false)) => Bool(false)
    (Bool(true), Bool(true)) => Bool(true)
    _ => Null
  }
}

///|
/// Three-valued OR. `true OR NULL` is `true`; `false OR NULL` is NULL.
fn or_scalar(left : Scalar, right : Scalar) -> Scalar {
  match (left, right) {
    (Bool(true), _) => Bool(true)
    (_, Bool(true)) => Bool(true)
    (Bool(false), Bool(false)) => Bool(false)
    _ => Null
  }
}

///|
/// Apply a unary operator to one scalar.
fn eval_unary_scalar(op : UnaryOp, value : Scalar) -> Scalar raise EngineError {
  match op {
    // Unary +/- over a VARIANT are BIGINT functions in DuckDB (measured: typeof(+1::VARIANT) and
    // typeof(-(1.5::VARIANT)) are BIGINT), so the carried value is converted first and the
    // ordinary integer rule decides the rest.
    Plus =>
      match value {
        Variant(_) => cast_from_variant(value, BigInt)
        _ => value
      }
    Not => not_scalar(value)
    BitNot => eval_bit_not_scalar(value)
    Negate =>
      match value {
        Variant(_) =>
          eval_unary_scalar(Negate, cast_from_variant(value, BigInt))
        Int(v) =>
          if v == -9223372036854775808L {
            raise EngineError::InvalidInput(message="BIGINT out of range")
          } else {
            Int(-v)
          }
        Float(f) => Float(-f)
        Double(d) => Double(-d)
        // Negating a non-zero unsigned value leaves the type's range; DuckDB raises an
        // out-of-range error rather than wrapping to 2^128-n. Only -0 is well defined.
        UHugeInt(v) =>
          if v.is_zero() {
            UHugeInt(v)
          } else {
            raise EngineError::InvalidInput(
              message="out of range: negation of an unsigned UHUGEINT value",
            )
          }
        // Exact negation: 128-bit or fixed-point values are not routed through Double.
        HugeInt(v) => HugeInt(v.neg())
        Decimal(unscaled, scale) => Decimal(unscaled.neg(), scale)
        Bignum(v) => Bignum(v.neg())
        Interval(v) => Interval(interval_negate(v))
        Null => Null
        _ =>
          raise EngineError::Binder(message="cannot negate a non-numeric value")
      }
  }
}

///|
/// What a division or modulo whose divisor is zero produces.
///
/// DuckDB 2.0.1's rule, measured: the integer forms (`//`, `%`, `divide()`, `mod()`) raise
/// unless `error_on_division_by_zero` is off, in which case they answer NULL. A floating point
/// form that IEEE 754 already answers with an infinity or a NaN -- `7.5/0`, `7.5%0` with
/// `ieee_floating_point_ops` on -- is NOT an error, so it never reaches here; the caller decides
/// that before calling this.
fn zero_divisor_scalar() -> Scalar raise EngineError {
  if division_by_zero_raises() {
    raise EngineError::InvalidInput(message="division by zero")
  }
  Null
}

///|
/// Whether a floating point division or modulo by zero must answer instead of raising.
///
/// Two settings decide it, and they are not the same question: `ieee_floating_point_ops=false`
/// turns the operation into an error, and `error_on_division_by_zero=false` decides whether that
/// error is an error at all or a NULL. `integer_division` also forces the error, because DuckDB
/// implements `/` with the integer division operator in that state and that operator checks its
/// divisor for every type (measured: `7.5::DOUBLE/0` raises there while `7.5::DOUBLE%0` stays
/// NaN).
fn floating_zero_divisor_is_ieee(op : BinaryOp) -> Bool {
  match op {
    Divide => !integer_division_enabled() && ieee_floating_point_ops_enabled()
    // `//` is the integer division operator even when it resolves to DOUBLE (the two integer
    // operands had no common integer type, or a BIGNUM is involved): measured on 2.0.1,
    // `7.5::DOUBLE // 0` raises with IEEE behaviour ON.
    IntDivide => false
    Modulo => ieee_floating_point_ops_enabled()
    _ => true
  }
}

///|
/// Apply a binary operator to two scalars, given the operator's result type.
///
/// NULL propagates for every operator except AND/OR, whose three-valued tables are
/// handled explicitly.
fn eval_binary_scalar(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match op {
    And => and_scalar(left, right)
    Or => or_scalar(left, right)
    _ =>
      // `[1, 2] + NULL` is the list itself, not NULL: DuckDB's list concatenation treats a NULL
      // side as an empty list (and `NULL + [1, 2]` likewise). The rule is applied before the
      // generic "a NULL operand answers NULL" one, which still owns every other operator.
      if op == Add && (is_list_value(left) || is_list_value(right)) {
        eval_list_plus(left, right)
      } else if left is Null || right is Null {
        Null
      } else {
        match op {
          Eq | NotEq | Lt | LtEq | Gt | GtEq => {
            let ordering = compare_scalars(left, right)
            let holds = if op == Eq {
              ordering == 0
            } else if op == NotEq {
              ordering != 0
            } else if op == Lt {
              ordering < 0
            } else if op == LtEq {
              ordering <= 0
            } else if op == Gt {
              ordering > 0
            } else {
              ordering >= 0
            }
            Bool(holds)
          }
          Add | Subtract | Multiply | Divide | IntDivide | Modulo =>
            eval_arith_scalar(op, left, right, result_type)
          Concat => eval_concat_scalar(left, right)
          BitAnd | BitOr => eval_bitwise_scalar(op, left, right)
          ShiftLeft | ShiftRight =>
            eval_shift_scalar(op, left, right, result_type)
          ListContains | ListContainedBy | ListOverlaps =>
            eval_list_operator_scalar(op, left, right)
          _ =>
            raise EngineError::Internal(message="unreachable binary operator")
        }
      }
  }
}

///|
/// The exact integer a BIGNUM arithmetic operand contributes.
///
/// BIGNUM, HUGEINT, UHUGEINT and every 64-bit integer are already held exactly by `Scalar`, so
/// the conversion widens the value instead of rounding it. A FLOAT is exact too, but only after
/// the FLOAT-to-BIGNUM cast rounds it half to even, which is why it comes through the same
/// decomposition as an explicit CAST: `1::BIGNUM + 1.5::FLOAT` is 3, not 2.5 (oracle-checked)
/// and a non-finite FLOAT raises the CAST's Conversion error. A non-numeric answers `None`; the
/// type rule never lets a DOUBLE or a DECIMAL reach exact BIGNUM arithmetic.
fn bignum_operand(value : Scalar) -> @big.BigInt? raise EngineError {
  match value {
    Int(v) => Some(@big.BigInt::from_int64(v))
    HugeInt(v) => Some(v)
    UHugeInt(v) => Some(v)
    Bignum(v) => Some(v)
    Float(f) => Some(bigint_of_double_rounded(Float::to_double(f)))
    _ => None
  }
}

///|
/// Arithmetic on two non-NULL scalars, producing `result_type`.
fn eval_arith_scalar(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
  result_type : LogicalType,
) -> Scalar raise EngineError {
  // INTERVAL arithmetic is fieldwise and is the only operator family that reaches here with an
  // INTERVAL operand: the type rule admits ADD/SUBTRACT and nothing else. The temporal forms
  // follow DuckDB's field order through `interval_add_to_timestamp`.
  let sign = if op == Subtract { -1L } else { 1L }
  match (left, right) {
    (Interval(a), Interval(b)) =>
      if op == Add {
        return Interval(interval_add(a, b))
      } else if op == Subtract {
        return Interval(interval_subtract(a, b))
      } else {
        raise EngineError::Internal(
          message="an unsupported operator reached INTERVAL arithmetic",
        )
      }
    (Interval(value), Date(days)) => {
      let micros = date_days_as_timestamp_micros(days)
      return Scalar::Timestamp(interval_add_to_timestamp(micros, value, 1L))
    }
    (Date(days), Interval(value)) => {
      let micros = date_days_as_timestamp_micros(days)
      return Scalar::Timestamp(interval_add_to_timestamp(micros, value, sign))
    }
    (Timestamp(micros), Interval(value)) =>
      return Scalar::Timestamp(interval_add_to_timestamp(micros, value, sign))
    (Interval(value), Timestamp(micros)) =>
      return Scalar::Timestamp(interval_add_to_timestamp(micros, value, 1L))
    (Temporal(kind=TimeMicros, value=time, offset~), Interval(value)) =>
      return Scalar::Temporal(
        kind=TimeMicros,
        value=interval_add_to_time(time, value, sign),
        offset~,
      )
    (Temporal(kind=TimeTzMicros, value=time, offset~), Interval(value)) =>
      return Scalar::Temporal(
        kind=TimeTzMicros,
        value=interval_add_to_time(time, value, sign),
        offset~,
      )
    // interval * integer. The type rule admits only an integer multiplier, and each field is
    // scaled on its own; interval * DOUBLE is refused there because DuckDB carries the fraction
    // of a field into the next one, which is a different computation.
    (Interval(value), other) =>
      if op == Multiply {
        return Scalar::Interval(
          interval_multiply(value, interval_multiplier(other)),
        )
      } else if op == Divide {
        // interval / <numeric> is DuckDB's `interval * (1 / divisor)` cascade (measured on
        // 2.0.1). A zero divisor is the session's decision, taken before any value is computed:
        // an error by default and NULL under `error_on_division_by_zero=false`.
        let divisor = interval_division_divisor_value(other)
        if divisor == 0.0 {
          return zero_divisor_scalar()
        }
        return Scalar::Interval(interval_divide(value, divisor))
      }
    (other, Interval(value)) =>
      if op == Multiply {
        return Scalar::Interval(
          interval_multiply(value, interval_multiplier(other)),
        )
      }
    // DATE with an INTEGER counts days, and DATE - DATE is the number of days between them
    // (measured on 2.0.1). The day field is an INT32; a sum that leaves it is DuckDB's
    // "Date out of range" rejection, never a wrapped date.
    (Date(a), Date(b)) =>
      if op == Subtract {
        return Scalar::Int(a.to_int64() - b.to_int64())
      }
    (Date(days), Int(delta)) =>
      if op == Add || op == Subtract {
        let signed = if op == Subtract { -delta } else { delta }
        let result = days.to_int64() + signed
        if result < -2147483648L || result > 2147483647L {
          raise EngineError::InvalidInput(message="Date out of range")
        }
        return Scalar::Date(result.to_int())
      }
    (Int(delta), Date(days)) =>
      if op == Add {
        let result = days.to_int64() + delta
        if result < -2147483648L || result > 2147483647L {
          raise EngineError::InvalidInput(message="Date out of range")
        }
        return Scalar::Date(result.to_int())
      }
    _ => ()
  }
  if result_type == Double || result_type == Float {
    // DECIMAL `%` falls back to DOUBLE when the exact result type would need more than 38
    // digits (oracle-checked: DECIMAL(38,0) % DECIMAL(35,35) is DOUBLE in 2.0.1, and
    // 10000000000000000000000000000000000001::DECIMAL(38,0) % 4e-35::DECIMAL(35,35) is 0.0).
    // The fallback evaluates in floating point, which is exactly what DuckDB does.
    let a = match numeric_value(left) {
      Some(v) => v
      None =>
        raise EngineError::Binder(message="arithmetic on a non-numeric value")
    }
    let b = match numeric_value(right) {
      Some(v) => v
      None =>
        raise EngineError::Binder(message="arithmetic on a non-numeric value")
    }
    // A zero divisor is the only arithmetic case whose ANSWER depends on the session, so it is
    // decided before the value is computed instead of inside each arm.
    if b == 0.0 &&
      (op == Divide || op == IntDivide || op == Modulo) &&
      !floating_zero_divisor_is_ieee(op) {
      return zero_divisor_scalar()
    }
    let value = match op {
      Add => a + b
      Subtract => a - b
      Multiply => a * b
      // IEEE-754 division: 1.0 / 0.0 is infinity, not an error; DuckDB agrees for both floating
      // and DECIMAL operands (oracle-checked: `(1.00/0.00)::varchar` is `inf`). Integer `//` and
      // `%` by zero are a different operator and do raise.
      Divide => a / b
      // `//` resolves to DOUBLE when the two integer operands have no common integer type
      // (HUGEINT beside UHUGEINT) and for every BIGNUM pair; DuckDB then performs ordinary
      // division, so `10::BIGNUM // 3::BIGNUM` is 3.3333333333333335 (measured on 2.0.1).
      IntDivide => a / b
      Modulo => double_modulo(a, b)
      _ =>
        raise EngineError::Internal(message="unreachable arithmetic operator")
    }
    if result_type == Float {
      Float(Float::from_double(value))
    } else {
      Double(value)
    }
  } else if result_type == Bignum {
    // Exact BIGNUM `+`/`-`: the value is a BigInt operation, never a double rounding. The type
    // rule (bignum_arithmetic_type) is the only source of this result type, and it accepts only
    // a BIGNUM, an integer or an untyped NULL beside it.
    let a = match bignum_operand(left) {
      Some(v) => v
      None =>
        raise EngineError::Internal(
          message="a non-integer operand reached exact BIGNUM arithmetic",
        )
    }
    let b = match bignum_operand(right) {
      Some(v) => v
      None =>
        raise EngineError::Internal(
          message="a non-integer operand reached exact BIGNUM arithmetic",
        )
    }
    match op {
      Add => bignum_bounded(a.add(b))
      Subtract => bignum_bounded(a.sub(b))
      _ =>
        raise EngineError::Internal(
          message="a non-additive operator reached exact BIGNUM arithmetic",
        )
    }
  } else if result_type is Decimal(_, _) {
    let (width, scale) = match result_type {
      Decimal(width, scale) => (width, scale)
      _ =>
        raise EngineError::Internal(message="unreachable DECIMAL result type")
    }
    eval_arith_decimal(op, left, right, width, scale)
  } else if result_type == UHugeInt {
    eval_arith_uhugeint(op, left, right)
  } else if result_type == HugeInt {
    eval_arith_hugeint(op, left, right)
  } else if result_type == UBigInt {
    eval_arith_ubigint(op, left, right)
  } else if result_type == UTinyInt ||
    result_type == USmallInt ||
    result_type == UInteger {
    eval_arith_unsigned_narrow(op, left, right, result_type)
  } else {
    // Only 64-bit integers have an arithmetic path here. The values that reach this branch are
    // the exact ones the engine refuses to approximate: SUM over an integer column is HUGEINT,
    // and a DECIMAL column is unscaled-plus-scale. Naming the gap matters because "integer
    // arithmetic on a non-integer" read as nonsense for a HUGEINT, which is an integer.
    let a = match left {
      Int(v) => v
      _ =>
        raise EngineError::NotSupported(
          feature="arithmetic over HUGEINT or DECIMAL",
          detail="only 64-bit integer arithmetic is implemented; this operand is an exact 128-bit or fixed-point value and is never routed through DOUBLE",
        )
    }
    let b = match right {
      Int(v) => v
      _ =>
        raise EngineError::NotSupported(
          feature="arithmetic over HUGEINT or DECIMAL",
          detail="only 64-bit integer arithmetic is implemented; this operand is an exact 128-bit or fixed-point value and is never routed through DOUBLE",
        )
    }
    // `Divide` reaches this branch only under `integer_division`, where the type rule made it
    // the integer division operator; the zero-divisor answer is then the same one `//` gives.
    if b == 0L && (op == Divide || op == IntDivide || op == Modulo) {
      return zero_divisor_scalar()
    }
    let value = match op {
      Add => checked_add(a, b)
      Subtract => checked_sub(a, b)
      Multiply => checked_mul(a, b)
      // `/` reaches this branch only under `integer_division`, where it IS the integer division
      // operator; it therefore shares `//`'s overflow rule (measured on 2.0.1: both are
      // "Overflow in division of -9223372036854775808 / -1"). The zero-divisor answer is decided
      // above, for both operators at once.
      Divide | IntDivide =>
        // Integer division truncates toward zero, which is what MoonBit's Int64 `/` does.
        // BIGINT's minimum over -1 overflows and would wrap silently, so it is refused the way
        // DuckDB refuses it instead of returning a plausible wrong value.
        if a == -9223372036854775808L && b == -1L {
          raise EngineError::InvalidInput(message="BIGINT out of range")
        } else {
          a / b
        }
      Modulo =>
        if a == -9223372036854775808L && b == -1L {
          // INT64_MIN % -1 is 0 in DuckDB, but computing it with the % operator is not
          // portable: on x86-64 the machine idiv raises SIGFPE (the quotient overflows a
          // signed 64-bit register), while arm64 returns the wrapped 0. The corpus runs this
          // exact pair, so the native gate crashed only on Linux. Answer it without dividing.
          0L
        } else {
          a % b
        }
      _ =>
        raise EngineError::Internal(message="unreachable arithmetic operator")
    }
    Int(integer_range_checked(value, result_type))
  }
}

///|
/// A DATE's day count as TIMESTAMP microseconds, for the DATE + INTERVAL form. The multiplication
/// is checked: DATE covers about 5.8 million years and its microsecond form does not fit Int64
/// for the extremes, which DuckDB also rejects as out of range.
fn date_days_as_timestamp_micros(days : Int32) -> Int64 raise EngineError {
  match interval_checked_mul(days.to_int64(), 86400000000L) {
    Some(micros) => micros
    None =>
      raise EngineError::Conversion(
        message="Out of Range Error: DATE is out of the TIMESTAMP range",
      )
  }
}

///|
/// One call argument plus the constant it contributes at bind time.
///
/// `infer_expr_type` answers a call's type from the syntax, so it must see the same constant a
/// literal argument gives the binder. Without it `typeof` and the planner could disagree about
/// `decimal_division`'s explicit-scale result type depending on which path asked. Only a literal
/// (optionally signed) is folded; a computed scale is left for the registry to refuse by name.
fn expr_scalar_arg(
  rel : Relation,
  expr : Expr,
) -> ScalarCallArg raise EngineError {
  let literal = match expr {
    Literal(value~, ..) => Some(value)
    Unary(op=Negate, operand=Literal(value=Int(value), ..)) =>
      if value == -9223372036854775808L {
        None
      } else {
        Some(Int(-value))
      }
    Unary(op=Plus, operand~) => expr_scalar_arg(rel, operand).literal
    // A LIST literal of constants is a constant, for the same reason as in the binder: the
    // regexp group-name variant reads the names from it at bind time.
    ListLiteral(elements~) => {
      let values : Array[Scalar] = []
      let mut constant = true
      for element in elements {
        match expr_scalar_arg(rel, element).literal {
          Some(value) => values.push(value)
          None => constant = false
        }
      }
      if constant {
        Some(Scalar::List(values))
      } else {
        None
      }
    }
    _ => None
  }
  { type_: infer_expr_type(rel, expr), literal, }
}

///|
/// Infer the logical type of an expression without evaluating it, so that an empty
/// input still yields a correctly typed result.
fn infer_expr_type(
  rel : Relation,
  expr : Expr,
) -> LogicalType raise EngineError {
  match expr {
    // A scalar subquery is folded into a literal by resolve_subqueries_in_select before anything
    // is bound. Reaching one here means that pass did not run on this route, which is an
    // invariant violation rather than a value this layer may invent.
    ScalarSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved scalar subquery",
        detail="a scalar subquery must be folded into a literal before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `x IN (SELECT ...)`: the resolver folds it into a membership test.
    InSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved IN subquery",
        detail="x IN (SELECT ...) must be folded into a membership test before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `ARRAY(SELECT ...)`: the resolver folds it into a LIST literal.
    ArraySubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved ARRAY subquery",
        detail="ARRAY(SELECT ...) must be folded into a LIST before binding; reaching this layer with one means that pass did not run on this route",
      )
    UnpackStar(..) =>
      raise EngineError::Binder(
        message="*COLUMNS not allowed at the root level, use COLUMNS instead",
      )
    Lambda(..) => raise EngineError::Binder(message="invalid lambda expression")
    ExportState(expr~) =>
      match expr {
        Aggregate(func~, arg~, extra~, ..) => {
          let arg_type = match arg {
            Some(inner) => infer_expr_type(rel, inner)
            None => LogicalType::Null
          }
          let extra_type = match extra {
            Some(inner) => Some(infer_expr_type(rel, inner))
            None => None
          }
          let kind = match aggregate_kind_of_func(func) {
            Some(kind) => kind
            None =>
              raise EngineError::NotSupported(
                feature="EXPORT_STATE over " + aggregate_sql_name(func),
                detail="this aggregate has no state value this engine publishes",
              )
          }
          check_state_argument(kind, arg_type)
          aggregate_state_type(
            kind,
            arg_type,
            aggregate_result_type_from(func, Some(arg_type), extra_type~),
          )
        }
        _ =>
          raise EngineError::NotSupported(
            feature="EXPORT_STATE on a non-aggregate call",
            detail="EXPORT_STATE publishes an AGGREGATE's intermediate state",
          )
      }
    // The same rule the binder applies, not "the first arm's type": after a widening pair the
    // arms disagree, and answering the first arm's type here would make the type depend on
    // which path asked.
    Case(results~, else_~, ..) => {
      let then_types = results.map(fn(value) raise EngineError {
        infer_expr_type(rel, value)
      })
      let else_type = match else_ {
        Some(value) => Some(infer_expr_type(rel, value))
        None => None
      }
      case_result_type(then_types, else_type)
    }
    Literal(logical_type~, ..) => logical_type
    ListLiteral(elements~) => {
      let types = elements.map(e => infer_expr_type(rel, e))
      LogicalType::List(list_element_type(types))
    }
    StructLiteral(fields~) => {
      let field_types : Array[StructField] = []
      for field in fields {
        let (name, value) = field
        field_types.push({ name, type_: infer_expr_type(rel, value), })
      }
      LogicalType::Struct(field_types)
    }
    FieldAccess(expr~, field~) =>
      match infer_expr_type(rel, expr) {
        Struct(fields) =>
          match struct_field_index(fields, field) {
            Some(index) => fields[index].type_
            None =>
              raise EngineError::Binder(
                message="Could not find key \"" + field + "\" in struct",
              )
          }
        other =>
          raise EngineError::Binder(
            message="field access '.' requires a STRUCT value, got " +
              other.sql_name(),
          )
      }
    Call(name~, args~, ..) =>
      scalar_type_for_call(name, args.map(arg => expr_scalar_arg(rel, arg)))
    // `unnest` produces its list's element type, which is the type of one expanded row.
    Unnest(operand~, ..) => unnest_element_type(infer_expr_type(rel, operand))
    // A resolved sequence call is BIGINT, like DuckDB's `nextval` and `currval`.
    SequenceCall(..) => BigInt
    Column(..) =>
      // The binder owns name resolution: a qualified name can be a STRUCT field read
      // (`r.x`), which a plain column lookup cannot see. Reusing it keeps ONE resolution
      // rule -- and `sum(r.x)` used to be a Binder error here while `SELECT r.x` worked.
      bind_expr(
        { names: rel.names, types: rel.types, origins: None, collations: None, },
        expr,
      ).bound_type()
    IsNull(..) => Boolean
    IsDistinct(..) => Boolean
    Cast(target~, ..) | TryCast(target~, ..) => target
    Unary(op~, operand~) => {
      let inner = infer_expr_type(rel, operand)
      if op == Not {
        if inner == Boolean || inner == Null {
          Boolean
        } else {
          raise EngineError::Binder(message="NOT requires a BOOLEAN operand")
        }
      } else if op == BitNot {
        if integer_bit_width(inner) > 0 || inner == Null {
          inner
        } else {
          raise EngineError::NotSupported(
            feature="bitwise NOT over a non-integer",
            detail=inner.sql_name() + " has no bitwise representation here",
          )
        }
      } else {
        inner
      }
    }
    Binary(op~, left~, right~) =>
      binary_result_type_exprs(
        op,
        left,
        infer_expr_type(rel, left),
        right,
        infer_expr_type(rel, right),
      )
    // Aggregates are executed by the aggregate path, never by per-row evaluation.
    Aggregate(..) =>
      raise EngineError::Binder(
        message="aggregate functions are only allowed in the select list of an aggregated query",
      )
    // A window call is computed by the window operator over the whole input, never per row.
    Window(..) =>
      raise EngineError::NotSupported(
        feature="a window function in this position",
        detail="window functions are implemented only in the select list of a query that does not group",
      )
  }
}

///|
/// Evaluate an expression over every row of `rel`, producing one typed column.
fn eval_expr(rel : Relation, expr : Expr) -> Column raise EngineError {
  match expr {
    // A scalar subquery is folded into a literal by resolve_subqueries_in_select before anything
    // is bound. Reaching one here means that pass did not run on this route, which is an
    // invariant violation rather than a value this layer may invent.
    ScalarSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved scalar subquery",
        detail="a scalar subquery must be folded into a literal before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `x IN (SELECT ...)`: the resolver folds it into a membership test.
    InSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved IN subquery",
        detail="x IN (SELECT ...) must be folded into a membership test before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `ARRAY(SELECT ...)`: the resolver folds it into a LIST literal.
    ArraySubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved ARRAY subquery",
        detail="ARRAY(SELECT ...) must be folded into a LIST before binding; reaching this layer with one means that pass did not run on this route",
      )
    UnpackStar(..) =>
      raise EngineError::Binder(
        message="*COLUMNS not allowed at the root level, use COLUMNS instead",
      )
    Lambda(..) => raise EngineError::Binder(message="invalid lambda expression")
    // A state is produced by the aggregate operator, one per group; this per-row evaluator has
    // no group to export.
    ExportState(..) =>
      raise EngineError::NotSupported(
        feature="EXPORT_STATE outside the aggregate operator",
        detail="the aggregate operator produces a group's state; a per-row evaluator has no group to export",
      )
    Call(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    SequenceCall(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    Case(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    ListLiteral(..) | StructLiteral(..) | FieldAccess(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    IsDistinct(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    TryCast(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    Literal(value~, logical_type~) => {
      let type_ = if logical_type == Null {
        infer_expr_type(rel, expr)
      } else {
        logical_type
      }
      column_from_scalars(type_, Array::make(rel.row_count, value))
    }
    // The binder owns name resolution: a qualified name can be a STRUCT field read (`r.x`),
    // which a plain column lookup cannot see. Reusing it keeps ONE resolution rule -- and
    // `sum(r.x)` used to be a Binder error here while `SELECT r.x` worked.
    Column(..) =>
      eval_bound(
        rel,
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          expr,
        ),
      )
    IsNull(expr~, negated~) => {
      let inner = eval_expr(rel, expr)
      let values = Array::makei(rel.row_count, fn(i) {
        Scalar::Bool(inner.value_at(i).is_null() != negated)
      })
      column_from_scalars(Boolean, values)
    }
    Cast(expr~, target~) => {
      let inner = eval_expr(rel, expr)
      let inner_type = inner.logical_type
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        values.push(cast_scalar(inner.value_at(i), inner_type, target))
      }
      column_from_scalars(target, values)
    }
    Unary(op~, operand~) => {
      let inner = eval_expr(rel, operand)
      let result_type = infer_expr_type(rel, expr)
      if op == Negate && is_unsigned_type(result_type) {
        raise EngineError::InvalidInput(
          message="out of range: negation of an unsigned value",
        )
      }
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        values.push(eval_unary_scalar(op, inner.value_at(i)))
      }
      column_from_scalars(result_type, values)
    }
    Binary(op~, left~, right~) => {
      let l = eval_expr(rel, left)
      let r = eval_expr(rel, right)
      // The operand expressions are passed too: an integer literal beside an UHUGEINT keeps the
      // UHUGEINT type, which a type-only rule cannot see.
      let result_type = binary_result_type_exprs(
        op,
        left,
        l.logical_type,
        right,
        r.logical_type,
      )
      // Typed fast path first: no Scalar is constructed per cell. It declines any shape it
      // does not cover, and the generic path below stays for exactly those shapes rather than
      // being deleted -- an honest fallback, not a forgotten one.
      match binary_column_fast(op, l, r, result_type) {
        Some(column) => column
        None => {
          let values : Array[Scalar] = []
          for i = 0; i < rel.row_count; i = i + 1 {
            values.push(
              eval_binary_scalar(op, l.value_at(i), r.value_at(i), result_type),
            )
          }
          column_from_scalars(result_type, values)
        }
      }
    }
    Aggregate(..) =>
      raise EngineError::Binder(
        message="aggregate functions are only allowed in the select list of an aggregated query",
      )
    // A window call is computed by the window operator over the whole input, never per row.
    Window(..) =>
      raise EngineError::NotSupported(
        feature="a window function in this position",
        detail="window functions are implemented only in the select list of a query that does not group",
      )
    // The shape-changing operator is executed by the projections that expand rows, never per
    // row: evaluating it here would have to answer one value for one row and drop the rest.
    Unnest(..) =>
      raise EngineError::NotSupported(
        feature="unnest outside the select list",
        detail="unnest changes the NUMBER of result rows, so it is implemented only inside a select-list expression, where the projection expands rows; a predicate or an aggregate argument needs one value per row, and DuckDB rejects `unnest` there too",
      )
  }
}

///|
/// Exact 128-bit unsigned arithmetic.
///
/// Every operation is checked against UHUGEINT's range, 0 .. 2^128-1: DuckDB raises an
/// out-of-range error on overflow and underflow instead of wrapping (oracle-checked for
/// addition, subtraction and multiplication). An integer operand is accepted only when it is
/// non-negative, which is what the binder's literal rule guarantees for the literal form.
fn eval_arith_uhugeint(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  let a = uhugeint_operand(left)
  let b = uhugeint_operand(right)
  let zero = @big.BigInt::from_int64(0L)
  if (op == Divide || op == IntDivide || op == Modulo) && b.compare(zero) == 0 {
    return zero_divisor_scalar()
  }
  match op {
    Add => UHugeInt(uhugeint_arithmetic_checked(a.add(b)))
    Subtract =>
      if a.compare(b) < 0 {
        raise EngineError::InvalidInput(
          message="out of range: overflow in subtraction of UHUGEINT",
        )
      } else {
        UHugeInt(a.sub(b))
      }
    Multiply => UHugeInt(uhugeint_arithmetic_checked(a.mul(b)))
    Divide | IntDivide => UHugeInt(a.div(b))
    Modulo => UHugeInt(a.mod(b))
    _ =>
      raise EngineError::Internal(
        message="unreachable unsigned arithmetic operator",
      )
  }
}

///|
/// The exact non-negative integer an operand contributes to UHUGEINT arithmetic.
fn uhugeint_operand(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    UHugeInt(v) => v
    Int(i) =>
      if i < 0L {
        raise EngineError::InvalidInput(
          message="out of range: negative value in unsigned arithmetic",
        )
      } else {
        @big.BigInt::from_int64(i)
      }
    HugeInt(v) =>
      if v.compare_int(0) < 0 {
        raise EngineError::InvalidInput(
          message="out of range: negative value in unsigned arithmetic",
        )
      } else {
        v
      }
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in an unsigned expression",
      )
  }
}

///|
/// Exact checked 128-bit signed arithmetic on HUGEINT.
///
/// DuckDB raises an out-of-range error instead of wrapping, so every result is checked against
/// [-2^127, 2^127-1]. `(-2^127) % -1` is 0: the modulo is computed without forming the
/// overflowing quotient, which is the same rule the 32- and 64-bit paths implement.
fn eval_arith_hugeint(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  let a = hugeint_operand(left)
  let b = hugeint_operand(right)
  let zero = @big.BigInt::from_int64(0L)
  if (op == Divide || op == IntDivide || op == Modulo) && b.compare(zero) == 0 {
    return zero_divisor_scalar()
  }
  let value = match op {
    Add => a.add(b)
    Subtract => a.sub(b)
    Multiply => a.mul(b)
    Divide | IntDivide => a.div(b)
    Modulo => a.mod(b)
    _ =>
      raise EngineError::Internal(
        message="unreachable signed 128-bit arithmetic operator",
      )
  }
  if value.compare(hugeint_min_value()) < 0 ||
    value.compare(hugeint_max_value()) > 0 {
    raise EngineError::InvalidInput(
      message="out of range: overflow in HUGEINT arithmetic",
    )
  }
  HugeInt(value)
}

///|
/// The exact integer a HUGEINT arithmetic operand contributes.
fn hugeint_operand(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    HugeInt(v) => v
    Int(i) => @big.BigInt::from_int64(i)
    UHugeInt(v) =>
      if v.compare(hugeint_max_value()) > 0 {
        raise EngineError::InvalidInput(
          message="out of range: unsigned value above HUGEINT's maximum in signed arithmetic",
        )
      } else {
        v
      }
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in a HUGEINT expression",
      )
  }
}

///|
/// Exact checked arithmetic on a narrow unsigned width (UTINYINT/USMALLINT/UINTEGER).
///
/// The value is computed in 64 bits and then checked against the DESTINATION range: DuckDB
/// raises an out-of-range error on overflow or underflow instead of wrapping (255::UTINYINT + 1
/// is an error, and so is 1::UTINYINT - 2). Division and modulo by zero are invalid input.
fn eval_arith_unsigned_narrow(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  let a = match left {
    Int(v) =>
      if v < 0L {
        raise EngineError::Internal(
          message="an unsigned value was stored negative",
        )
      } else {
        v
      }
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in an unsigned expression",
      )
  }
  let b = match right {
    Int(v) =>
      if v < 0L {
        raise EngineError::Internal(
          message="an unsigned value was stored negative",
        )
      } else {
        v
      }
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in an unsigned expression",
      )
  }
  if b == 0L && (op == Divide || op == IntDivide || op == Modulo) {
    return zero_divisor_scalar()
  }
  let value = match op {
    Add => checked_add(a, b)
    Subtract => checked_sub(a, b)
    Multiply => checked_mul(a, b)
    Divide | IntDivide => a / b
    Modulo => a % b
    _ =>
      raise EngineError::Internal(
        message="unreachable unsigned arithmetic operator",
      )
  }
  let max = match target {
    UTinyInt => 255L
    USmallInt => 65535L
    _ => 4294967295L
  }
  if value < 0L || value > max {
    raise EngineError::InvalidInput(
      message="out of range: overflow in " +
        "unsigned arithmetic on " +
        target.sql_name(),
    )
  }
  Int(value)
}

///|
/// Exact checked arithmetic on UBIGINT (0 .. 2^64-1), stored in the 128-bit payload.
///
/// Every operation is checked against UBIGINT's range, not UHUGEINT's: DuckDB raises an
/// out-of-range error instead of wrapping (2^64-1 + 1 is an error), and a negative result from
/// subtraction is the same error.
fn eval_arith_ubigint(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  let a = ubigint_operand(left)
  let b = ubigint_operand(right)
  let zero = @big.BigInt::from_int64(0L)
  if (op == Divide || op == IntDivide || op == Modulo) && b.compare(zero) == 0 {
    return zero_divisor_scalar()
  }
  let value = match op {
    Add => a.add(b)
    Subtract =>
      if a.compare(b) < 0 {
        raise EngineError::InvalidInput(
          message="out of range: overflow in subtraction of UBIGINT",
        )
      } else {
        a.sub(b)
      }
    Multiply => a.mul(b)
    Divide | IntDivide => a.div(b)
    Modulo => a.mod(b)
    _ =>
      raise EngineError::Internal(
        message="unreachable unsigned arithmetic operator",
      )
  }
  if value.compare(unsigned_type_max(UBigInt)) > 0 {
    raise EngineError::InvalidInput(
      message="out of range: overflow in UBIGINT arithmetic",
    )
  }
  UHugeInt(value)
}

///|
/// The exact non-negative integer a UBIGINT operand contributes.
fn ubigint_operand(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    UHugeInt(v) => v
    Int(i) =>
      if i < 0L {
        raise EngineError::Internal(
          message="an unsigned value was stored negative",
        )
      } else {
        @big.BigInt::from_int64(i)
      }
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in an unsigned expression",
      )
  }
}

///|
/// The arithmetic range check for UHUGEINT.
///
/// It is InvalidInput, not Conversion: nothing was cast, an addition or multiplication simply
/// left the type's range, and DuckDB reports that as an out-of-range error rather than a
/// conversion failure. Casts keep their own Conversion check.
fn uhugeint_arithmetic_checked(
  value : @big.BigInt,
) -> @big.BigInt raise EngineError {
  if value.compare(uhugeint_max_value()) > 0 {
    raise EngineError::InvalidInput(
      message="out of range: overflow in UHUGEINT arithmetic",
    )
  }
  value
}

///|
/// The exact unscaled value and scale an operand contributes to DECIMAL arithmetic.
///
/// An integer operand is exact at scale 0. Anything else is a type error: the result type is
/// DECIMAL only when neither operand is floating, so a non-integer value here would mean the
/// binder and the evaluator disagreed about the expression.
fn decimal_arithmetic_operand(
  value : Scalar,
) -> (@big.BigInt, Int32) raise EngineError {
  match value {
    Decimal(unscaled, scale) => (unscaled, scale)
    Int(i) => (@big.BigInt::from_int64(i), 0)
    HugeInt(v) => (v, 0)
    UHugeInt(v) => (v, 0)
    _ =>
      raise EngineError::Binder(
        message="arithmetic on a non-integer value in a DECIMAL expression",
      )
  }
}

///|
/// Rescale one DECIMAL operand to the result scale, refusing a value that would not fit.
///
/// DuckDB casts both operands of +, - and % to the result DECIMAL type before operating, so an
/// operand that needs more integer digits than the (width, scale) allows is a CONVERSION
/// failure, not an arithmetic overflow. '0.5432...'::DECIMAL(35,35) + 10000 is exactly that
/// case: DECIMAL(38,35) keeps three integer digits, and 2.0.1 reports
/// "Conversion Error: Could not cast value 10000 to DECIMAL(38,35)".
fn decimal_rescale_operand(
  unscaled : @big.BigInt,
  from_scale : Int32,
  to_scale : Int32,
  width : Int32,
) -> @big.BigInt raise EngineError {
  let scaled = if to_scale == from_scale {
    unscaled
  } else if to_scale > from_scale {
    unscaled.mul(pow10_decimal(to_scale - from_scale))
  } else {
    // +, - and % take the wider scale, so narrowing cannot happen. Refusing beats silently
    // dropping digits if that rule ever changes.
    raise EngineError::Internal(
      message="DECIMAL result scale is narrower than an operand's",
    )
  }
  if decimal_digit_count(scaled) > width {
    raise EngineError::Conversion(
      message="Could not cast value " +
        decimal_canonical_string(unscaled, from_scale) +
        " to DECIMAL(" +
        width.to_string() +
        "," +
        to_scale.to_string() +
        ")",
    )
  }
  scaled
}

///|
/// A checked DECIMAL arithmetic result.
///
/// A result that needs more digits than the type's width is an overflow error, never a truncated
/// value: 2.0.1 reports "Out of Range Error: Overflow in addition of DECIMAL(38)".
fn decimal_arithmetic_result(
  unscaled : @big.BigInt,
  width : Int32,
  scale : Int32,
  operation : String,
) -> Scalar raise EngineError {
  if decimal_digit_count(unscaled) > width {
    raise EngineError::InvalidInput(
      message="out of range: overflow in " +
        operation +
        " of DECIMAL(" +
        width.to_string() +
        ")",
    )
  }
  Decimal(unscaled, scale)
}

///|
/// Exact DECIMAL arithmetic for +, -, * and %.
///
/// Oracle-checked against 2.0.1:
/// - addition and subtraction align both operands to the result scale and add or subtract the
///   unscaled integers, exactly;
/// - multiplication multiplies the unscaled integers and keeps the summed scale, so no digit is
///   ever rounded; a result that does not fit the DECIMAL width is an overflow error;
/// - modulo aligns to the result scale and takes the integer remainder, which truncates toward
///   zero, so -12.5 % 2.4 is -0.5 and 12.5 % -2.4 is 0.5; a zero divisor is an invalid-input
///   division-by-zero error, which TRY(...) turns into NULL;
/// - every result is checked against the result type's width rather than being truncated.
///
/// Division never reaches here: / on DECIMAL is DOUBLE in DuckDB, so the floating path owns it,
/// and // over a DECIMAL is refused by name.
fn eval_arith_decimal(
  op : BinaryOp,
  left : Scalar,
  right : Scalar,
  width : Int32,
  scale : Int32,
) -> Scalar raise EngineError {
  let (a, a_scale) = decimal_arithmetic_operand(left)
  let (b, b_scale) = decimal_arithmetic_operand(right)
  match op {
    Multiply => {
      // The result scale is the sum of the operand scales, which the type rule has already
      // checked against 38, so the product is exact.
      if a_scale + b_scale != scale {
        raise EngineError::Internal(
          message="DECIMAL multiplication result scale is not the operand-scale sum",
        )
      }
      decimal_arithmetic_result(a.mul(b), width, scale, "multiplication")
    }
    Add => {
      let x = decimal_rescale_operand(a, a_scale, scale, width)
      let y = decimal_rescale_operand(b, b_scale, scale, width)
      decimal_arithmetic_result(x.add(y), width, scale, "addition")
    }
    Subtract => {
      let x = decimal_rescale_operand(a, a_scale, scale, width)
      let y = decimal_rescale_operand(b, b_scale, scale, width)
      decimal_arithmetic_result(x.sub(y), width, scale, "subtract")
    }
    Modulo => {
      let x = decimal_rescale_operand(a, a_scale, scale, width)
      let y = decimal_rescale_operand(b, b_scale, scale, width)
      if y.is_zero() {
        return zero_divisor_scalar()
      } else {
        // A non-zero remainder is smaller than the divisor, so it always fits the width.
        Decimal(x.mod(y), scale)
      }
    }
    _ =>
      raise EngineError::Internal(
        message="unreachable DECIMAL arithmetic operator",
      )
  }
}

///|
/// The DECIMAL result type of an arithmetic operator, from DuckDB's width/scale rules.
///
/// Oracle-checked against 2.0.1:
/// - addition and subtraction: scale = max(s1,s2), width = max(w1-s1, w2-s2) + scale + 1;
/// - modulo: the same, without the carry digit, and DOUBLE when the width would exceed 38;
/// - multiplication: scale = s1+s2, and a scale above 38 is an out-of-range error rather than a
///   clamped result; the width is w1+w2 capped at 38, except that two operands of at most 18
///   digits with a result scale of at most 17 cap the width at 18 (DuckDB's 64-bit DECIMAL path);
/// - every width is capped at 38, and an integer operand counts as its DECIMAL width
///   (TINYINT 3, SMALLINT 5, INTEGER 10, BIGINT 19, HUGEINT/UHUGEINT 38 at scale 0).
fn decimal_arithmetic_type(
  op : BinaryOp,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  let (w1, s1) = decimal_operand_size(left)
  let (w2, s2) = decimal_operand_size(right)
  let scale = if s1 > s2 { s1 } else { s2 }
  let integer_digits = if w1 - s1 > w2 - s2 { w1 - s1 } else { w2 - s2 }
  match op {
    Multiply => {
      let product_scale = s1 + s2
      if product_scale > 38 {
        raise EngineError::InvalidInput(
          message="needed scale " +
            product_scale.to_string() +
            " to represent the multiplication exactly; DECIMAL supports at most 38",
        )
      }
      // Oracle-checked against 2.0.1, and NOT the plain width sum:
      // - when BOTH operands are at most 18 digits wide (DuckDB's 64-bit DECIMAL width) and the
      //   result scale is at most 17, the result width is capped at 18, so
      //   DECIMAL(18,1) * DECIMAL(18,1) is DECIMAL(18,2) and DECIMAL(18,1) * 2 overflows even
      //   though 18 + 10 = 28 digits would fit the 38-digit maximum;
      // - otherwise the width is the sum, capped at 38.
      // The boundary is the RESULT scale: DECIMAL(18,9) * DECIMAL(9,8) is DECIMAL(18,17) while
      // DECIMAL(18,9) * DECIMAL(9,9) is DECIMAL(27,18). A scale of 60 is an error, not a clamp.
      let raw_width = w1 + w2
      let width = if w1 <= 18 && w2 <= 18 && product_scale <= 17 {
        if raw_width > 18 {
          18
        } else {
          raw_width
        }
      } else if raw_width > 38 {
        38
      } else {
        raw_width
      }
      Decimal(width, product_scale)
    }
    Modulo => {
      // Oracle-checked: a modulo whose exact result type would need more than 38 digits is
      // DOUBLE in DuckDB rather than a width-clamped DECIMAL. DECIMAL(38,0) % DECIMAL(35,35)
      // needs 73 digits, and typeof(...) is DOUBLE in 2.0.1; the exact remainder is not
      // representable in DECIMAL at all.
      let width = integer_digits + scale
      if width > 38 {
        Double
      } else {
        Decimal(width, scale)
      }
    }
    _ => {
      let width = integer_digits + scale + 1
      Decimal(if width > 38 { 38 } else { width }, scale)
    }
  }
}

///|
/// A numeric logical type's DECIMAL shape for the arithmetic width rules.
fn decimal_operand_size(type_ : LogicalType) -> (Int32, Int32) {
  match decimal_operand_shape(type_) {
    Some(shape) => shape
    // The arithmetic rule only runs for a numeric pair; keeping the helper total without
    // changing that contract is why the old fallback is still here.
    None => (38, 0)
  }
}

///|
/// The DECIMAL shape of a type: `(width, scale)` for DECIMAL and the integer family, `None` for
/// a type with no DECIMAL representation. `decimal_division` needs the `None` case to refuse a
/// DOUBLE, FLOAT, VARCHAR or BIGNUM argument by name instead of typing it as a 38-digit DECIMAL.
fn decimal_operand_shape(type_ : LogicalType) -> (Int32, Int32)? {
  match type_ {
    Decimal(width, scale) => Some((width, scale))
    TinyInt | UTinyInt => Some((3, 0))
    SmallInt | USmallInt => Some((5, 0))
    Integer | UInteger => Some((10, 0))
    BigInt => Some((19, 0))
    UBigInt => Some((20, 0))
    HugeInt | UHugeInt => Some((38, 0))
    _ => None
  }
}

///|
/// DuckDB's `%` over DOUBLE: IEEE fmod, with the DIVIDEND's sign kept when the remainder is
/// zero.
///
/// Measured on 2.0.1: `(-1.0) % 1.0` is `-0.0`, not `0.0` (the text is "-0.0" and the value
/// still compares equal to zero). Computing `a - trunc(a/b) * b` loses that sign because the
/// subtraction of two equal values is +0.0 in round-to-nearest, so the zero case is restored
/// from the dividend. A zero divisor answers NaN through the same expression, which is what
/// `mod(1.0, 0.0)` is (measured; integer mod by zero raises instead).
fn double_modulo(a : Double, b : Double) -> Double {
  let remainder = a - (a / b).trunc() * b
  if remainder == 0.0 {
    if a < 0.0 || (a == 0.0 && 1.0 / a < 0.0) {
      -0.0
    } else {
      0.0
    }
  } else {
    remainder
  }
}

///|
/// A BIGNUM result, refused when it no longer fits the type's 8 388 607 data bytes.
///
/// DuckDB's BIGNUM is bounded at 8388607 data bytes and reports a past-bound result as `Out of
/// Range Error: Overflow/Underflow in Bignum Operation. A Bignum can hold max 8388607 data
/// bytes. Current bignum has 8388608 bytes.` (measured on 2.0.1 with
/// `test_all_types(use_large_bignum := true).bignum`). Both the exact `+`/`-` path and SUM go
/// through this check, so a result DuckDB rejects can never come back as a plausible longer
/// integer.
fn bignum_bounded(value : @big.BigInt) -> Scalar raise EngineError {
  let bits = value.abs().bit_length()
  let bytes = (bits + 7) / 8
  if bytes > 8388607 {
    let direction = if value.compare_int(0) < 0 {
      "Underflow"
    } else {
      "Overflow"
    }
    raise EngineError::InvalidInput(
      message=direction +
        " in Bignum Operation. A Bignum can hold max 8388607 data bytes. Current bignum has " +
        bytes.to_string() +
        " bytes.",
    )
  }
  Scalar::Bignum(value)
}
