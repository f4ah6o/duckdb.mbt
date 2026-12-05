///|
/// Bitwise scalar functions: `bit_count(x)` and `xor(a, b)`.
///
/// Both are DuckDB's bit operations over the INTEGER family and both were refused by name
/// before this file existed. The rules below are oracle-checked against 2.0.1:
///
/// * `bit_count` counts the ONE bits of the value's representation at its TYPE's width. A
///   negative TINYINT therefore counts 8 bits (bit_count(-59::TINYINT) is 4, not 60), which is
///   why the argument's TYPE is needed and not just the value: the evaluator passes the
///   argument types beside the result type, because the boxed Int64 of -59 is the same whatever
///   width the column declared. The corpus pins bit_count(-517::SMALLINT) at 14 and
///   bit_count(-148873535527910577765226390751398592512::HUGEINT) at 2.
/// * `bit_count`'s result is TINYINT for every width up to BIGINT and SMALLINT for HUGEINT --
///   the width's count cannot exceed 128 and TINYINT stops at 127. Unsigned narrower types are
///   accepted by the pin (bit_count(200::UTINYINT) is 3) and answer the same TINYINT; UHUGEINT
///   has no overload and stays a binder error.
/// * `xor` is a two-argument INTEGER function whose result type is the promoted operand type
///   (xor(1::TINYINT, 3::SMALLINT) is a SMALLINT). It is exact two's-complement XOR at the
///   RESULT width, so a 128-bit result is normalised back into the signed or unsigned range:
///   `@big.BigInt` is unbounded, and lxor of positive values can set bit 127.

///|
/// Storage width in bits of an integer type, or 0 when the type has no bitwise representation.
///
/// Distinct from `integer_bit_width` in operators.mbt: that one encodes the operator promotion
/// ladder and leaves the narrow unsigned types out, while `bit_count` accepts every integer
/// width. UBigInt is listed as 128 because its payload is the 128-bit one (the value is below
/// 2^64, so the upper half is zero and does not change the count).
fn bit_count_width(type_ : LogicalType) -> Int32 {
  match type_ {
    TinyInt | UTinyInt => 8
    SmallInt | USmallInt => 16
    Integer | UInteger => 32
    BigInt => 64
    HugeInt | UHugeInt | UBigInt => 128
    _ => 0
  }
}

///|
/// The number of one bits of `value` in a `width`-bit two's-complement representation.
///
/// A negative value is counted as width minus the ones of `|value|-1`: its representation is
/// the complement of that magnitude-1 pattern. The magnitude is computed in UInt64, so
/// INT64_MIN (where `-value` would overflow) is handled instead of trapping.
fn bit_count_of(value : Scalar, width : Int32) -> Scalar raise EngineError {
  match value {
    Null => Scalar::Null
    Int(v) =>
      if v < 0L {
        let magnitude_minus_one = 0UL - v.reinterpret_as_uint64() - 1UL
        Scalar::Int((width - magnitude_minus_one.popcnt()).to_int64())
      } else {
        Scalar::Int(v.reinterpret_as_uint64().popcnt().to_int64())
      }
    HugeInt(v) | UHugeInt(v) => {
      let low = v.to_uint64()
      let high = v.shr(64).to_uint64()
      Scalar::Int((low.popcnt() + high.popcnt()).to_int64())
    }
    _ =>
      raise EngineError::Internal(
        message="bit_count was bound with a non-integer value",
      )
  }
}

///|
/// An integer scalar as an exact BigInt, for the 128-bit XOR path.
fn xor_operand_bigint(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    Int(v) => @big.BigInt::from_int64(v)
    HugeInt(v) | UHugeInt(v) => v
    _ =>
      raise EngineError::Internal(
        message="xor was bound with a non-integer value",
      )
  }
}

///|
/// The signed range of a 128-bit two's-complement value: BigInt's lxor is exact but unbounded,
/// so a result at or above 2^127 denotes the negative value `result - 2^128`.
fn normalize_signed_128(value : @big.BigInt) -> @big.BigInt {
  let half = @big.BigInt::from_int(1).shl(127)
  if value.compare(half) >= 0 {
    value - @big.BigInt::from_int(1).shl(128)
  } else {
    value
  }
}

///|
/// The unsigned range of a 128-bit representation: a negative BigInt denotes `value + 2^128`.
fn normalize_unsigned_128(value : @big.BigInt) -> @big.BigInt {
  if value.compare(@big.BigInt::from_int(0)) < 0 {
    value + @big.BigInt::from_int(1).shl(128)
  } else {
    value
  }
}

///|
/// `xor(left, right)` at the binder's result type.
///
/// Below 128 bits the payload is a sign-extended Int64 and XOR is exact for any mix of signed
/// widths (the high bits are copies of the sign bit, so they agree with the narrower result).
/// At 128 bits the value is a BigInt and the result is normalised back into 128 bits.
fn xor_scalar(
  left : Scalar,
  right : Scalar,
  result_type : LogicalType,
) -> Scalar raise EngineError {
  if left.is_null() || right.is_null() {
    return Scalar::Null
  }
  if bit_count_width(result_type) == 128 {
    let raw = xor_operand_bigint(left).lxor(xor_operand_bigint(right))
    if result_type == UHugeInt || result_type == UBigInt {
      Scalar::UHugeInt(normalize_unsigned_128(raw))
    } else {
      Scalar::HugeInt(normalize_signed_128(raw))
    }
  } else {
    match (left, right) {
      (Int(a), Int(b)) => Scalar::Int(a ^ b)
      _ =>
        raise EngineError::Internal(
          message="xor was bound with values that do not share a 64-bit payload",
        )
    }
  }
}
