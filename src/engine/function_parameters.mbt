///|
/// The DECLARED parameter types of the scalar functions whose declaration this engine models.
///
/// Why a table and not a check at each call site: in a function-argument position DuckDB casts
/// an argument -- including an EXECUTE argument, whose parameter type it otherwise defers -- to
/// the type the function DECLARES for that parameter. This engine's scalar registry types each
/// call site on its own and never carried a declaration, so `list_resize`'s size was accepted
/// only for the integer types its rule happened to list. The declaration is now stated once, as
/// data, and the binder applies it (`coerce_declared_arguments`).
///
/// Measured on 2.0.1: `list_resize(list ANY, size UINT64, default ANY)`. The oracle casts every
/// argument whose type reaches UINT64 through its cast matrix -- BOOLEAN, every integer width,
/// FLOAT, DOUBLE, DECIMAL and VARCHAR (`list_resize([1, 2, 3], 1.4)` is `[1]`,
/// `list_resize([1], '1')` is `[1]`) -- and reports
/// `Unimplemented type for cast (DATE -> UBIGINT)` for a type that cannot reach it.
/// `array_resize` is the same function under its other spelling (the oracle's own test loops
/// over both names with identical answers), so it shares the declaration.
///
/// Only the measured function is declared here. A parameter whose declaration is not modelled
/// keeps the prepared layer's named refusal instead of a guessed type (see
/// `prepared.mbt`'s `explain_execute_failure`), because a guessed cast is a wrong value.
fn declared_parameter_type(
  function_name : String,
  index : Int32,
) -> LogicalType? {
  match function_name.to_lower() {
    "list_resize" | "array_resize" =>
      if index == 1 {
        Some(UBigInt)
      } else {
        None
      }
    _ => None
  }
}

///|
/// Whether a type is converted to the declared UINT64 parameter by DuckDB's implicit cast matrix.
///
/// Measured one type at a time on 2.0.1 through `list_resize([1], <value>)`: BOOLEAN, all eight
/// integer widths, FLOAT, DOUBLE, DECIMAL and VARCHAR answer `[1]` (VARCHAR through its text
/// conversion). Every other type is the oracle's own `Unimplemented type for cast (<type> ->
/// UBIGINT)` conversion error, so it keeps this engine's ordinary binder rejection: both sides
/// reject the call, and no `statement error` step can turn into a phantom pass.
fn casts_to_declared_unsigned_size(ty : LogicalType) -> Bool {
  match ty {
    Boolean
    | TinyInt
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
    | Decimal(_, _)
    | Varchar => true
    _ => false
  }
}

///|
/// Whether `ty` is acceptable where a function declares its size parameter UINT64.
///
/// This is the declaration's acceptance rule for the type-ONLY inference path (`scalar_type`,
/// used before an expression has bound arguments): the types the implicit matrix converts, plus
/// an untyped NULL, which the oracle accepts and answers as the empty list. The binder inserts
/// the actual cast (`coerce_declared_arguments`); this predicate only says which types the
/// declaration converts.
fn accepted_by_declared_unsigned_size(ty : LogicalType) -> Bool {
  match ty {
    Null | Unknown => true
    other => casts_to_declared_unsigned_size(other)
  }
}

///|
/// Apply a function's DECLARED parameter types to its bound arguments.
///
/// An argument whose own type the declaration's implicit cast converts is wrapped in a CAST to
/// the declared type; every other argument is left exactly as bound, so the function's own
/// arity/type rule still decides (and reports the rejection the oracle reports for a type that
/// cannot reach the declared type). An untyped NULL is left alone: it is already the value the
/// oracle passes for a NULL argument, and the function's rule accepts it.
fn coerce_declared_arguments(
  function_name : String,
  args : Array[BoundExpr],
) -> Array[BoundExpr] {
  let coerced : Array[BoundExpr] = []
  for i, argument in args {
    match declared_parameter_type(function_name, i) {
      Some(declared) => {
        // Only the UINT64 declaration exists in the table today; the cast conversion below is
        // that declaration's implicit matrix. A declaration added later without its own matrix
        // is left un-cast rather than converted by the wrong rule.
        let converts = declared == UBigInt &&
          casts_to_declared_unsigned_size(argument.bound_type())
        if argument.bound_type() == declared || !converts {
          coerced.push(argument)
        } else {
          coerced.push(BCast(argument, declared))
        }
      }
      None => coerced.push(argument)
    }
  }
  coerced
}
