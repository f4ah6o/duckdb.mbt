///|
let arith_route_hook : Ref[((Bool, Bool) -> Unit)?] = { val: None, }

///|
priv struct CheckedArithmetic {
  op : VArithOp
  lhs : VIntAtom
  rhs : VIntAtom
  slots : Array[Int32]
}

///|
fn varith_literal(expr : BoundExpr) -> Int32? {
  match expr {
    BLiteral(Int(v), Integer) if v >= -2147483648L && v <= 2147483647L =>
      Some(v.to_int())
    _ => None
  }
}

///|
fn varith_atom(expr : BoundExpr, slots : Array[Int32]) -> VIntAtom? {
  match expr {
    BColumn(i, Integer) => Some(VICol(vbool_slot(slots, i)))
    _ => varith_literal(expr).map(fn(v) { VILit(v) })
  }
}

///|
fn varith_lower(expr : BoundExpr) -> CheckedArithmetic? {
  guard expr is BBinary(op, a, b, Integer) else { return None }
  let op : VArithOp = match op {
    Add => VAAdd
    Subtract => VASub
    Multiply => VAMul
    _ => return None
  }
  let slots = []
  guard varith_atom(a, slots) is Some(lhs) else { return None }
  guard varith_atom(b, slots) is Some(rhs) else { return None }
  Some({ op, lhs, rhs, slots, })
}

///|
fn CheckedArithmetic::value(
  self : CheckedArithmetic,
  batch : VBoolBatchView,
  row : Int32,
) -> Int32? raise EngineError {
  if row % cancel_check_interval == 0 {
    check_active_cancel()
  }
  match
    varith_eval(
      self.op,
      vbool_int_atom(self.lhs, batch, row),
      vbool_int_atom(self.rhs, batch, row),
    ) {
    VAValue(v) => Some(v)
    VANull => None
    VAOverflow =>
      raise EngineError::InvalidInput(
        message="out of range: integer arithmetic on INTEGER",
      )
  }
}

///|
fn varith_project(rel : Relation, expr : BoundExpr) -> Column raise EngineError {
  guard varith_lower(expr) is Some(arith) else {
    if arith_route_hook.val is Some(record) {
      record(false, false)
    }
    return eval_bound(rel, expr)
  }
  check_active_cancel()
  let batch = vbool_batch(rel, [], arith.slots)
  if arith_route_hook.val is Some(record) {
    record(false, true)
  }
  let values = FixedArray::make(rel.row_count, 0)
  let validity = ValidityBitmap::all_valid(rel.row_count)
  for i = 0; i < rel.row_count; i = i + 1 {
    match arith.value(batch, i) {
      Some(v) => values[i] = v
      None => validity.set(i, false)
    }
  }
  Column::from_data_with_validity(Integer, Int32(values), validity)
}

///|
// Intentionally not part of recursive vbool_lower: arithmetic can raise.
fn varith_filter(expr : BoundExpr) -> PreparedFilter? {
  guard expr is BBinary(op, a, b, Boolean) else { return None }
  let cmp : VCmpOp = match op {
    Eq => VEq
    NotEq => VNe
    Lt => VLt
    LtEq => VLe
    Gt => VGt
    GtEq => VGe
    _ => return None
  }
  match (varith_literal(a), varith_literal(b)) {
    (Some(v), _) =>
      varith_lower(b).map(fn(arith) { Arithmetic(arith, cmp, v, true) })
    (_, Some(v)) =>
      varith_lower(a).map(fn(arith) { Arithmetic(arith, cmp, v, false) })
    _ => None
  }
}
