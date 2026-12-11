///|
priv struct VFilterColumnView[T] {
  values : FixedArray[T]
  validity : ValidityBitmap
  offset : Int32
}

///|
priv struct VBoolBatchView {
  columns : Array[VFilterColumnView[Bool]]
  integers : Array[VFilterColumnView[Int32]]
  row_count : Int32
}

///|
fn vbool_read(batch : VBoolBatchView, slot : Int32, row : Int32) -> VTri {
  let col = batch.columns[slot]
  let pos = col.offset + row
  if !col.validity.is_valid(pos) {
    VU
  } else if col.values[pos] {
    VT
  } else {
    VF
  }
}

///|
fn vbool_read_int(batch : VBoolBatchView, slot : Int32, row : Int32) -> Int32? {
  let col = batch.integers[slot]
  let pos = col.offset + row
  if col.validity.is_valid(pos) {
    Some(col.values[pos])
  } else {
    None
  }
}

///|
fn vbool_slot(slots : Array[Int32], index : Int32) -> Int32 {
  for i = 0; i < slots.length(); i = i + 1 {
    if slots[i] == index {
      return i
    }
  }
  let i = slots.length()
  slots.push(index)
  i
}

///|
/// The binder accepts untyped NULL as a boolean operand, but never an arbitrary
/// non-boolean child of a logical connective (numeric WHERE coercion is a cast).
fn vbool_check_operand(expr : BoundExpr) -> Unit raise EngineError {
  let ty = expr.bound_type()
  if ty != Boolean && ty != Null {
    raise EngineError::Internal(message="non-boolean bound logical operand")
  }
}

///|
fn vbool_lower(
  expr : BoundExpr,
  slots : Array[Int32],
  int_slots : Array[Int32],
) -> VBoolExpr? raise EngineError {
  match expr {
    BColumn(i, Boolean) => Some(VCol(vbool_slot(slots, i)))
    BBinary(op, a, b, Boolean) if op != And && op != Or => {
      let cmp : VCmpOp = match op {
        Eq => VEq
        NotEq => VNe
        Lt => VLt
        LtEq => VLe
        Gt => VGt
        GtEq => VGe
        _ => return None
      }
      let (i, v, reversed) = match (a, b) {
        (BColumn(i, Integer), BLiteral(Int(v), Integer)) => (i, v, false)
        (BLiteral(Int(v), Integer), BColumn(i, Integer)) => (i, v, true)
        _ => return None
      }
      if v < -2147483648L || v > 2147483647L {
        return None
      }
      let col = VIntAtom::VICol(vbool_slot(int_slots, i))
      let lit = VIntAtom::VILit(v.to_int())
      Some(if reversed { VCmp(cmp, lit, col) } else { VCmp(cmp, col, lit) })
    }
    BLiteral(Bool(b), Boolean) => Some(VLit(if b { VT } else { VF }))
    BLiteral(Null, Boolean) | BLiteral(Null, Null) => Some(VLit(VU))
    BLiteral(_, Boolean) | BLiteral(_, Null) | BLiteral(Bool(_), _) =>
      raise EngineError::Internal(message="invalid bound boolean literal")
    BUnary(Not, child, ty) => {
      if ty != Boolean {
        raise EngineError::Internal(message="invalid bound NOT result type")
      }
      vbool_check_operand(child)
      match vbool_lower(child, slots, int_slots) {
        Some(x) => Some(VNot(x))
        None => None
      }
    }
    BBinary(op, a, b, ty) if op == And || op == Or => {
      if ty != Boolean {
        raise EngineError::Internal(
          message="invalid bound conjunction result type",
        )
      }
      vbool_check_operand(a)
      vbool_check_operand(b)
      let left = vbool_lower(a, slots, int_slots)
      let right = vbool_lower(b, slots, int_slots)
      match (left, right) {
        (Some(l), Some(r)) =>
          Some(if op == And { VAnd(l, r) } else { VOr(l, r) })
        _ => None
      }
    }
    _ => None
  }
}

///|
fn vbool_column(
  rel : Relation,
  i : Int32,
  ty : LogicalType,
) -> Column raise EngineError {
  if i < 0 || i >= rel.columns.length() || rel.types[i] != ty {
    raise EngineError::Internal(
      message="invalid verified filter column reference",
    )
  }
  let c = rel.columns[i]
  if c.logical_type != ty || c.length != rel.row_count || c.offset < 0 {
    raise EngineError::Internal(
      message="invalid verified filter column metadata",
    )
  }
  c
}

///|
fn[T] vbool_view(
  c : Column,
  values : FixedArray[T],
) -> VFilterColumnView[T] raise EngineError {
  let n = values.length()
  let words = n / 64 + (if n % 64 == 0 { 0 } else { 1 })
  if c.validity.length != n ||
    c.validity.words.length() != words ||
    c.offset > n ||
    c.length > n - c.offset {
    raise EngineError::Internal(
      message="invalid verified filter payload or validity extent",
    )
  }
  { values, validity: c.validity, offset: c.offset, }
}

///|
fn vbool_batch(
  rel : Relation,
  slots : Array[Int32],
  int_slots : Array[Int32],
) -> VBoolBatchView raise EngineError {
  if rel.row_count < 0 ||
    rel.columns.length() != rel.types.length() ||
    rel.names.length() != rel.types.length() {
    raise EngineError::Internal(message="invalid verified filter batch shape")
  }
  let columns = []
  for i in slots {
    let c = vbool_column(rel, i, Boolean)
    let Flat(data) = c.kind
    guard data is Bool(values) else {
      raise EngineError::Internal(message="invalid flat boolean payload")
    }
    columns.push(vbool_view(c, values))
  }
  let integers = []
  for i in int_slots {
    let c = vbool_column(rel, i, Integer)
    let Flat(data) = c.kind
    guard data is Int32(values) else {
      raise EngineError::Internal(message="invalid flat INTEGER payload")
    }
    integers.push(vbool_view(c, values))
  }
  { columns, integers, row_count: rel.row_count, }
}

///|
let filter_route_hook : Ref[((Bool) -> Unit)?] = { val: None, }

///|
priv enum PreparedFilter {
  Arithmetic(CheckedArithmetic, VCmpOp, Int32, Bool)
  Verified(VBoolExpr, Array[Int32], Array[Int32])
  Fallback(BoundExpr)
}

///|
fn prepare_filter(
  predicate : BoundExpr,
  arithmetic~ : Bool = false,
) -> PreparedFilter raise EngineError {
  if arithmetic {
    if varith_filter(predicate) is Some(filter) {
      return filter
    }
    if arith_route_hook.val is Some(record) {
      record(true, false)
    }
  }
  let slots = []
  let int_slots = []
  match vbool_lower(predicate, slots, int_slots) {
    Some(expr) => Verified(expr, slots, int_slots)
    None => Fallback(predicate)
  }
}

///|
/// No subtree is executed by the kernel unless the entire predicate lowered.
/// In particular a failing cast behind a guard stays in the short-circuit evaluator.
fn filter_rows(
  rel : Relation,
  predicate : BoundExpr,
) -> Array[Int32] raise EngineError {
  prepare_filter(predicate, arithmetic=true).select(rel)
}

///|
fn PreparedFilter::select(
  self : PreparedFilter,
  rel : Relation,
  eager_fallback~ : Bool = false,
) -> Array[Int32] raise EngineError {
  check_active_cancel()
  match self {
    Arithmetic(arith, cmp, literal, reversed) => {
      let batch = vbool_batch(rel, [], arith.slots)
      if arith_route_hook.val is Some(record) {
        record(true, true)
      }
      let rows = []
      for i = 0; i < rel.row_count; i = i + 1 {
        let value = arith.value(batch, i)
        let verdict = varith_cmp(cmp, reversed, value, literal)
        if verdict is VT {
          rows.push(i)
        }
      }
      rows
    }
    Verified(expr, slots, int_slots) => {
      let batch = vbool_batch(rel, slots, int_slots)
      if filter_route_hook.val is Some(record) {
        record(true)
      }
      let out = []
      let mut start = 0
      while start < batch.row_count {
        if start != 0 {
          check_active_cancel()
        }
        let end = if batch.row_count - start > cancel_check_interval {
          start + cancel_check_interval
        } else {
          batch.row_count
        }
        vbool_select_range(expr, batch, start, end, out)
        start = end
      }
      out
    }
    Fallback(predicate) => {
      if filter_route_hook.val is Some(record) {
        record(false)
      }
      let mask = if eager_fallback {
        eval_bound(rel, predicate)
      } else {
        eval_filter_predicate(rel, predicate)
      }
      check_active_cancel()
      keep_true_rows(mask)
    }
  }
}
