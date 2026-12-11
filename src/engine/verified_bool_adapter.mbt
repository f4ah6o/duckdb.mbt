///|
priv struct VBoolColumnView {
  values : FixedArray[Bool]
  validity : ValidityBitmap
  offset : Int32
}

///|
priv struct VBoolBatchView {
  columns : Array[VBoolColumnView]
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
) -> VBoolExpr? raise EngineError {
  match expr {
    BColumn(i, Boolean) => {
      for slot = 0; slot < slots.length(); slot = slot + 1 {
        if slots[slot] == i {
          return Some(VCol(slot))
        }
      }
      let slot = slots.length()
      slots.push(i)
      Some(VCol(slot))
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
      match vbool_lower(child, slots) {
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
      let left = vbool_lower(a, slots)
      let right = vbool_lower(b, slots)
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
/// Validate metadata before any row reads, including for empty batches. Flat is
/// currently the only ColumnKind; a non-Bool flat payload is corrupt, not an
/// alternative encoding. Match the kind exhaustively so new encodings require review.
fn vbool_batch(
  rel : Relation,
  slots : Array[Int32],
) -> VBoolBatchView raise EngineError {
  if rel.row_count < 0 ||
    rel.columns.length() != rel.types.length() ||
    rel.names.length() != rel.types.length() {
    raise EngineError::Internal(message="invalid boolean batch shape")
  }
  let columns : Array[VBoolColumnView] = []
  for i in slots {
    if i < 0 || i >= rel.columns.length() || rel.types[i] != Boolean {
      raise EngineError::Internal(
        message="invalid bound boolean column reference",
      )
    }
    let c = rel.columns[i]
    if c.logical_type != Boolean || c.length != rel.row_count || c.offset < 0 {
      raise EngineError::Internal(message="invalid boolean column metadata")
    }
    let Flat(data) = c.kind
    match data {
      Bool(values) => {
        let n = values.length()
        let words = n / 64 + (if n % 64 == 0 { 0 } else { 1 })
        if c.validity.length != n ||
          c.validity.words.length() != words ||
          c.offset > n ||
          c.length > n - c.offset {
          raise EngineError::Internal(
            message="invalid boolean payload or validity extent",
          )
        }
        columns.push({ values, validity: c.validity, offset: c.offset, })
      }
      _ => raise EngineError::Internal(message="invalid flat boolean payload")
    }
  }
  { columns, row_count: rel.row_count, }
}

///|
let filter_route_hook : Ref[((Bool) -> Unit)?] = { val: None, }

///|
priv struct PreparedFilter {
  predicate : BoundExpr
  slots : Array[Int32]
  lowered : VBoolExpr?
}

///|
fn prepare_filter(predicate : BoundExpr) -> PreparedFilter raise EngineError {
  let slots = []
  let lowered = vbool_lower(predicate, slots)
  { predicate, slots, lowered, }
}

///|
/// No subtree is executed by the kernel unless the entire predicate lowered.
/// In particular a failing cast behind a guard stays in the short-circuit evaluator.
fn filter_rows(
  rel : Relation,
  predicate : BoundExpr,
) -> Array[Int32] raise EngineError {
  prepare_filter(predicate).select(rel)
}

///|
fn PreparedFilter::select(
  self : PreparedFilter,
  rel : Relation,
  eager_fallback~ : Bool = false,
) -> Array[Int32] raise EngineError {
  check_active_cancel()
  // Even an unsupported sibling cannot make an out-of-range boolean reference
  // safe for the fallback evaluator. Validate discovered slots on both routes.
  let batch = vbool_batch(rel, self.slots)
  match self.lowered {
    Some(expr) => {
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
    None => {
      if filter_route_hook.val is Some(record) {
        record(false)
      }
      let mask = if eager_fallback {
        eval_bound(rel, self.predicate)
      } else {
        eval_filter_predicate(rel, self.predicate)
      }
      check_active_cancel()
      keep_true_rows(mask)
    }
  }
}
