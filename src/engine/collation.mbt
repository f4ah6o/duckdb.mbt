///|
/// The internal AST name of a `COLLATE` clause.
///
/// It starts with NUL, which no SQL identifier can contain, so a user function named `collate`
/// cannot be mistaken for this node. The clause is encoded as a `Call` rather than a new `Expr`
/// variant so every existing walker (aggregates, unnest, subqueries, equivalence) sees an
/// ordinary expression and no second traversal has to be maintained.
let collate_node_name : String = "\u{0}collate"

///|
/// Split a dotted collation name into its segments (`NOCASE.NFC` -> `NOCASE`, `NFC`).
fn collation_segments(name : String) -> Array[String] {
  let segments : Array[String] = []
  let mut rest = name
  while true {
    match rest.find(".") {
      Some(index) => {
        segments.push(rest[:index].to_owned())
        rest = rest[index + 1:].to_owned()
      }
      None => {
        segments.push(rest)
        break
      }
    }
  }
  segments
}

///|
/// The normalisation functions a collation applies, in written order, or a Catalog error for a
/// name the pinned oracle does not have.
///
/// Measured on 2.0.1: the built-in collations are exactly NOCASE, NOACCENT and NFC (NFD, NFKC,
/// NFKD and every other spelling answer `Catalog Error: Collation with name ... does not
/// exist!`). NOCASE compares with the oracle's SIMPLE LOWERCASE mapping (the same table
/// `lower()` uses: `'İ'` folds to `'i'`, `'ẞ'` to `'ß'`, `'Σ'` compares equal to `'σ'` but not
/// to final `'ς'`, and `'ß'` does not equal `'SS'`). NOACCENT strips accents WITHOUT changing
/// case (`'Ä'` equals `'A'`, `'a'` does not). NFC composes with `nfc_normalize`.
fn collation_steps(name : String) -> Array[String] raise EngineError {
  let steps : Array[String] = []
  for segment in collation_segments(name) {
    let lower = segment.to_lower()
    let function_name = match lower {
      "nocase" => "lower"
      "nfc" => "nfc_normalize"
      "noaccent" => "strip_accents"
      _ =>
        raise EngineError::Catalog(
          message="Collation with name " + lower + " does not exist!",
        )
    }
    steps.push(function_name)
  }
  steps
}

///|
/// The operand and name of a top-level `expr COLLATE name`, if this expression is one.
fn collation_top(expr : Expr) -> (Expr, String)? {
  match expr {
    Call(name~, args~, named~) =>
      if name == collate_node_name && named.length() == 0 && args.length() == 2 {
        match args[1] {
          Literal(value=String(collation), ..) => Some((args[0], collation))
          _ => None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// The collation a top-level `COLLATE` clause names, if any.
fn collation_name_of(expr : Expr) -> String? raise EngineError {
  match collation_top(expr) {
    Some((_, name)) => Some(name)
    // DuckDB's collation is part of the VALUE's type, so `||` carries it: the measured
    // `'a' || 'B' COLLATE NOCASE = 'Ab'` is true because the concatenation inherits the
    // collation. Two different collations in one concatenation are the same Binder error as
    // two different collations in one comparison.
    None =>
      match expr {
        Binary(op=Concat, left~, right~) =>
          match (collation_name_of(left), collation_name_of(right)) {
            (None, None) => None
            (Some(name), None) => Some(name)
            (None, Some(name)) => Some(name)
            (Some(a), Some(b)) =>
              if a.to_lower() != b.to_lower() {
                raise EngineError::Binder(
                  message="Cannot combine types with different collation!",
                )
              } else {
                Some(a)
              }
          }
        _ => None
      }
  }
}

///|
/// The expression with its top-level `COLLATE` clause removed. A collation changes comparison,
/// not the stored value, so this is what a projected collated value evaluates to.
fn strip_collation(expr : Expr) -> Expr {
  match collation_top(expr) {
    Some((inner, _)) => strip_collation(inner)
    None =>
      match expr {
        // The collation a concatenation inherited is removed from both operands, so the
        // enclosing comparison normalises the whole concatenated value once.
        Binary(op=Concat, left~, right~) =>
          Binary(
            op=Concat,
            left=strip_collation(left),
            right=strip_collation(right),
          )
        _ => expr
      }
  }
}

///|
/// Apply a collation's normalisation chain to an expression, in written order.
fn apply_collation(expr : Expr, name : String) -> Expr raise EngineError {
  let steps = collation_steps(name)
  let mut result = strip_collation(expr)
  for step in steps {
    result = Call(name=step, args=[result], named=[])
  }
  result
}

///|
/// The normalised GROUP BY / ORDER BY key for an expression: `s COLLATE NOCASE` groups and
/// sorts by `lower(s)`, while the projected value stays the first original row's `s`.
fn collation_key_expr(expr : Expr) -> Expr raise EngineError {
  match collation_top(expr) {
    Some((inner, name)) => apply_collation(inner, name)
    None => expr
  }
}

///|
/// Whether any COLLATE clause appears anywhere in an expression.
///
/// HASH is the one scalar function whose VALUE would change under a collation: 2.0.1 pushes
/// the collation into the argument and hashes the normalised text, so hash('A' COLLATE
/// NOCASE) equals hash('a'). This engine does not push a collation into HASH, so a call with
/// one is refused by name in the binder instead of answering hash('A') -- a different value
/// under the same name.
fn expr_contains_collation(expr : Expr) -> Bool {
  match collation_top(expr) {
    Some(_) => true
    None => {
      let mut found = false
      for child in expression_children(expr) {
        if expr_contains_collation(child) {
          found = true
        }
      }
      found
    }
  }
}

///|
/// Whether a binary operator is a comparison whose operands share one collation.
fn collation_comparison_op(op : BinaryOp) -> Bool {
  match op {
    Eq | NotEq | Lt | LtEq | Gt | GtEq => true
    _ => false
  }
}

///|
/// Comparison operators written as quoted function calls, plus the LIKE family: DuckDB applies
/// a collation written on either operand to both sides (measured: `'A' LIKE 'a' COLLATE NOCASE`
/// is true while `'A' LIKE 'a'` is false), so they propagate the same way as `=`.
fn collation_comparison_call(name : String) -> Bool {
  match name.to_lower() {
    "=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=" => true
    "is distinct from" | "is not distinct from" => true
    "like operator" | "ilike operator" | "glob operator" => true
    _ => false
  }
}

///|
/// Rewrite two comparison operands so both are normalised through the one collation they name.
///
/// Two DIFFERENT collations are DuckDB's Binder Error (`Cannot combine types with different
/// collation!`), not a silent choice of one side.
fn collation_operands(
  left : Expr,
  right : Expr,
) -> (Expr, Expr) raise EngineError {
  let left_name = collation_name_of(left)
  let right_name = collation_name_of(right)
  match (left_name, right_name) {
    (None, None) => (left, right)
    (Some(a), Some(b)) =>
      if a.to_lower() != b.to_lower() {
        raise EngineError::Binder(
          message="Cannot combine types with different collation!",
        )
      } else {
        (apply_collation(left, a), apply_collation(right, a))
      }
    (Some(a), None) => (apply_collation(left, a), apply_collation(right, a))
    (None, Some(b)) => (apply_collation(left, b), apply_collation(right, b))
  }
}

///|
/// Rewrite an expression whose comparison propagates a collation, or `None` when it names none.
///
/// This runs before the binder's ordinary cases: after it, no `COLLATE` remains on the operands
/// and the existing comparison rules (coercion, three-valued logic, LIKE) run unchanged on the
/// normalised operands.
fn rewrite_collated_comparison(expr : Expr) -> Expr? raise EngineError {
  match expr {
    Binary(op~, left~, right~) =>
      if collation_comparison_op(op) {
        match (collation_name_of(left), collation_name_of(right)) {
          (None, None) => None
          _ => {
            let (new_left, new_right) = collation_operands(left, right)
            Some(Binary(op~, left=new_left, right=new_right))
          }
        }
      } else {
        None
      }
    IsDistinct(expr~, other~, negated~) =>
      match (collation_name_of(expr), collation_name_of(other)) {
        (None, None) => None
        _ => {
          let (new_expr, new_other) = collation_operands(expr, other)
          Some(IsDistinct(expr=new_expr, other=new_other, negated~))
        }
      }
    Call(name~, args~, named~) =>
      if collation_comparison_call(name) && args.length() >= 2 {
        match (collation_name_of(args[0]), collation_name_of(args[1])) {
          (None, None) => None
          _ => {
            let (new_left, new_right) = collation_operands(args[0], args[1])
            let new_args : Array[Expr] = [new_left, new_right]
            for i = 2; i < args.length(); i = i + 1 {
              new_args.push(args[i])
            }
            Some(Call(name~, args=new_args, named~))
          }
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// Normalise a written GROUP BY list: every key that carries a collation groups by its
/// normalised value, which is what makes `GROUP BY s COLLATE NOCASE` put 'a' and 'A' in one
/// group while the projected value stays the first row's 'a'.
fn collation_group_keys(groups : Array[Expr]) -> Array[Expr] raise EngineError {
  let keys : Array[Expr] = []
  for group in groups {
    keys.push(collation_key_expr(group))
  }
  keys
}

///|
/// Refuse `SELECT DISTINCT` over a collated expression by name.
///
/// DuckDB deduplicates by the collated value (`DISTINCT s COLLATE NOCASE` over 'A','a' is one
/// row), while this engine's distinct operator compares the projected values; answering the
/// binary-collation rows would be a plausible wrong answer, so the shape is refused.
fn reject_collated_distinct(
  items : Array[SelectItem],
) -> Unit raise EngineError {
  for item in items {
    match item {
      Item(expr~, ..) =>
        match collation_name_of(expr) {
          Some(_) =>
            raise EngineError::NotSupported(
              feature="SELECT DISTINCT with COLLATE",
              detail="DuckDB deduplicates by the collated value; this engine deduplicates the projected value and would answer the binary-collation rows instead",
            )
          None => ()
        }
      Star | StarExpr(..) => ()
    }
  }
}
