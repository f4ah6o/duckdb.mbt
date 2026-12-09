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
/// The collation two comparison operands must be normalised through, or `None` when the
/// comparison stays binary.
///
/// An explicit `COLLATE` on either operand decides, and two DIFFERENT collations are DuckDB's
/// Binder Error (`Cannot combine types with different collation!`), not a silent choice of one
/// side. When neither operand names one, the SESSION's default collation decides instead --
/// but only for a pair of plain VARCHARs, which is the type the default is a property of
/// (measured on 2.0.1: `SET default_collation='nocase'` makes `'a' = 'A'`, `'a' IN ('A')` and
/// `"="('a','A')` true, while `1 = 1` is untouched).
///
/// A nested VARCHAR (a VARCHAR inside a LIST/STRUCT/MAP/TUPLE/ARRAY) is refused by name: its
/// comparison would have to fold every nested element, and the nested rules here are binary.
fn collation_operands(
  schema : Schema,
  left : Expr,
  right : Expr,
) -> (Expr, Expr)? raise EngineError {
  let left_name = collation_name_of(left)
  let right_name = collation_name_of(right)
  match (left_name, right_name) {
    (None, None) =>
      match session_default_collation() {
        None => None
        Some(name) => {
          // The operand types decide whether the default applies at all. Binding them (rather
          // than inferring from a schema-only relation) keeps a QUALIFIED column resolvable:
          // `infer_expr_type` drops the scope's origins, so `a.s` beside `b.s` would look
          // ambiguous there.
          let left_type = bind_expr(schema, left).bound_type()
          let right_type = bind_expr(schema, right).bound_type()
          if left_type == Varchar && right_type == Varchar {
            if expr_contains_collation(left) || expr_contains_collation(right) {
              // An explicit COLLATE deeper inside an operand is not visible as a top-level
              // collation, but it decides that operand's value; folding the session default on
              // top of it would combine two collations silently. The composition is refused.
              raise EngineError::NotSupported(
                feature="COLLATE nested inside a VARCHAR comparison under SET default_collation",
                detail="the explicit collation applies to a subexpression and the session default would also apply to the comparison; this engine will not silently combine two collations",
              )
            }
            Some((apply_collation(left, name), apply_collation(right, name)))
          } else if (left_type != Varchar && type_contains_varchar(left_type)) ||
            (right_type != Varchar && type_contains_varchar(right_type)) {
            // A nested VARCHAR on EITHER side would compare through the binary nested rule;
            // a plain VARCHAR beside a non-VARCHAR is ordinary coercion (`'1' = 1`), which the
            // collation does not decide.
            raise nested_varchar_refusal("a comparison")
          } else {
            None
          }
        }
      }
    (Some(a), Some(b)) =>
      if a.to_lower() != b.to_lower() {
        raise EngineError::Binder(
          message="Cannot combine types with different collation!",
        )
      } else {
        Some((apply_collation(left, a), apply_collation(right, a)))
      }
    (Some(a), None) =>
      Some((apply_collation(left, a), apply_collation(right, a)))
    (None, Some(b)) =>
      Some((apply_collation(left, b), apply_collation(right, b)))
  }
}

///|
/// Rewrite an expression whose comparison propagates a collation, or `None` when it names none.
///
/// This runs before the binder's ordinary cases: after it, no `COLLATE` remains on the operands
/// and the existing comparison rules (coercion, three-valued logic, LIKE) run unchanged on the
/// normalised operands. The SESSION's `default_collation` is the other source of the one
/// collation a comparison propagates, so a session that sets it rewrites the same way.
fn rewrite_collated_comparison(
  schema : Schema,
  expr : Expr,
) -> Expr? raise EngineError {
  match expr {
    Binary(op~, left~, right~) =>
      if collation_comparison_op(op) {
        match collation_operands(schema, left, right) {
          Some((new_left, new_right)) =>
            Some(Binary(op~, left=new_left, right=new_right))
          None => None
        }
      } else {
        None
      }
    IsDistinct(expr~, other~, negated~) =>
      match collation_operands(schema, expr, other) {
        Some((new_expr, new_other)) =>
          Some(IsDistinct(expr=new_expr, other=new_other, negated~))
        None => None
      }
    Call(name~, args~, named~) =>
      if collation_comparison_call(name) && args.length() >= 2 {
        match collation_operands(schema, args[0], args[1]) {
          Some((new_left, new_right)) => {
            let new_args : Array[Expr] = [new_left, new_right]
            for i = 2; i < args.length(); i = i + 1 {
              new_args.push(args[i])
            }
            Some(Call(name~, args=new_args, named~))
          }
          None => None
        }
      } else {
        None
      }
    _ => None
  }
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

///|
/// Refuse an ORDER BY over a select list whose item names an explicit `COLLATE`, under a
/// session default collation.
///
/// The explicit collation is part of the projected VALUE's type in DuckDB, so its own collation
/// -- not the session default -- decides how that column sorts. This engine's type model has no
/// collation, so a positional or named key over such a column would silently take the session
/// default and sort differently. Only the combination is refused: an explicit collation with no
/// session default works, and so does a session default over an uncollated select list.
fn reject_collated_order_by_items(
  items : Array[SelectItem],
) -> Unit raise EngineError {
  match session_default_collation() {
    None => ()
    Some(_) =>
      for item in items {
        match item {
          Item(expr~, ..) =>
            match collation_name_of(expr) {
              Some(_) =>
                raise EngineError::NotSupported(
                  feature="ORDER BY over a collated select item under SET default_collation",
                  detail="the projected value carries its own explicit collation in DuckDB, so that collation -- not the session default -- decides how the column sorts; this engine has no collation in its type model and will not silently apply the wrong one",
                )
              None => ()
            }
          Star | StarExpr(..) => ()
        }
      }
  }
}

///|
/// HASH's argument with every collated sub-expression replaced by its NORMALISED form.
///
/// 2.0.1 pushes a COLLATE into HASH and hashes the normalised text: measured, `hash('A' COLLATE
/// NOCASE) = hash('a' COLLATE NOCASE)` is true, the NOACCENT form `hash('é' COLLATE NOACCENT) =
/// hash('e' COLLATE NOACCENT)` is true, and so is the struct form `hash({'s': 'A' COLLATE
/// NOCASE}) = hash({'s': 'a' COLLATE NOCASE})`. The rewrite therefore reaches a STRUCT literal's
/// fields (a collation travels with the field value); `collation_name_of` already propagates a
/// collation through `||`, so the whole concatenation is normalised.
fn collation_normalised_for_hash(expr : Expr) -> Expr raise EngineError {
  match collation_name_of(expr) {
    Some(name) => apply_collation(expr, name)
    None =>
      match expr {
        StructLiteral(fields~) => {
          let normalised : Array[(String, Expr)] = []
          for field in fields {
            let (field_name, value) = field
            normalised.push((field_name, collation_normalised_for_hash(value)))
          }
          StructLiteral(fields=normalised)
        }
        ListLiteral(elements~) => {
          let normalised : Array[Expr] = []
          for element in elements {
            normalised.push(collation_normalised_for_hash(element))
          }
          ListLiteral(elements=normalised)
        }
        _ => expr
      }
  }
}

///|
/// The internal BOUND node for a column reference whose column carries a collation.
///
/// A collated column's stored value is the text the writer inserted, but its comparisons,
/// DISTINCT and HASH use the collation's normalised form. The binder wraps such a reference in
/// this node; every consumer with a measured rule strips it and applies the normalisation, and
/// any other position gets a NAMED refusal at evaluation instead of silently using the binary
/// rule. The AST-level `COLLATE` spelling is a different node (`collate_node_name`), which is
/// identity-valued because the parser has already rewritten the places that depend on it.
let collated_column_node_name : String = "\u{0}collated_column"

///|
/// The inner expression and collation of a bound collated-column marker, if this is one.
fn collated_column_top(expr : BoundExpr) -> (BoundExpr, String)? {
  match expr {
    BCall(name, args, _) =>
      if name == collated_column_node_name && args.length() == 2 {
        match args[1] {
          BLiteral(String(collation), _) => Some((args[0], collation))
          _ => None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// A bound expression normalised by a collation's chain: the expression the collation's
/// consumers (comparisons, DISTINCT, HASH) must see instead of the raw text.
fn normalise_bound_with_collation(
  expr : BoundExpr,
  collation : String,
) -> BoundExpr raise EngineError {
  let steps = collation_steps(collation)
  let mut result = expr
  for step in steps {
    result = BCall(step, [result], Varchar)
  }
  result
}

///|
/// A projection's expression: a bare collated-column marker projects the STORED text, which is
/// what DuckDB answers (`typeof` stays VARCHAR and the value is the row's own spelling).
fn strip_collated_column(expr : BoundExpr) -> BoundExpr {
  match collated_column_top(expr) {
    Some((inner, _)) => inner
    None => expr
  }
}

///|
/// The two operands of a comparison with a collated-column marker normalised through it.
///
/// DuckDB's collation is a property of the VALUE, so a collated column compares through its
/// normalised text and a VARCHAR beside it joins the same collation (measured via the corpus's
/// `WHERE hash(s) = hash('a')` rule and the comparison tests). Two different collations are
/// DuckDB's Binder error `Cannot combine types with different collation`.
fn collated_comparison_operands(
  l : BoundExpr,
  r : BoundExpr,
) -> (BoundExpr, BoundExpr)? raise EngineError {
  let left_collation = match collated_column_top(l) {
    Some((_, name)) => Some(name)
    None => None
  }
  let right_collation = match collated_column_top(r) {
    Some((_, name)) => Some(name)
    None => None
  }
  let collation = match (left_collation, right_collation) {
    (Some(a), Some(b)) =>
      if a.to_lower() != b.to_lower() {
        raise EngineError::Binder(
          message="Cannot combine types with different collation",
        )
      } else {
        Some(a)
      }
    (Some(a), None) => Some(a)
    (None, Some(b)) => Some(b)
    (None, None) => None
  }
  match collation {
    None => None
    Some(name) => {
      let left = normalise_bound_with_collation(strip_collated_column(l), name)
      // The other side joins the collation only when it is VARCHAR; a non-VARCHAR operand keeps
      // its type and the ordinary coercion decides (or refuses) the comparison.
      let right = match r.bound_type() {
        Varchar =>
          normalise_bound_with_collation(strip_collated_column(r), name)
        _ => r
      }
      Some((left, right))
    }
  }
}

///|
/// HASH's argument under a session DEFAULT collation: every string-literal leaf is normalised by
/// the default, which is what 2.0.1 hashes (measured: with `default_collation='nocase'`,
/// `hash('A') = hash('a')` and `hash({'s':'A'}) = hash({'s':'a'})` are both true).
///
/// The walk covers a STRUCT/LIST literal's fields because the collation travels with the leaf.
/// A leaf that is not a string literal is left alone here; the binder normalises a top-level
/// VARCHAR argument after binding and refuses a nested value whose leaves are not literals.
fn normalise_hash_argument_default(
  expr : Expr,
  collation : String,
  nested~ : Bool = false,
) -> Expr raise EngineError {
  match expr {
    Literal(value=Scalar::String(_), ..) => apply_collation(expr, collation)
    // A non-string literal has no text to normalise.
    Literal(..) => expr
    StructLiteral(fields~) => {
      let normalised : Array[(String, Expr)] = []
      for field in fields {
        let (field_name, value) = field
        normalised.push(
          (
            field_name,
            normalise_hash_argument_default(value, collation, nested=true),
          ),
        )
      }
      StructLiteral(fields=normalised)
    }
    ListLiteral(elements~) => {
      let normalised : Array[Expr] = []
      for element in elements {
        normalised.push(
          normalise_hash_argument_default(element, collation, nested=true),
        )
      }
      ListLiteral(elements=normalised)
    }
    // At the TOP level a column or a call is normalised after binding (its type is known
    // there); INSIDE a struct or list that type is not at hand, so hashing it raw would be a
    // different value and the position is refused by name.
    _ =>
      if nested {
        raise EngineError::NotSupported(
          feature="scalar function: hash under SET default_collation over a nested value",
          detail="the session default collation normalises a STRUCT/LIST's string leaves; a leaf that is not a literal is only typed after binding, so hashing the raw text would be a different value",
        )
      } else {
        expr
      }
  }
}
