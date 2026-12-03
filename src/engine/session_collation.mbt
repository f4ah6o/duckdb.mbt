///|
/// The session's DEFAULT collation, as the binder and the grouping/ordering/deduplication
/// operators see it.
///
/// The `Database` OWNS the value: it is the field `default_collation`, written by `SET` and
/// cleared by `RESET`, and it is what the next statement of that session reads. This cell is
/// the CHANNEL that carries it under the binder and the value operators, which take no session.
/// The precedent is `session_arithmetic.mbt`: the same argument applies here, and one more
/// applies besides -- the binder is recursive (every expression is bound by a call that takes
/// only a `Schema`), so threading the setting through it would rewrite the whole binding layer
/// to carry one string.
///
/// Why this cannot leak a value into another statement or session:
/// * every statement starts with `install_session_collation`, which OVERWRITES the cell from
///   the database that is about to run, so no later statement ever reads an earlier one's value;
/// * one statement never runs inside another and the engine is single-threaded per call, so the
///   cell never holds two sessions' values at once;
/// * `Database::new` and `RESET` restore the binary default, so a session that never sets a
///   value compares exactly as it did before this setting existed.
priv struct SessionCollation {
  /// The normalised collation name, or "" for DuckDB's binary default.
  mut default_collation : String
}

///|
/// The defaults are DuckDB 2.0.1's: a session that never sets the value compares binary.
let session_collation : Ref[SessionCollation] = {
  val: { default_collation: "", },
}

///|
/// Install the owning database's default collation for the statement that is about to run.
fn install_session_collation(db : Database) -> Unit {
  session_collation.val.default_collation = db.default_collation
}

///|
/// The session's default collation name, or `None` when it compares binary.
fn session_default_collation() -> String? {
  let name = session_collation.val.default_collation
  if name == "" {
    None
  } else {
    Some(name)
  }
}

///|
/// Whether a type carries a VARCHAR anywhere inside it (a VARCHAR element, field, key or value).
///
/// The session default collation is a property of the VARCHAR TYPE in DuckDB, so a nested
/// VARCHAR is affected too. This engine applies the session collation to a PLAIN VARCHAR
/// expression; the nested shapes are refused by name at the places that would otherwise compare
/// them with the binary rule (see `nested_varchar_refusal`).
fn type_contains_varchar(type_ : LogicalType) -> Bool {
  match type_ {
    Varchar => true
    List(inner) => type_contains_varchar(inner)
    Array(inner, _) => type_contains_varchar(inner)
    Struct(fields) =>
      fields.iter().any(fn(field) { type_contains_varchar(field.type_) })
    Map(key, value) =>
      type_contains_varchar(key) || type_contains_varchar(value)
    Tuple(items) => items.iter().any(fn(item) { type_contains_varchar(item) })
    AggregateState(arg~, result~, ..) =>
      type_contains_varchar(arg) || type_contains_varchar(result)
    _ => false
  }
}

///|
/// The named refusal for a construct whose VARCHAR is nested inside another type.
///
/// Not implemented rather than approximated: a nested VARCHAR under a session default collation
/// must compare, group, sort or deduplicate through the same normalisation, and this engine's
/// nested comparison/identity rules (LIST, STRUCT, MAP, TUPLE, ARRAY) are the binary ones. The
/// answer would be a plausible wrong value, so the shape is refused instead.
fn nested_varchar_refusal(site : String) -> EngineError {
  EngineError::NotSupported(
    feature="nested VARCHAR under SET default_collation in " + site,
    detail="the session default collation applies to a plain VARCHAR here; a VARCHAR nested inside a LIST, STRUCT, MAP, TUPLE or ARRAY would need the same normalisation inside the nested comparison rule, which is not implemented",
  )
}

///|
/// The session's normalisation of one VARCHAR value: the collation's function chain applied in
/// written order (the same chain `apply_collation` builds for an explicit `COLLATE`).
fn collation_fold_text(
  text : String,
  name : String,
) -> String raise EngineError {
  let mut value : Scalar = Scalar::String(text)
  for step in collation_steps(name) {
    value = scalar_apply_typed(step, [value], Varchar, arg_types=[Varchar])
  }
  match value {
    Scalar::String(folded) => folded
    _ =>
      raise EngineError::Internal(
        message="a collation step answered a non-VARCHAR value",
      )
  }
}

///|
/// A VARCHAR value under the session's default collation, or unchanged when it is binary.
fn session_fold_text(text : String) -> String raise EngineError {
  match session_default_collation() {
    None => text
    Some(name) => collation_fold_text(text, name)
  }
}

///|
/// A BOUND sort/partition key under the session's default collation.
///
/// DuckDB's collation is part of the VARCHAR type, so a session default makes ORDER BY,
/// PARTITION BY and an aggregate's own ORDER BY compare the NORMALISED text. This wraps the
/// bound key in the collation's function chain, which is the same chain `apply_collation`
/// wraps an expression in, so both routes sort identically.
///
/// `expr` is the source expression when one exists (a positional or quoted-name key has none);
/// an explicit `COLLATE` on it wins, so it is left exactly as bound. A nested VARCHAR is
/// refused by name for the same reason a comparison refuses it.
fn default_collation_bound(
  expr : Expr?,
  bound : BoundExpr,
) -> BoundExpr raise EngineError {
  match session_default_collation() {
    None => bound
    Some(name) => {
      let explicitly_collated = match expr {
        Some(inner) =>
          match collation_name_of(inner) {
            Some(_) => true
            None => false
          }
        None => false
      }
      if explicitly_collated {
        bound
      } else if bound.bound_type() == Varchar {
        let mut folded = bound
        for step in collation_steps(name) {
          folded = BCall(step, [folded], Varchar)
        }
        folded
      } else if type_contains_varchar(bound.bound_type()) {
        raise nested_varchar_refusal("an ORDER BY or PARTITION BY key")
      } else {
        bound
      }
    }
  }
}

///|
/// Whether a scalar function decides its answer by comparing its VARCHAR arguments.
///
/// These are not the comparison OPERATORS (which are rewritten to their normalised operands):
/// they are ordinary functions whose equality or ordering happens inside the function, on the
/// VALUES, so a session default collation cannot be expressed by rewriting the operands without
/// changing the value the function returns (LEAST/GREATEST return one of the arguments, and
/// LIST_CONTAINS returns a membership answer). They are refused by name under a session default
/// collation rather than answered with the binary rule.
fn scalar_compares_varchar_values(
  name : String,
  arg_types : Array[LogicalType],
) -> Bool {
  let lower = name.to_lower()
  match lower {
    // Measured on 2.0.1 with `default_collation='nocase'`: these answer the membership/position
    // of the COLLATED value (`list_contains(['a'],'A')` is true, `list_position` is 1).
    "list_contains"
    | "array_contains"
    | "list_has"
    | "array_has"
    | "list_has_any"
    | "array_has_any"
    | "list_has_all"
    | "array_has_all"
    | "list_position"
    | "array_position" => true
    // CONTAINS is overloaded: a LIST first argument is the membership spelling, a VARCHAR one
    // is substring search, which a collation does not decide.
    "contains" =>
      arg_types.length() > 0 &&
      (match arg_types[0] {
        List(_) => true
        _ => false
      })
    _ => false
  }
}
