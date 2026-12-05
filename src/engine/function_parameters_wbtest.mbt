///|
/// `list_resize`'s size parameter is DECLARED UINT64 by the oracle, so the binder casts an
/// argument to that type before the function runs. The measured corpus case is
/// `EXECUTE q([1,2,3], 1.4)`: the DECIMAL 1.4 becomes the integer 1 by DuckDB's
/// DECIMAL-to-integer rule (round half away from zero), not by a guess from another argument.
/// The declaration is data in `function_parameters.mbt`; this pins the cast and the answers it
/// produces.
test "list_resize casts its size argument to the declared UINT64" {
  let db = Database::new()
  // DECIMAL 1.4 -> 1 and 1.5 -> 2: half away from zero, exactly DuckDB's decimal-to-integer rule.
  inspect(text_of(run(db, "SELECT list_resize([1, 2, 3], 1.4)")), content="[1]")
  inspect(
    text_of(run(db, "SELECT list_resize([1, 2, 3], 2.5)")),
    content="[1, 2, 3]",
  )
  // The rest of the types DuckDB's implicit matrix converts to UINT64: BOOLEAN, an unsigned
  // integer width, DOUBLE and VARCHAR (each measured on 2.0.1 as `[1]`).
  inspect(text_of(run(db, "SELECT list_resize([1], true)")), content="[1]")
  inspect(
    text_of(run(db, "SELECT list_resize([1, 2], 1::UINTEGER)")),
    content="[1]",
  )
  inspect(
    text_of(run(db, "SELECT list_resize([1, 2], 1.0::DOUBLE)")),
    content="[1]",
  )
  inspect(text_of(run(db, "SELECT list_resize([1, 2], '1')")), content="[1]")
  // A negative size is the cast's range error (Conversion), and a NULL size converts to NULL,
  // which the function's own rule answers as the empty list.
  inspect(
    refusal_of(db, "SELECT list_resize([1], -1)").contains("out of range"),
    content="true",
  )
  inspect(text_of(run(db, "SELECT list_resize([1, 2], NULL)")), content="[]")
}
