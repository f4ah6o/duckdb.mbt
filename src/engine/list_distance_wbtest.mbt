///|
/// The LIST distance family: measured overload choice, values, empty-list rules and the
/// FLOAT/DOUBLE kernels. The values are DuckDB 2.0.1's (the FLOAT forms are that engine's
/// float-accumulated answers, which is why they are rounded rather than compared as text).
test "list distance: overload choice measured on 2.0.1" {
  let db = Database::new()
  // Two literal lists have no typed side, so the answer is DOUBLE; an INTEGER[] pair casts
  // to DOUBLE; a FLOAT[] pair stays FLOAT.
  inspect(
    text_of(
      run(
        db, "select typeof(list_distance([1,2],[3,4])), typeof(list_distance([1,2]::INTEGER[], [3,4]::INTEGER[])), typeof(list_distance([1,2]::FLOAT[], [3,4]::FLOAT[]))",
      ),
    ),
    content="DOUBLE|DOUBLE|FLOAT",
  )
  // A FLOAT[] beside a literal list answers FLOAT (the literal is cast to FLOAT elements),
  // while a FLOAT[] beside an explicit DOUBLE[] answers DOUBLE. This is the measured
  // overload preference, not a guess: see the type rule in scalar_fn.mbt.
  ignore(run(db, "create table floats (l FLOAT[])"))
  ignore(run(db, "insert into floats values ([1, 2, 3])"))
  inspect(
    text_of(
      run(
        db, "select typeof(list_distance(l, [1,2,3])), typeof(list_distance(l, [1.0,2.0,3.0])), typeof(list_distance(l, [1,2,3]::DOUBLE[])) from floats",
      ),
    ),
    content="FLOAT|FLOAT|DOUBLE",
  )
}

///|
/// The corpus's table shape: the FLOAT and DOUBLE rows of list_distance.test and
/// list_cosine_similarity.test, rounded to six decimals from DuckDB 2.0.1's answers.
test "list distance: values over the corpus tables" {
  let db = Database::new()
  ignore(run(db, "create table lists_float (l FLOAT[])"))
  ignore(
    run(
      db, "insert into lists_float values ([1, 2, 3]), ([1, 2, 4]), ([7, 8, 9]), ([-1, -2, -3]), (NULL)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "select round(cast(list_distance(l, [1,2,3]) as double), 6) from lists_float",
      ),
    ),
    content="0 ; 1 ; 10.392304 ; 7.483315 ; NULL",
  )
  ignore(run(db, "create table lists_double (l DOUBLE[])"))
  ignore(
    run(
      db, "insert into lists_double values ([1, 2, 3]), ([1, 2, 4]), ([7, 8, 9]), ([-1, -2, -3]), (NULL)",
    ),
  )
  inspect(
    text_of(
      run(db, "select round(list_distance(l, [1,2,3]), 6) from lists_double"),
    ),
    // sqrt(108) rounds UP at six decimals; the corpus writes 10.392304 and its own runner
    // accepts this value at one percent, which is why the cell is not a contradiction.
    content="0 ; 1 ; 10.392305 ; 7.483315 ; NULL",
  )
}

///|
/// The cosine kernels: FLOAT and DOUBLE values over the corpus table, the empty-list NULL,
/// `distance = 1 - similarity` in the same width, and the measured scaled fallback for zero,
/// huge and tiny vectors.
test "list cosine: values, empty lists and the scaled fallback" {
  let db = Database::new()
  ignore(run(db, "create table lists_float (l FLOAT[])"))
  ignore(
    run(
      db, "insert into lists_float values ([1, 2, 3]), ([4, 5, 6]), ([7, 8, 9]), ([-1, -2, -3]), (NULL)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "select round(cast(list_cosine_similarity(l, [1,2,3]) as double), 6) from lists_float",
      ),
    ),
    content="1 ; 0.974632 ; 0.959412 ; -1 ; NULL",
  )
  // Empty lists: distance is 0 (ALLOW_EMPTY) and cosine is NULL (the cosine ops are not).
  inspect(
    text_of(
      run(
        db, "select list_distance([], []), list_cosine_similarity([], []), list_cosine_distance([], []), typeof(list_distance([], []))",
      ),
    ),
    content="0|NULL|NULL|DOUBLE",
  )
  // The operators' exact equality needs both sides computed by the same kernel and width.
  inspect(
    text_of(
      run(
        db, "select list_cosine_distance([1,2,3]::FLOAT[], [1,2,3]::FLOAT[]) = 1 - list_cosine_similarity([1,2,3]::FLOAT[], [1,2,3]::FLOAT[]), list_cosine_distance([1,2], [3,4]) = 1 - list_cosine_similarity([1,2], [3,4])",
      ),
    ),
    content="true|true",
  )
  // ScaledSimilarity: a zero vector is undefined (NaN), while huge and tiny vectors answer 1
  // instead of overflowing or underflowing the plain norm product.
  inspect(
    text_of(
      run(
        db, "select isnan(list_cosine_similarity([0.0, 0.0], [1.0, 1.0])), isnan(list_cosine_similarity([0.0, 0.0], [0.0, 0.0])), list_cosine_similarity([1e300, 1e300], [1e300, 1e300]), list_cosine_similarity([1e-300, 1e-300], [1e-300, 1e-300])",
      ),
    ),
    content="true|true|1|1",
  )
  // Distance overflows to inf, as the DOUBLE arithmetic itself does (measured).
  inspect(
    text_of(
      run(db, "select list_distance([1e308, 0.0], [-1e308, 0.0]) > 1e307"),
    ),
    content="true",
  )
}

///|
/// The invalid-input rules the corpus asks for: a NULL element names its side, and a length
/// mismatch names both lengths. Both are InvalidInput, not a value.
test "list distance: NULL elements and dimension mismatch are invalid input" {
  let db = Database::new()
  for
    (sql, expected) in [
      (
        "select list_distance([1, NULL, 3], [1, 2, 3])", "left argument can not contain NULL values",
      ),
      (
        "select list_distance([1, 2, 3], [1, NULL, 3])", "right argument can not contain NULL values",
      ),
      (
        "select list_cosine_similarity([1, 2, 3], [1, 2, 3, 4])", "list dimensions must be equal, got left length '3' and right length '4'",
      ),
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must be an invalid-input error")
      Err(error) => {
        inspect(error.category().name(), content="invalid_input")
        inspect(error.message().contains(expected), content="true")
      }
    }
  }
  // A non-list argument is a binder error, not a NULL.
  for sql in ["select list_distance(1, 2)", "select list_distance('a', 'b')"] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must be a binder error")
      Err(error) => inspect(error.category().name(), content="binder")
    }
  }
}

///|
/// The prepared-statement shape the corpus's last two steps use: the operator is desugared at
/// parse time, so a `$n` parameter of LIST type reaches the same function.
test "list distance: the operator works through PREPARE and EXECUTE" {
  let db = Database::new()
  ignore(
    run(
      db, "PREPARE list_distance_operator AS SELECT $1::DOUBLE[] <-> $2::DOUBLE[]",
    ),
  )
  inspect(
    text_of(run(db, "EXECUTE list_distance_operator([1.0, 2.0], [2.0, 4.0])")),
    content="2.23606797749979",
  )
}
