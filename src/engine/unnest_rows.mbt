///|
/// One row-producing `unnest` occurrence inside a select-list expression.
///
/// The operand is already evaluated to its list column over the projection's input rows;
/// `depth` is how many LIST levels one output row unwraps (1 for an ordinary call, more for the
/// `recursive := true` / `max_depth := k` form) and `element_type` is the type of one produced
/// value.
///
/// Both execution routes build this same structure from their own input -- the plan route from
/// a bound expression, the reference route from the AST -- so the expansion rule below has one
/// implementation rather than one per route.
priv struct UnnestOccurrence {
  column : Column
  depth : Int32
  element_type : LogicalType
}

///|
/// The output rows one projection's `unnest` occurrences produce, as (input row, element
/// offset) pairs.
///
/// `source[i]` is the input row output row `i` came from and `offset[i]` is the position within
/// that row's element list. `deep` is the occurrence that unwraps more than one LIST level, or
/// -1; for it `deep_values[i]` is the leaf value output row `i` takes (its `offset` indexes the
/// leaf GROUP, not a flat list, because a recursive unnest restarts its siblings at each parent
/// list -- see `unnest_leaf_groups`).
priv struct UnnestRowMap {
  source : Array[Int32]
  offset : Array[Int32]
  deep_values : Array[Scalar]
  deep : Int32
  row_count : Int32
}

///|
/// Decide which output rows a projection's `unnest` occurrences produce.
///
/// The rules are DuckDB's, measured on 2.0.1, and are the same whether the calls are separate
/// select-list items or sit inside an enclosing expression such as `trim(unnest(l))`:
///
/// - the LONGEST list in an input row decides how many rows that row becomes, and a shorter
///   list is padded with NULL, so several unnests ZIP within a row;
/// - a NULL or empty list contributes no row when every occurrence in the row is empty, and
///   pads with NULL when another occurrence has elements;
/// - lists are never zipped ACROSS input rows: the count is computed per input row;
/// - for a recursive occurrence, its siblings restart at each leaf group of each parent list.
fn unnest_row_map(
  occurrences : Array[UnnestOccurrence],
  row_count : Int32,
) -> UnnestRowMap raise EngineError {
  // At most one recursive UNNEST is supported per projection. Two recursive expansions would
  // interleave two independent leaf trees, and no measured query does that; refusing by name
  // beats inventing a nesting order. This is the same rule the projection had when only
  // top-level items could expand.
  let mut deep : Int32 = -1
  for i = 0; i < occurrences.length(); i = i + 1 {
    if occurrences[i].depth > 1 {
      if deep >= 0 {
        raise EngineError::NotSupported(
          feature="more than one recursive UNNEST in one select list",
          detail="two recursive expansions would need a nesting order for their leaf groups; this engine expands one recursive UNNEST per projection",
        )
      }
      deep = i
    }
  }
  let source_of : Array[Int32] = []
  let offsets : Array[Int32] = []
  let deep_values : Array[Scalar] = []
  let mut expanded = 0
  for r = 0; r < row_count; r = r + 1 {
    if deep >= 0 {
      let groups = unnest_leaf_groups(
        occurrences[deep].column.value_at(r),
        occurrences[deep].depth,
      )
      for group in groups {
        let mut count = group.length()
        for k = 0; k < occurrences.length(); k = k + 1 {
          if k != deep {
            let length = unnest_row_length(occurrences[k].column.value_at(r))
            if length > count {
              count = length
            }
          }
        }
        for j = 0; j < count; j = j + 1 {
          source_of.push(r)
          offsets.push(j)
          deep_values.push(
            if j < group.length() {
              group[j]
            } else {
              Scalar::Null
            },
          )
        }
        expanded = expanded + count
      }
    } else {
      let mut count = 0
      for k = 0; k < occurrences.length(); k = k + 1 {
        let length = unnest_row_length(occurrences[k].column.value_at(r))
        if length > count {
          count = length
        }
      }
      for j = 0; j < count; j = j + 1 {
        source_of.push(r)
        offsets.push(j)
      }
      expanded = expanded + count
    }
  }
  {
    source: source_of,
    offset: offsets,
    deep_values,
    deep,
    row_count: expanded,
  }
}

///|
/// The expanded element column of occurrence `index`, one value per output row.
fn unnest_occurrence_column(
  map : UnnestRowMap,
  index : Int32,
  occurrence : UnnestOccurrence,
) -> Column {
  // The recursive occurrence already carries its leaf value per output row; a flat occurrence is
  // a gather from its list at the mapped offset.
  if index == map.deep {
    return column_from_scalars(occurrence.element_type, map.deep_values)
  }
  let values : Array[Scalar] = []
  for i = 0; i < map.row_count; i = i + 1 {
    values.push(
      unnest_element_at(
        occurrence.column.value_at(map.source[i]),
        map.offset[i],
      ),
    )
  }
  column_from_scalars(occurrence.element_type, values)
}

///|
/// How many output rows one input row's list turns into: its element count, or zero for NULL.
fn unnest_row_length(value : Scalar) -> Int32 {
  match value {
    List(elements) => elements.length()
    _ => 0
  }
}

///|
/// One element of an unnested list, or NULL when the list is shorter than the offset.
///
/// DuckDB pads a shorter sibling list with NULL rather than dropping the row, which is what
/// makes two unnests zip.
fn unnest_element_at(value : Scalar, offset : Int32) -> Scalar {
  match value {
    List(elements) =>
      if offset < elements.length() {
        elements[offset]
      } else {
        Scalar::Null
      }
    // Cannot happen: the binder only accepts a LIST or ARRAY operand, and an ARRAY value is
    // stored as `List`. Answering NULL keeps the renderer total without inventing a value.
    _ => Scalar::Null
  }
}
