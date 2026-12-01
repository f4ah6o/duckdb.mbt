///|
/// Property-Based State Machine Tests for DuckDB Appender
/// Tests Appender state transitions and invariants

///|
/// Appender state representation
#derive(Debug, Eq)
pub enum AppenderState {
  NotCreated
  Ready
  RowInProgress
  Flushed
  Closed
  Error
}

///|
/// Appender command type
#derive(Debug, Eq)
pub enum AppenderCommand {
  Create(String) // table name
  BeginRow
  AppendInt(Int32)
  AppendDouble(Double)
  AppendString(String)
  AppendBool(Bool)
  EndRow
  AppendChunk(Int32) // bulk-append a chunk of this many rows
  Flush
  Close
}

///|
/// Stable name, used in assertion messages.
///
/// Interpolating the enum itself would need `Show`, which is deprecated; a name method keeps
/// the messages readable without reviving it.
pub fn AppenderState::name(self : AppenderState) -> String {
  match self {
    NotCreated => "NotCreated"
    Ready => "Ready"
    RowInProgress => "RowInProgress"
    Flushed => "Flushed"
    Closed => "Closed"
    Error => "Error"
  }
}

///|
/// Stable name, used in assertion messages.
pub fn AppenderCommand::name(self : AppenderCommand) -> String {
  match self {
    Create(_) => "Create"
    BeginRow => "BeginRow"
    AppendInt(_) => "AppendInt"
    AppendDouble(_) => "AppendDouble"
    AppendString(_) => "AppendString"
    AppendBool(_) => "AppendBool"
    EndRow => "EndRow"
    AppendChunk(_) => "AppendChunk"
    Flush => "Flush"
    Close => "Close"
  }
}

///|
/// Appender model for state machine testing
#derive(Debug)
pub struct AppenderModel {
  state : AppenderState
  column_count : Int32
  expected_columns : Int32
  row_count : Int32
  flushed_row_count : Int32
}

///|
/// Initial appender model
pub fn appender_model_initial(expected_columns : Int32) -> AppenderModel {
  AppenderModel::{
    state: AppenderState::NotCreated,
    column_count: 0,
    expected_columns,
    row_count: 0,
    flushed_row_count: 0,
  }
}

///|
/// Execute command on model
pub fn execute_appender_command_on_model(
  model : AppenderModel,
  cmd : AppenderCommand,
) -> AppenderModel {
  match (model.state, cmd) {
    // NotCreated can only Create
    (AppenderState::NotCreated, AppenderCommand::Create(_)) =>
      AppenderModel::{
        state: AppenderState::Ready,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: 0,
        flushed_row_count: 0,
      }
    // Ready can BeginRow or Flush or Close
    (AppenderState::Ready, AppenderCommand::BeginRow) =>
      AppenderModel::{
        state: AppenderState::RowInProgress,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::Ready, AppenderCommand::Flush) =>
      AppenderModel::{
        state: AppenderState::Flushed,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.row_count,
      }
    (AppenderState::Ready, AppenderCommand::Close) =>
      AppenderModel::{
        state: AppenderState::Closed,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    // RowInProgress can Append* or EndRow
    (AppenderState::RowInProgress, AppenderCommand::AppendInt(_)) =>
      if model.column_count < model.expected_columns {
        AppenderModel::{
          state: AppenderState::RowInProgress,
          column_count: model.column_count + 1,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      } else {
        AppenderModel::{
          state: AppenderState::Error,
          column_count: model.column_count,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      }
    (AppenderState::RowInProgress, AppenderCommand::AppendDouble(_)) =>
      if model.column_count < model.expected_columns {
        AppenderModel::{
          state: AppenderState::RowInProgress,
          column_count: model.column_count + 1,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      } else {
        AppenderModel::{
          state: AppenderState::Error,
          column_count: model.column_count,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      }
    (AppenderState::RowInProgress, AppenderCommand::AppendString(_)) =>
      if model.column_count < model.expected_columns {
        AppenderModel::{
          state: AppenderState::RowInProgress,
          column_count: model.column_count + 1,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      } else {
        AppenderModel::{
          state: AppenderState::Error,
          column_count: model.column_count,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      }
    (AppenderState::RowInProgress, AppenderCommand::AppendBool(_)) =>
      if model.column_count < model.expected_columns {
        AppenderModel::{
          state: AppenderState::RowInProgress,
          column_count: model.column_count + 1,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      } else {
        AppenderModel::{
          state: AppenderState::Error,
          column_count: model.column_count,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      }
    // AppendChunk is only legal outside row building: Ready or Flushed.
    (AppenderState::Ready, AppenderCommand::AppendChunk(rows)) =>
      AppenderModel::{
        state: AppenderState::Ready,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count + rows,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::Flushed, AppenderCommand::AppendChunk(rows)) =>
      AppenderModel::{
        state: AppenderState::Flushed,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count + rows,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::RowInProgress, AppenderCommand::AppendChunk(_)) =>
      AppenderModel::{
        state: AppenderState::Error,
        column_count: model.column_count,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::RowInProgress, AppenderCommand::EndRow) =>
      if model.column_count == model.expected_columns {
        AppenderModel::{
          state: AppenderState::Ready,
          column_count: 0,
          expected_columns: model.expected_columns,
          row_count: model.row_count + 1,
          flushed_row_count: model.flushed_row_count,
        }
      } else {
        AppenderModel::{
          state: AppenderState::Error,
          column_count: model.column_count,
          expected_columns: model.expected_columns,
          row_count: model.row_count,
          flushed_row_count: model.flushed_row_count,
        }
      }
    (AppenderState::RowInProgress, AppenderCommand::Close) =>
      AppenderModel::{
        state: AppenderState::Closed,
        column_count: model.column_count,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    // Flushed can go back to Ready or stay Flushed or Close
    (AppenderState::Flushed, AppenderCommand::Flush) =>
      AppenderModel::{
        state: AppenderState::Flushed,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.row_count,
      }
    (AppenderState::Flushed, AppenderCommand::BeginRow) =>
      AppenderModel::{
        state: AppenderState::RowInProgress,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::Flushed, AppenderCommand::Close) =>
      AppenderModel::{
        state: AppenderState::Closed,
        column_count: 0,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    // Closed is terminal
    (AppenderState::Closed, _) => model
    // Error state - terminal except for Close
    (AppenderState::Error, AppenderCommand::Close) =>
      AppenderModel::{
        state: AppenderState::Closed,
        column_count: model.column_count,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
    (AppenderState::Error, _) => model
    // All other transitions result in Error
    (_, _) =>
      AppenderModel::{
        state: AppenderState::Error,
        column_count: model.column_count,
        expected_columns: model.expected_columns,
        row_count: model.row_count,
        flushed_row_count: model.flushed_row_count,
      }
  }
}

///|
/// Property: cannot append before begin row
test "prop_appender_cannot_append_before_begin_row" {
  let gen = @gen.pure((AppenderState::Ready, AppenderCommand::AppendInt(42)))
  let config = CheckConfig::new(10, 10, 750001, 5)
  assert_check(
    "cannot append before begin row",
    gen,
    fn(input) {
      let (state, cmd) = input
      let init_model = appender_model_initial(3)
      ignore(init_model)
      let model_with_state = AppenderModel::{
        state,
        column_count: 0,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model_with_state, cmd)
      // Append from Ready should result in Error
      match new_model.state {
        AppenderState::Error => Ok(())
        _ => Err("Append from Ready should result in Error state")
      }
    },
    config~,
  )
}

///|
/// Property: must call end row after all columns
test "prop_appender_must_end_row_after_columns" {
  let gen = @gen.int_range(1, 10, inclusive=false).map(fn(col_count) {
    (AppenderState::RowInProgress, col_count, AppenderCommand::EndRow)
  })
  let config = CheckConfig::new(100, 20, 750002, 20)
  assert_check(
    "must call end row after all columns",
    gen,
    fn(input) {
      let (state, expected_cols, cmd) = input
      let model = AppenderModel::{
        state,
        column_count: expected_cols, // All columns appended
        expected_columns: expected_cols,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      // EndRow with correct column count should succeed
      match new_model.state {
        AppenderState::Ready => Ok(())
        AppenderState::Error =>
          Err("EndRow with correct column count should not error")
        _ => Err("Unexpected state after EndRow")
      }
    },
    config~,
  )
}

///|
/// Property: flush preserves row count
test "prop_appender_flush_preserves_row_count" {
  let gen = @gen.int_range(0, 100, inclusive=false).map(fn(row_count) {
    let model = AppenderModel::{
      state: AppenderState::Ready,
      column_count: 0,
      expected_columns: 3,
      row_count,
      flushed_row_count: 0,
    }
    (model, row_count)
  })
  let config = CheckConfig::new(200, 50, 750003, 30)
  assert_check(
    "flush preserves row count",
    gen,
    fn(input) {
      let (model, expected_count) = input
      let new_model = execute_appender_command_on_model(
        model,
        AppenderCommand::Flush,
      )
      // Row count should be preserved
      if new_model.row_count == expected_count {
        Ok(())
      } else {
        Err(
          "Row count changed from \{expected_count} to \{new_model.row_count}",
        )
      }
    },
    config~,
  )
}

///|
/// Property: row count increases only after end row and flush
test "prop_appender_row_count_increases" {
  let gen = @gen.int_range(1, 10, inclusive=false).map(fn(col_count) {
    appender_model_initial(col_count)
  })
  let config = CheckConfig::new(100, 20, 750004, 20)
  assert_check(
    "row count increases correctly",
    gen,
    fn(model) {
      let expected_cols = model.expected_columns

      // Sequence: Create -> BeginRow -> Append... -> EndRow -> Flush
      let after_create = execute_appender_command_on_model(
        model,
        AppenderCommand::Create("test_table"),
      )
      let after_begin = execute_appender_command_on_model(
        after_create,
        AppenderCommand::BeginRow,
      )

      // Append columns
      let mut after_append = after_begin
      let mut i = 0
      while i < expected_cols {
        after_append = execute_appender_command_on_model(
          after_append,
          AppenderCommand::AppendInt(i),
        )
        i = i + 1
      }
      let after_end = execute_appender_command_on_model(
        after_append,
        AppenderCommand::EndRow,
      )
      let after_flush = execute_appender_command_on_model(
        after_end,
        AppenderCommand::Flush,
      )

      // After EndRow, row_count should be 1
      if after_end.row_count != 1 {
        return Err(
          "Row count should be 1 after EndRow, got \{after_end.row_count}",
        )
      }

      // After Flush, flushed_row_count should be 1
      if after_flush.flushed_row_count != 1 {
        return Err(
          "Flushed row count should be 1, got \{after_flush.flushed_row_count}",
        )
      }
      Ok(())
    },
    config~,
  )
}

///|
/// Property: create transitions to ready
test "prop_appender_create_transitions" {
  let gen = @gen.pure(
    (AppenderState::NotCreated, AppenderCommand::Create("test_table")),
  )
  let config = CheckConfig::new(10, 10, 750005, 5)
  assert_check(
    "create transitions to ready",
    gen,
    fn(input) {
      let (state, cmd) = input
      ignore(state)
      let model = appender_model_initial(3)
      let new_model = execute_appender_command_on_model(model, cmd)
      match new_model.state {
        AppenderState::Ready => Ok(())
        _ => Err("Create should transition to Ready state")
      }
    },
    config~,
  )
}

///|
/// Property: begin row transitions to row in progress
test "prop_appender_begin_row_transitions" {
  let gen = @gen.pure((AppenderState::Ready, AppenderCommand::BeginRow))
  let config = CheckConfig::new(10, 10, 750006, 5)
  assert_check(
    "begin row transitions to row in progress",
    gen,
    fn(input) {
      let (state, cmd) = input
      let model = AppenderModel::{
        state,
        column_count: 0,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      match new_model.state {
        AppenderState::RowInProgress => Ok(())
        _ => Err("BeginRow should transition to RowInProgress state")
      }
    },
    config~,
  )
}

///|
/// Property: close transitions to closed
test "prop_appender_close_transitions" {
  let gen = @gen.one_of([
    @gen.pure((AppenderState::Ready, AppenderCommand::Close)),
    @gen.pure((AppenderState::RowInProgress, AppenderCommand::Close)),
    @gen.pure((AppenderState::Flushed, AppenderCommand::Close)),
  ])
  let config = CheckConfig::new(30, 10, 750007, 10)
  assert_check(
    "close transitions to closed",
    gen,
    fn(input) {
      let (state, cmd) = input
      let model = AppenderModel::{
        state,
        column_count: 0,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      match new_model.state {
        AppenderState::Closed => Ok(())
        _ => Err("Close should transition to Closed state")
      }
    },
    config~,
  )
}

///|
/// Property: appending beyond column count errors
test "prop_appender_append_beyond_columns_errors" {
  let gen = @gen.int_range(1, 10, inclusive=false).map(fn(col_count) {
    let model = AppenderModel::{
      state: AppenderState::RowInProgress,
      column_count: col_count, // Already at max
      expected_columns: col_count,
      row_count: 0,
      flushed_row_count: 0,
    }
    (model, col_count)
  })
  let config = CheckConfig::new(100, 20, 750008, 20)
  assert_check(
    "appending beyond column count errors",
    gen,
    fn(input) {
      let (model, col_count) = input
      ignore(col_count)
      let new_model = execute_appender_command_on_model(
        model,
        AppenderCommand::AppendInt(42),
      )
      // Should result in Error state
      match new_model.state {
        AppenderState::Error => Ok(())
        _ => Err("Appending beyond column count should result in Error state")
      }
    },
    config~,
  )
}

///|
/// Property: end row with incomplete columns errors
test "prop_appender_end_row_incomplete_errors" {
  let gen = @gen.int_range(1, 10, inclusive=false).flat_map(fn(col_count) {
    @gen.int_range(0, col_count - 1, inclusive=false).map(fn(current_count) {
      let model = AppenderModel::{
        state: AppenderState::RowInProgress,
        column_count: current_count, // Incomplete
        expected_columns: col_count,
        row_count: 0,
        flushed_row_count: 0,
      }
      (model, col_count, current_count)
    })
  })
  let config = CheckConfig::new(100, 20, 750009, 20)
  assert_check(
    "end row with incomplete columns errors",
    gen,
    fn(input) {
      let (model, col_count, current_count) = input
      ignore(col_count)
      ignore(current_count)
      let new_model = execute_appender_command_on_model(
        model,
        AppenderCommand::EndRow,
      )
      // Should result in Error state since columns incomplete
      match new_model.state {
        AppenderState::Error => Ok(())
        _ => Err("EndRow with incomplete columns should result in Error state")
      }
    },
    config~,
  )
}

///|
/// Property: closed appender cannot accept commands
test "prop_appender_closed_no_commands" {
  let gen = @gen.one_of([
    @gen.pure(AppenderCommand::BeginRow),
    @gen.pure(AppenderCommand::AppendInt(42)),
    @gen.pure(AppenderCommand::EndRow),
    @gen.pure(AppenderCommand::Flush),
  ])
  let config = CheckConfig::new(50, 10, 750010, 10)
  assert_check(
    "closed appender cannot accept commands",
    gen,
    fn(cmd) {
      let model = AppenderModel::{
        state: AppenderState::Closed,
        column_count: 0,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      // Should stay Closed
      match new_model.state {
        AppenderState::Closed => Ok(())
        _ => Err("Close should transition to Closed state")
      }
    },
    config~,
  )
}

///|
/// Property: valid appender sequence
test "prop_appender_valid_sequence" {
  let gen = @gen.int_range(1, 5, inclusive=false).map(fn(col_count) {
    let cmds : Array[AppenderCommand] = [
      AppenderCommand::Create("test_table"),
      AppenderCommand::BeginRow,
    ]
    for i in 0..<col_count {
      cmds.push(AppenderCommand::AppendInt(i))
    }
    cmds.push(AppenderCommand::EndRow)
    cmds.push(AppenderCommand::Flush)
    cmds.push(AppenderCommand::Close)
    (col_count, cmds)
  })
  let config = CheckConfig::new(50, 10, 750011, 10)
  assert_check(
    "valid appender sequence",
    gen,
    fn(input) {
      let (col_count, sequence) = input
      let mut model = appender_model_initial(col_count)
      for cmd in sequence {
        model = execute_appender_command_on_model(model, cmd)

        // Check we never hit error
        match model.state {
          AppenderState::Error => return Err("Sequence should not error")
          _ => ()
        }
      }

      // Should end in Closed
      match model.state {
        AppenderState::Closed => Ok(())
        _ => Err("Sequence should end in Closed state")
      }
    },
    config~,
  )
}

///|
/// Property: multiple rows can be appended
test "prop_appender_multiple_rows" {
  let gen = @gen.int_range(1, 10, inclusive=false).map(fn(row_count) {
    (row_count, 3) // 3 columns
  })
  let config = CheckConfig::new(100, 20, 750012, 20)
  assert_check(
    "multiple rows can be appended",
    gen,
    fn(input) {
      let (row_count, col_count) = input
      let mut model = appender_model_initial(col_count)

      // Create
      model = execute_appender_command_on_model(
        model,
        AppenderCommand::Create("test_table"),
      )

      // Append rows
      let mut i = 0
      while i < row_count {
        // BeginRow
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::BeginRow,
        )

        // Append columns
        let mut j = 0
        while j < col_count {
          model = execute_appender_command_on_model(
            model,
            AppenderCommand::AppendInt(j),
          )
          j = j + 1
        }

        // EndRow
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::EndRow,
        )
        i = i + 1
      }

      // Flush
      model = execute_appender_command_on_model(model, AppenderCommand::Flush)

      // Check row count
      if model.row_count == row_count && model.flushed_row_count == row_count {
        Ok(())
      } else {
        Err(
          "Row count mismatch: expected \{row_count}, got row_count=\{model.row_count}, flushed=\{model.flushed_row_count}",
        )
      }
    },
    config~,
  )
}

///|
/// Property: column count resets after end row
test "prop_appender_column_count_resets" {
  let gen = @gen.int_range(1, 10, inclusive=false).map(fn(col_count) {
    appender_model_initial(col_count)
  })
  let config = CheckConfig::new(100, 20, 750013, 20)
  assert_check(
    "column count resets after end row",
    gen,
    fn(model) {
      let col_count = model.expected_columns

      // Create and begin row
      let mut m = execute_appender_command_on_model(
        model,
        AppenderCommand::Create("test_table"),
      )
      m = execute_appender_command_on_model(m, AppenderCommand::BeginRow)

      // Append all columns
      let mut i = 0
      while i < col_count {
        m = execute_appender_command_on_model(m, AppenderCommand::AppendInt(i))
        i = i + 1
      }

      // EndRow
      m = execute_appender_command_on_model(m, AppenderCommand::EndRow)

      // Column count should be 0 after EndRow
      if m.column_count == 0 {
        Ok(())
      } else {
        Err(
          "Column count should reset to 0 after EndRow, got \{m.column_count}",
        )
      }
    },
    config~,
  )
}

///|
/// Property: appender state is always valid
test "prop_appender_state_always_valid" {
  let gen = @gen.int_range(1, 5, inclusive=false).flat_map(fn(col_count) {
    @gen.int_range(0, 30, inclusive=false).flat_map(fn(len) {
      ignore(len)
      array_of(
        @gen.one_of([
          @gen.pure(AppenderCommand::Create("test_table")),
          @gen.pure(AppenderCommand::BeginRow),
          @gen.pure(AppenderCommand::AppendInt(42)),
          @gen.pure(AppenderCommand::EndRow),
          @gen.pure(AppenderCommand::Flush),
          @gen.pure(AppenderCommand::Close),
        ]),
      ).map(fn(cmds) { (col_count, cmds) })
    })
  })
  let config = CheckConfig::new(200, 30, 750014, 20)
  assert_check(
    "appender state always valid",
    gen,
    fn(input) {
      let (col_count, cmds) = input
      let mut model = appender_model_initial(col_count)
      for cmd in cmds {
        model = execute_appender_command_on_model(model, cmd)

        // Check state is one of the valid states
        match model.state {
          AppenderState::NotCreated => ()
          AppenderState::Ready => ()
          AppenderState::RowInProgress => ()
          AppenderState::Flushed => ()
          AppenderState::Closed => ()
          AppenderState::Error => ()
        }
      }
      Ok(())
    },
    config~,
  )
}

///|
/// Property: append_chunk accumulates rows while the appender is ready
test "prop_appender_chunk_appends_accumulate" {
  let gen = @gen.int_range(0, 50, inclusive=false).map(fn(chunk_rows) {
    (AppenderState::Ready, AppenderCommand::AppendChunk(chunk_rows))
  })
  let config = CheckConfig::new(100, 20, 750015, 20)
  assert_check(
    "append_chunk accumulates rows",
    gen,
    fn(input) {
      let (state, cmd) = input
      let model = AppenderModel::{
        state,
        column_count: 0,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      match cmd {
        AppenderCommand::AppendChunk(rows) =>
          if new_model.row_count == rows && new_model.state == state {
            Ok(())
          } else {
            Err(
              "AppendChunk should add \{rows} rows and keep state, got row_count=\{new_model.row_count} state=\{new_model.state.name()}",
            )
          }
        _ => Err("unexpected command")
      }
    },
    config~,
  )
}

///|
/// Property: append_chunk mid-row is an error
test "prop_appender_chunk_mid_row_errors" {
  let gen = @gen.int_range(1, 50, inclusive=false).map(fn(chunk_rows) {
    AppenderCommand::AppendChunk(chunk_rows)
  })
  let config = CheckConfig::new(100, 20, 750016, 20)
  assert_check(
    "append_chunk mid-row errors",
    gen,
    fn(cmd) {
      let model = AppenderModel::{
        state: AppenderState::RowInProgress,
        column_count: 1,
        expected_columns: 3,
        row_count: 0,
        flushed_row_count: 0,
      }
      let new_model = execute_appender_command_on_model(model, cmd)
      match new_model.state {
        AppenderState::Error => Ok(())
        _ =>
          Err("AppendChunk while a row is in progress should result in Error")
      }
    },
    config~,
  )
}

///|
/// Property: chunk appends and row appends mix correctly
test "prop_appender_chunk_and_row_mix" {
  let gen = @gen.int_range(1, 10, inclusive=false).flat_map(fn(chunk_rows) {
    @gen.int_range(1, 5, inclusive=false).map(fn(row_appends) {
      (chunk_rows, row_appends)
    })
  })
  let config = CheckConfig::new(100, 20, 750017, 20)
  assert_check(
    "chunk and row appends mix correctly",
    gen,
    fn(input) {
      let (chunk_rows, row_appends) = input
      let mut model = appender_model_initial(2)

      // Create
      model = execute_appender_command_on_model(
        model,
        AppenderCommand::Create("test_table"),
      )

      // Chunk append while ready
      model = execute_appender_command_on_model(
        model,
        AppenderCommand::AppendChunk(chunk_rows),
      )
      match model.state {
        AppenderState::Ready => ()
        _ => return Err("AppendChunk from Ready should stay Ready")
      }

      // Row appends
      for _i in 0..<row_appends {
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::BeginRow,
        )
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::AppendInt(1),
        )
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::AppendInt(2),
        )
        model = execute_appender_command_on_model(
          model,
          AppenderCommand::EndRow,
        )
      }

      // Another chunk append after rows
      model = execute_appender_command_on_model(
        model,
        AppenderCommand::AppendChunk(chunk_rows),
      )
      model = execute_appender_command_on_model(model, AppenderCommand::Flush)
      let expected = chunk_rows * 2 + row_appends
      if model.row_count == expected && model.flushed_row_count == expected {
        Ok(())
      } else {
        Err(
          "Expected \{expected} rows after mixing chunk and row appends, got \{model.row_count}",
        )
      }
    },
    config~,
  )
}

///|
test "appender command names cover every variant" {
  // Constructing each variant keeps the model's command vocabulary explicit and stops the
  // unused-constructor lint from masking a genuinely dead command.
  let commands : Array[AppenderCommand] = [
    Create("t"),
    BeginRow,
    AppendInt(1),
    AppendDouble(1.0),
    AppendString("s"),
    AppendBool(true),
    EndRow,
    AppendChunk(1),
    Flush,
    Close,
  ]
  inspect(commands.length(), content="10")
  for command in commands {
    inspect(command.name().length() > 0, content="true")
  }
}
