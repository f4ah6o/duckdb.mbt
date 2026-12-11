export type Row = Record<string, unknown>;

export interface QueryResult<T extends Row = Row> {
  columns: string[];
  rows: T[];
  rowCount: number;
}

export interface CsvOptions {
  header?: boolean;
  delimiter?: string;
}

/** Stable engine categories plus the binding's own input and handle errors. */
export type DuckDBErrorCode =
  | "parser"
  | "binder"
  | "catalog"
  | "conversion"
  | "invalid_input"
  | "constraint"
  | "not_supported"
  | "internal"
  | "interrupted"
  | "transaction"
  | "invalid_handle"
  | "duplicate_column";

export declare class DuckDBError extends Error {
  readonly code: DuckDBErrorCode;
  constructor(code: DuckDBErrorCode, message: string);
}

export declare class Database {
  constructor();
  execute(sql: string): void;
  query<T extends Row = Row>(sql: string): T[];
  queryResult<T extends Row = Row>(sql: string): QueryResult<T>;
  register(tableName: string, rows: readonly Row[]): void;
  registerCsv(tableName: string, csv: string, options?: CsvOptions): void;
  close(): void;
}
