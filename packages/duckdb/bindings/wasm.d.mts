// A value import is needed for `typeof Database`; a `import type` binding cannot be used
// in a type query.
import { Database } from "./js.mjs";

export type {
  CsvOptions,
  Database,
  DuckDBError,
  DuckDBErrorCode,
  QueryResult,
  Row,
} from "./js.mjs";

export interface WasmDuckDBModule {
  Database: typeof Database;
}

// `BufferSource` lives in lib.dom; a Node-only TypeScript project does not have it.
export declare function loadDuckDB(
  bytes: ArrayBuffer | ArrayBufferView,
): Promise<WasmDuckDBModule>;
