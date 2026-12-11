import * as core from "./core.mjs";
import { createDatabaseClass } from "./api.mjs";

export { DuckDBError } from "./api.mjs";
export const Database = createDatabaseClass(core);
