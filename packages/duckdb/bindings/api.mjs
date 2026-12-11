export class DuckDBError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "DuckDBError";
    this.code = code;
  }
}

function quoteIdent(name) {
  return `"${String(name).replaceAll('"', '""')}"`;
}

function sqlLiteral(value) {
  if (value === null || value === undefined) return "NULL";
  if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
  if (typeof value === "number") {
    return Number.isFinite(value) ? String(value) : "NULL";
  }
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) return `'${value.toISOString()}'`;
  return `'${String(value).replaceAll("'", "''")}'`;
}

function inferColumnType(rows, key) {
  let sawInt = false;
  let sawFloat = false;
  let sawBool = false;
  for (const row of rows) {
    const v = row[key];
    if (v === null || v === undefined) continue;
    if (typeof v === "boolean") {
      sawBool = true;
    } else if (typeof v === "number") {
      if (Number.isInteger(v)) sawInt = true;
      else sawFloat = true;
    } else if (typeof v === "bigint") {
      sawInt = true;
    } else {
      return "VARCHAR";
    }
  }
  if (sawFloat) return "DOUBLE";
  if (sawInt && !sawBool) return "BIGINT";
  if (sawBool && !sawInt) return "BOOLEAN";
  return "VARCHAR";
}

function parseCsv(csv, delimiter) {
  const rows = [];
  let row = [];
  let field = "";
  let inQuotes = false;
  for (let i = 0; i < csv.length; i += 1) {
    const ch = csv[i];
    if (inQuotes) {
      if (ch === '"' && csv[i + 1] === '"') {
        field += '"';
        i += 1;
      } else if (ch === '"') {
        inQuotes = false;
      } else {
        field += ch;
      }
    } else if (ch === '"' && field.length === 0) {
      // RFC 4180 opens a quote only at the start of a field. A quote mid-field is a
      // literal character; treating it as an opener would swallow the rest of the file.
      inQuotes = true;
    } else if (ch === '"') {
      field += ch;
    } else if (ch === delimiter) {
      row.push(field);
      field = "";
    } else if (ch === "\n" || ch === "\r") {
      row.push(field);
      rows.push(row);
      row = [];
      field = "";
      if (ch === "\r" && csv[i + 1] === "\n") i += 1;
    } else {
      field += ch;
    }
  }
  if (field.length > 0 || row.length > 0) {
    row.push(field);
    rows.push(row);
  }
  return rows.filter((r) => !(r.length === 1 && r[0] === ""));
}

function coerceCsvCell(cell) {
  if (cell === "") return null;
  if (cell === "true") return true;
  if (cell === "false") return false;
  if (/^-?\d+(\.\d+)?$/.test(cell)) return Number(cell);
  return cell;
}

export function createDatabaseClass(core) {
  // A caller that drops a Database without close() would otherwise leak the engine
  // database for the lifetime of the process: the slot lives in a module-level array.
  const finalizer = new FinalizationRegistry((handle) => core.close_db(handle));

  return class Database {
    #handle;

    constructor() {
      this.#handle = core.open_db();
      finalizer.register(this, this.#handle, this);
    }

    #execRaw(sql) {
      if (this.#handle === null) {
        throw new DuckDBError("invalid_handle", "Database is already closed");
      }
      const res = JSON.parse(core.exec_sql(this.#handle, sql));
      if (!res.ok) {
        throw new DuckDBError(res.code, res.message);
      }
      return res;
    }

    execute(sql) {
      this.#execRaw(sql);
    }

    queryResult(sql) {
      const { columns, rows } = this.#execRaw(sql);
      if (new Set(columns).size !== columns.length) {
        throw new DuckDBError(
          "duplicate_column",
          `queryResult cannot represent duplicate column names: ${columns.join(", ")}`,
        );
      }
      const objects = rows.map((values) => {
        const obj = {};
        for (let i = 0; i < columns.length; i += 1) {
          obj[columns[i]] = values[i];
        }
        return obj;
      });
      return { columns, rows: objects, rowCount: objects.length };
    }

    query(sql) {
      return this.queryResult(sql).rows;
    }

    register(tableName, rows) {
      if (!rows || rows.length === 0) {
        throw new DuckDBError("invalid_input", "register() requires at least one row");
      }
      if (rows[0] === null || typeof rows[0] !== "object") {
        throw new DuckDBError("invalid_input", "register() requires row objects");
      }
      const cols = Object.keys(rows[0]);
      if (cols.length === 0) {
        throw new DuckDBError("invalid_input", "register() requires at least one column");
      }
      for (const row of rows) {
        const keys = row === null || typeof row !== "object" ? [] : Object.keys(row);
        if (keys.length !== cols.length || cols.some((c) => !keys.includes(c))) {
          throw new DuckDBError(
            "invalid_input",
            "register() requires every row to have the same columns as the first row",
          );
        }
      }
      const tbl = quoteIdent(tableName);
      const colDefs = cols
        .map((c) => `${quoteIdent(c)} ${inferColumnType(rows, c)}`)
        .join(", ");

      // A caller can hold a transaction open with execute("BEGIN"). A second BEGIN aborts
      // that transaction in this engine, so wrap the replace only when none is open.
      const startedTx =
        this.#handle !== null && !core.in_transaction(this.#handle);
      if (startedTx) {
        this.execute("BEGIN");
      }

      try {
        this.execute(`DROP TABLE IF EXISTS ${tbl}`);
        this.execute(`CREATE TABLE ${tbl} (${colDefs})`);

        const batchSize = 500;
        for (let i = 0; i < rows.length; i += batchSize) {
          const slice = rows.slice(i, i + batchSize);
          const valuesSql = slice
            .map((row) => `(${cols.map((c) => sqlLiteral(row[c])).join(", ")})`)
            .join(", ");
          this.execute(`INSERT INTO ${tbl} VALUES ${valuesSql}`);
        }
        if (startedTx) {
          this.execute("COMMIT");
        }
      } catch (err) {
        if (startedTx) {
          try {
            this.execute("ROLLBACK");
          } catch {
            // Preserve the original failure.
          }
        }
        throw err;
      }
    }

    registerCsv(tableName, csv, options = {}) {
      if (typeof csv !== "string") {
        throw new DuckDBError("invalid_input", "registerCsv() requires a CSV string");
      }
      const delimiter = options.delimiter ?? ",";
      if (typeof delimiter !== "string" || delimiter.length !== 1) {
        throw new DuckDBError("invalid_input", "CSV delimiter must be one character");
      }
      const header = options.header ?? true;
      const parsed = parseCsv(csv, delimiter);
      if (parsed.length === 0) {
        throw new DuckDBError("invalid_input", "CSV input is empty");
      }
      const columns = header
        ? parsed[0]
        : parsed[0].map((_, idx) => `column${idx}`);
      if (new Set(columns).size !== columns.length) {
        throw new DuckDBError("invalid_input", "CSV header has duplicate column names");
      }
      const dataRows = header ? parsed.slice(1) : parsed;
      const objects = dataRows.map((cells) => {
        const obj = {};
        for (let i = 0; i < columns.length; i += 1) {
          obj[columns[i]] = coerceCsvCell(cells[i] ?? "");
        }
        return obj;
      });
      this.register(tableName, objects);
    }

    close() {
      if (this.#handle !== null) {
        finalizer.unregister(this);
        core.close_db(this.#handle);
        this.#handle = null;
      }
    }
  };
}
