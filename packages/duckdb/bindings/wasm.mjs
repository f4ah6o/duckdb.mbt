import { createDatabaseClass } from "./api.mjs";

export { DuckDBError } from "./api.mjs";

// MoonBit's wasm-gc runtime imports `spectest.print_char` for `println`, and the
// js-string builtins let it read and write JS strings without copying them.
export async function loadDuckDB(bytes) {
  const { instance } = await WebAssembly.instantiate(
    bytes,
    { spectest: { print_char() {} } },
    { builtins: ["js-string"], importedStringConstants: "_" },
  );
  return {
    Database: createDatabaseClass(instance.exports),
  };
}
