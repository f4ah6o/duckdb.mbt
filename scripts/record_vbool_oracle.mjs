// Run from the repository root. Never substitute a local, unpinned CLI.
import { writeFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';

const conn = await (await DuckDBInstance.create(':memory:')).connect();
async function rows(sql) {
  return (await conn.runAndReadAll(sql)).getRows();
}
const [[version]] = await rows('select version()');
if (version !== 'v2.0.1') throw Error(`expected v2.0.1, got ${version}`);
const values = ['TRUE', 'FALSE', 'NULL'];
const cases = [];
const tri = { TRUE: 'VT', FALSE: 'VF', NULL: 'VU' };
const literal = a => `VLit(${tri[a]})`;
const kernel = new Map();
for (const op of ['AND', 'OR']) for (const a of values) for (const b of values) {
  const sql = `SELECT ${a} ${op} ${b}`;
  kernel.set(sql, `${op === 'AND' ? 'VAnd' : 'VOr'}(${literal(a)}, ${literal(b)})`);
  cases.push(sql);
}
for (const a of values) {
  const sql = `SELECT NOT ${a}`;
  kernel.set(sql, `VNot(${literal(a)})`);
  cases.push(sql);
}
for (const a of values) cases.push(`SELECT 1 WHERE ${a}`);
const seed = 0x763b001;
let state = seed;
const pick = xs => xs[((state = (Math.imul(state, 1664525) + 1013904223) >>> 0) >>> 8) % xs.length];
function expr(depth) {
  if (!depth) return pick(['a', 'b', ...values]);
  const op = pick(['NOT', 'AND', 'OR']);
  return op === 'NOT' ? `(NOT ${expr(depth-1)})` : `(${expr(depth-1)} ${op} ${expr(depth-1)})`;
}
const table = values.flatMap((a, i) => values.map((b, j) => `(${3*i+j},${a},'noise',${b})`));
for (const depth of [2, 3]) {
  const expressions = new Set();
  while (expressions.size < 24) expressions.add(expr(depth));
  for (const e of expressions) cases.push(`SELECT id FROM (VALUES ${table}) t(id,a,pad,b) WHERE ${e} ORDER BY id`);
}
const fixtures = [];
const mbt = ['///|', 'test "pinned v2.0.1 live nullable Boolean SQL" {', '  let db = Database::new()'];
for (const sql of cases) {
  const result = (await rows(sql)).map(row => row.map(x => x === null ? 'NULL' : String(x)).join('|'));
  fixtures.push({sql, rows: result});
  if (kernel.has(sql)) {
    mbt.push(`  assert_eq(match vbool_eval(${kernel.get(sql)}, vbool_batch(Relation::unit(1), []), 0) { VT => "true"; VF => "false"; VU => "NULL" }, ${JSON.stringify(result[0])})`);
  }
  const route = sql.includes(' WHERE ') ? ', verified=true' : '';
  mbt.push(`  vbool_assert_sql(db, ${JSON.stringify(sql)}, ${JSON.stringify(result.join(' ; '))}${route})`);
}
writeFileSync('tests/differential/vbool-oracle.json', JSON.stringify({version, seed, fixtures}, null, 2)+'\n');
writeFileSync('src/engine/vbool_oracle_generated_wbtest.mbt', mbt.concat('}', '').join('\n'));
