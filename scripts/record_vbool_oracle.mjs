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
    mbt.push(`  assert_eq(match vbool_eval(${kernel.get(sql)}, vbool_batch(Relation::unit(1), [], []), 0) { VT => "true"; VF => "false"; VU => "NULL" }, ${JSON.stringify(result[0])})`);
  }
  const route = sql.includes(' WHERE ') ? ', verified=true' : '';
  mbt.push(`  vbool_assert_sql(db, ${JSON.stringify(sql)}, ${JSON.stringify(result.join(' ; '))}${route})`);
}
// Give the column a declared INTEGER type: the SQL spelling of INT32_MIN
// need not itself bind as an INTEGER literal. Both engines use the same setup.
const data = [[-2147483648, false], [-1, null], [0, true], [1, false], [2147483647, true], [null, true], [null, false]];
const setup = [
  'CREATE TABLE oracle_i(id INTEGER, flag BOOLEAN, i INTEGER)',
  'INSERT INTO oracle_i VALUES ' + data.map(([i, b], id) => `(${id},${b},${i})`).join(','),
];
mbt.push('}', '', '///|', 'test "pinned v2.0.1 live nullable INTEGER comparisons" {', '  let db = Database::new()');
for (const sql of setup) {
  await rows(sql);
  mbt.push(`  ignore(run(db, ${JSON.stringify(sql)}))`);
}
// The direct readout must distinguish false from unknown, unlike WHERE.
const scalars = (xs, ctor) => xs.map(x => x === null ? 'Null' : `${ctor}(${x})`).join(', ');
mbt.push(`  let rel : Relation = { names: ["flag", "i"], types: [Boolean, Integer], row_count: ${data.length}, columns: [column_from_scalars(Boolean, [${scalars(data.map(r => r[1]), 'Bool')}]), column_from_scalars(Integer, [${scalars(data.map(r => r[0]), 'Int')}])] }`,
  `  let check = fn(p : BoundExpr, expected : Array[String]) raise {`,
  `    let bs = []`, `    let xs = []`,
  `    guard vbool_lower(p, bs, xs) is Some(e) else { fail("oracle projection did not lower") }`,
  `    let batch = vbool_batch(rel, bs, xs)`,
  `    let actual = []`, `    for r = 0; r < rel.row_count; r = r + 1 {`,
  `      actual.push(match vbool_eval(e, batch, r) { VT => "true"; VF => "false"; VU => "NULL" })`,
  `    }`, `    assert_eq(actual, expected)`, `  }`);
const col = 'BColumn(1, Integer)', flag = 'BColumn(0, Boolean)';
const lit = n => `BLiteral(Int(${n}), Integer)`;
const bin = (op, a, b) => `BBinary(${op}, ${a}, ${b}, Boolean)`;
const comparisons = [];
for (const [op, tag] of Object.entries({'=':'Eq', '<>':'NotEq', '<':'Lt', '<=':'LtEq', '>':'Gt', '>=':'GtEq'})) {
  comparisons.push([`i ${op} 0`, bin(tag, col, lit(0)), true], [`0 ${op} i`, bin(tag, lit(0), col), true]);
}
comparisons.push(
  ['2147483647 = i', bin('Eq', lit(2147483647), col), true],
  // At INT32_MIN the SQL binder casts the column to BIGINT and negates a
  // BIGINT literal. Only the manually constructed INTEGER node is eligible.
  ['i = -2147483648', bin('Eq', col, lit(-2147483648)), false],
  ['NOT (flag AND (i < 0 OR 1 = i))', `BUnary(Not, ${bin('And', flag, bin('Or', bin('Lt', col, lit(0)), bin('Eq', lit(1), col)))}, Boolean)`, true],
  ['flag OR i = id', null, false], ['i >= 0 AND id + 1 = 2', null, false],
  ['CAST(i AS BIGINT) = 1', null, false], ['i < 2147483648', null, false],
  ['i > -1', null, false], ['i = NULL', null, false],
  ['i = CAST(1 AS INTEGER)', null, false],
);
for (const [expr, direct, verified] of comparisons) {
  for (const projection of [true, false]) {
    const sql = projection ? `SELECT id, ${expr} FROM oracle_i ORDER BY id` : `SELECT id FROM oracle_i WHERE ${expr} ORDER BY id`;
    const measured = (await rows(sql)).map(row => row.map(x => x === null ? 'NULL' : String(x)));
    const result = measured.map(row => row.join('|'));
    fixtures.push({sql, rows: result});
    if (projection && direct) mbt.push(`  check(${direct}, ${JSON.stringify(measured.map(row => row[1]))})`);
    mbt.push(`  vbool_assert_sql(db, ${JSON.stringify(sql)}, ${JSON.stringify(result.join(' ; '))}${projection ? '' : `, verified=${verified}`})`);
  }
}
writeFileSync('tests/differential/vbool-oracle.json', JSON.stringify({version, seed, setup, fixtures}, null, 2)+'\n');
writeFileSync('src/engine/vbool_oracle_generated_wbtest.mbt', mbt.concat('}', '').join('\n'));
