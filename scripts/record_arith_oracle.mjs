// Run from the repository root with the locked node-api. The optional probe
// path is in a separate archive of the baseline, never the production tree.
import { writeFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';

const conn = await (await DuckDBInstance.create(':memory:')).connect();
const rows = async sql => (await conn.runAndReadAll(sql)).getRows();
const [[version]] = await rows('SELECT version()');
if (version !== 'v2.0.1') throw Error(`expected v2.0.1, got ${version}`);
const seed = 0xa1130003;
let state = seed;
function small() { state = (Math.imul(state, 1664525) + 1013904223) >>> 0; return state % 201 - 100; }
const setup = [], fixtures = [];
async function table(name, data) {
  for (const sql of [`CREATE TABLE ${name}(id INTEGER, g BOOLEAN, a INTEGER, b INTEGER)`,
    `INSERT INTO ${name} VALUES ` + data.map(([a,b], i) => `(${i},${i === 2 || i === 3 ? 'NULL' : i !== 0},${a},${b})`).join(',')]) {
    await rows(sql); setup.push(sql);
  }
}
async function record(scope, sql) {
  let outcome;
  try { outcome = {rows:(await rows(sql)).map(r => r.map(x => x === null ? 'NULL' : String(x)).join('|'))}; }
  catch(e) {
    if (!e.message.startsWith('Out of Range Error: Overflow in ')) throw e;
    outcome = {error:{category:'out_of_range', message:e.message}};
  }
  fixtures.push({scope, sql, ...outcome});
}
const lo = -2147483648, hi = 2147483647;
const operators = [
  ['+', 'add', [[hi,1],[lo,-1],[hi-1,1],[lo+1,-1]]],
  ['-', 'sub', [[lo,1],[hi,-1],[hi-1,-1],[lo+1,1]]],
  ['*', 'mul', [[46341,46341],[lo,2],[hi,1],[lo,1],[lo,-1],[46340,46340]]],
];
await table('ar_small', [[7,2],[null,2],[7,null],[null,null],...Array.from({length:16},()=>[small(),small()])]);
for (const [op, tag, pairs] of operators) {
  const atom = n => n < 0 ? `CAST(${n} AS INTEGER)` : String(n);
  for (const [left,right] of [['CAST(NULL AS INTEGER)','2147483647'],['2147483647','CAST(NULL AS INTEGER)'],['CAST(NULL AS INTEGER)','CAST(NULL AS INTEGER)']])
    await record('constant', `SELECT ${left} ${op} ${right}`);
  for (const [i,[a,b]] of pairs.entries()) {
    await record('constant', `SELECT ${atom(a)} ${op} ${atom(b)}`);
    const t = `ar_${tag}${i}`;
    await table(t, [[a,b],[7,2],[null,2],[7,null]]);
    const e = `a ${op} b`, p = `(${e}) > 0`;
    await record('projection', `SELECT id, ${e} FROM ${t} ORDER BY id`);
    await record('filter', `SELECT id FROM ${t} WHERE ${p} ORDER BY id`);
    if (i === 0) {
      for (const gate of ['g','(NOT g)','TRUE','FALSE','NULL']) for (const connector of ['AND','OR']) {
        for (const expr of [`${gate} ${connector} ${p}`, `${p} ${connector} ${gate}`]) {
          await record('guarded_projection', `SELECT id, ${expr} FROM ${t} ORDER BY id`);
          await record('guarded_filter', `SELECT id FROM ${t} WHERE ${expr} ORDER BY id`);
        }
      }
    }
  }
  for (const e of [`a ${op} b`, `a ${op} 2`, `2 ${op} b`]) {
    await record('projection', `SELECT id, ${e} FROM ar_small ORDER BY id`);
    for (const cmp of ['=','<>','<','<=','>','>=']) for (const p of [`(${e}) ${cmp} 0`,`0 ${cmp} (${e})`])
      await record('filter', `SELECT id FROM ar_small WHERE ${p} ORDER BY id`);
  }
}
for (const gate of ['FALSE','TRUE','NULL']) for (const op of ['AND','OR']) {
  const p = '(2147483647 + 1 > 0)';
  for (const expr of [`${gate} ${op} ${p}`, `${p} ${op} ${gate}`]) {
    await record('guarded_projection', `SELECT ${expr}`);
    await record('guarded_filter', `SELECT 1 WHERE ${expr}`);
  }
}
const j = JSON.stringify;
const preamble = ['///|','test "pinned signed INTEGER arithmetic SQL" {','  let db = Database::new()',...setup.map(sql => `  ignore(run(db, ${j(sql)}))`)];
const probe = process.argv[2];
if (probe) {
  const lines = [...preamble];
  fixtures.forEach(({sql,scope},i) => {
    if (!scope.startsWith('guarded')) return;
    for (const engine of ['execute','execute_reference']) lines.push(`  println("BASE|${i}|${engine}|" + (match db.${engine}(${j(sql)}) { Ok(o) => "rows|" + text_of(o); Err(e) => "error|" + e.category().name() + "|" + e.message() }))`);
  });
  writeFileSync(probe, lines.concat('}', '').join('\n'));
} else {
  const lines = [...preamble,
    '  let check = fn(sql : String, expected : String, err : Bool, route : String) raise {',
    '    let saved = arith_route_hook.val', '    defer { arith_route_hook.val = saved }',
    '    for reference in [false, true] {', '      let matches = []',
    '      arith_route_hook.val = Some(fn(is_filter, hit) { if hit { matches.push(if is_filter { "filter" } else { "projection" }) } })',
    '      let result = if reference { db.execute_reference(sql) } else { db.execute(sql) }',
    '      if route == "guarded" { assert_true(matches.is_empty(), msg=sql); continue }',
    '      match result {', '        Err(e) => { assert_true(err, msg=sql + e.message()); assert_eq(e.category().name(), "invalid_input", msg=sql); assert_true(e.message().contains("out of range"), msg=sql + e.message()) }',
    '        Ok(o) => { assert_false(err, msg=sql); assert_eq(text_of(o), expected, msg=sql) }', '      }',
    '      if route != "" { assert_true(matches.contains(route), msg=sql) }', '    }', '  }'];
  for (const f of fixtures) {
    // Guarded SQL is an observation, not an eager evaluation contract.
    if (f.scope.startsWith('guarded')) {
      lines.push(`  check(${j(f.sql)}, "", false, "guarded")`);
      continue;
    }
    // Negative boundary constants have explicit casts for the oracle's type;
    // those casts remain outside the source-level whitelist.
    const route = f.scope === 'constant' ? (f.sql.includes('CAST') ? '' : 'projection') : f.scope;
    lines.push(`  check(${j(f.sql)}, ${j(f.rows?.join(' ; ') ?? '')}, ${!!f.error}, ${j(route)})`);
  }
  writeFileSync('tests/differential/arith-oracle.json', j({version,seed,setup,fixtures},null,2)+'\n');
  writeFileSync('src/engine/arith_oracle_generated_wbtest.mbt', lines.concat('}', '').join('\n'));
}
