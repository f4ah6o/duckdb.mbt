// Generate a historical observation, NOT expectations for the verified path.
// Usage (repo root): node scripts/record_arith_oracle.mjs ../baseline/src/engine/probe_wbtest.mbt
// In the archived baseline: moon test src/engine/probe_wbtest.mbt --target js > probe.log
// Then: node scripts/summarize_arith_baseline.mjs ../baseline/probe.log <baseline-commit>
import {readFileSync, writeFileSync} from 'node:fs';
const [log,commit] = process.argv.slice(2);
if (!/^[a-f\d]{40}$/.test(commit)) throw Error('expected full baseline commit');
const {version,seed,fixtures} = JSON.parse(readFileSync('tests/differential/arith-oracle.json','utf8'));
const observations = new Map();
for (const line of readFileSync(log,'utf8').split('\n').filter(s=>s.startsWith('BASE|'))) {
  const [,i,path,kind,...rest] = line.split('|');
  const f = fixtures[Number(i)];
  if (!f?.scope.startsWith('guarded')) throw Error('unexpected query index');
  const o = observations.get(i) ?? {sql:f.sql};
  if (path in o || !['execute','execute_reference'].includes(path)) throw Error('unexpected or duplicate path');
  const outcome = kind === 'rows' ? {rows:rest[0] === '' ? [] : rest.join('|').split(' ; ')} : {error:{category:rest[0],message:rest.slice(1).join('|')}};
  const matchesOracle = kind === 'rows' ? JSON.stringify(f.rows) === JSON.stringify(outcome.rows) :
    kind === 'error' && f.error?.category === 'out_of_range' && outcome.error.category === 'invalid_input' && outcome.error.message.includes('out of range');
  o[path] = {...outcome,matchesOracle}; observations.set(i,o);
}
const measured = [...observations.values()];
if (measured.length !== fixtures.filter(f => f.scope.startsWith('guarded')).length || measured.some(o => !o.execute || !o.execute_reference)) throw Error('incomplete probe');
writeFileSync('tests/differential/arith-guarded-baseline.json',JSON.stringify({commit,target:'js',version,seed,observations:measured},null,2)+'\n');
