// Step 2 verification: homogeneous schema, correct fragmentation, no overlap, Node2 + Node3 == Node1.
const fs = require('fs'), path = require('path');
const C = require('../src/cluster');
(async () => {
  const lines = []; let bad = 0;
  const out = (l) => { console.log(l); lines.push(l); };
  const say = (ok, msg) => { out(`${ok ? '[ok] ' : '[BAD]'} ${msg}`); if (!ok) bad++; };
  const q = async (n, sql) => (await C.pools[n].query(sql))[0];
  const schema = {};
  for (const n of C.NODES) schema[n] = JSON.stringify((await q(n, 'SHOW COLUMNS FROM trips')).map((c) => [c.Field, c.Type, c.Null, c.Key]));
  say(schema[1] === schema[2] && schema[2] === schema[3], 'schema identical on all 3 nodes (homogeneous)');
  const cnt = {}, months = {};
  for (const n of C.NODES) {
    cnt[n] = (await q(n, 'SELECT COUNT(*) c FROM trips'))[0].c;
    months[n] = (await q(n, 'SELECT MIN(MONTH(pickup_datetime)) a, MAX(MONTH(pickup_datetime)) b, COUNT(DISTINCT MONTH(pickup_datetime)) d FROM trips'))[0];
    out(`  node ${n}: ${cnt[n]} rows, months ${months[n].a}-${months[n].b} (${months[n].d} distinct)`);
  }
  say(months[1].d === 12, 'central contains all 12 months');
  say(months[2].a === 1 && months[2].b === 6, 'node 2 holds only Jan-Jun');
  say(months[3].a === 7 && months[3].b === 12, 'node 3 holds only Jul-Dec');
  say(cnt[2] + cnt[3] === cnt[1], `node2 (${cnt[2]}) + node3 (${cnt[3]}) = node1 (${cnt[1]})`);
  const ids2 = new Set((await q(2, 'SELECT trip_id FROM trips')).map((r) => r.trip_id));
  const overlap = (await q(3, 'SELECT trip_id FROM trips')).filter((r) => ids2.has(r.trip_id)).length;
  say(overlap === 0, 'node 2 and node 3 have no overlapping rows');
  const cs = await C.consistency();
  say(cs.consistent, 'row-level checksums: central fragment == node fragment (rows identical)');
  const dir = path.join(__dirname, 'results'); fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, 'step2_verification.log'), lines.join('\n'));
  await C.close(); process.exit(bad ? 1 : 0);
})();
