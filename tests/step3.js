// Step 3 simulations: concurrency control + replication. Usage: node tests/step3.js [runs=3]
// Case 1: concurrent reads | Case 2: writer + readers | Case 3: concurrent writers (update/update, update/delete)
// plus an isolation-level comparison (justifies the isolation level chosen). Log -> tests/results/step3-*.log
const fs = require('fs'), path = require('path');
const C = require('../src/cluster');
const RUNS = +process.argv[2] || 3;
const lines = [];
const P = (s) => { console.log(s); lines.push(s); };
const KEYS = ['version', 'origin_node', 'is_deleted', 'fare_amount', 'trip_distance', 'payment_type', 'pu_location_id'];
const same = (a, b) => !!a && !!b && KEYS.every((k) => a[k] === b[k]);
const local = async (n, id) => (await C.readLocal(n, id, 0, true)).row;
async function pick(n, k = 1) {   // random live rows from node n (n=2 -> Jan-Jun rows, n=3 -> Jul-Dec rows)
  const [r] = await C.pools[n].query('SELECT * FROM trips WHERE is_deleted=0 ORDER BY trip_id LIMIT ? OFFSET ?', [k, Math.floor(Math.random() * 20000)]);
  return k === 1 ? r[0] : r;
}
async function converged(id, nodes, timeout = 10000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    await C.flushAll();
    const rows = await Promise.all(nodes.map((n) => local(n, id)));
    if (rows.every((r) => same(r, rows[0]))) return rows[0];
    await C.sleep(200);
  }
  return null;
}
function scenario(name) { const s = { name, pass: true, checks: [] }; s.check = (d, ok, detail = '') => { s.checks.push({ d, ok: !!ok, detail }); if (!ok) s.pass = false; }; return s; }

const cases = {
  async case1() {
    const s = scenario('Case #1: concurrent transactions on 3 nodes READ the same item');
    const row = await pick(2);
    const rs = await Promise.all([1, 2, 3].map((n) => C.read(n, row.trip_id, 600)));
    s.check('all 3 concurrent reads succeed', rs.every((r) => r.row), `served by nodes ${rs.map((r) => r.servedBy)}; ${rs.map((r) => r.ms + 'ms')}`);
    s.check('every node returns identical data', rs.every((r) => same(r.row, rs[0].row)));
    s.check('reads are repeatable inside each transaction', rs.every((r) => r.repeatable));
    s.check('readers did not block each other (total ~ one hold time)', Math.max(...rs.map((r) => r.ms)) < 1500, `max ${Math.max(...rs.map((r) => r.ms))}ms`);
    return s;
  },
  async case2() {
    const s = scenario('Case #2: one WRITE (node 2) while nodes 1 and 3 READ the same item');
    const row = await pick(2);
    const nf = +(row.fare_amount + 1).toFixed(2);
    const readers = [1, 3].map((n) => C.read(n, row.trip_id, 800));
    await C.sleep(250);
    const w = await C.write(2, { type: 'update', id: row.trip_id, fields: { fare_amount: nf } });
    const rr = await Promise.all(readers);
    s.check('writer commits and replicates', w.replication[1] === 'replicated', JSON.stringify(w.replication));
    s.check('readers not blocked by the writer', rr.every((r) => r.ms < 1500), rr.map((r) => r.ms + 'ms').join(' '));
    s.check('each reader saw one consistent snapshot (repeatable read)', rr.every((r) => r.repeatable));
    s.check('readers saw only committed values (old or new)', rr.every((r) => [row.fare_amount, nf].includes(r.row.fare_amount)), `old ${row.fare_amount} new ${nf} saw ${rr.map((r) => r.row.fare_amount)}`);
    const fin = await converged(row.trip_id, [1, 2]);
    s.check('central and node 2 converge to the new value', fin && fin.fare_amount === nf);
    return s;
  },
  async case3a() {
    const s = scenario('Case #3a: concurrent UPDATES of the same item from nodes 1, 2 and 3');
    const row = await pick(3);
    const fares = { 1: 111.11, 2: 222.22, 3: 333.33 };
    const rs = await Promise.all([1, 2, 3].map((n) => C.write(n, { type: 'update', id: row.trip_id, fields: { fare_amount: fares[n] } }).catch((e) => ({ error: e.message }))));
    s.check('all writes committed (no errors / deadlock failures)', rs.every((r) => !r.error), rs.map((r) => r.error || `ok via node ${r.handledBy}`).join('; '));
    const fin = await converged(row.trip_id, [1, 3]);
    s.check('central and node 3 hold identical final row', !!fin);
    s.check('final value is one of the submitted values (no corrupted merge)', fin && Object.values(fares).includes(fin.fare_amount), fin ? `fare=${fin.fare_amount} version=${fin.version} origin=${fin.origin_node}` : '');
    return s;
  },
  async case3b() {
    const s = scenario('Case #3b: concurrent UPDATE (node 1) vs DELETE (node 2) of the same item');
    const row = await pick(2);
    const rs = await Promise.all([
      C.write(1, { type: 'update', id: row.trip_id, fields: { fare_amount: 77.77 } }).catch((e) => ({ error: e.message })),
      C.write(2, { type: 'delete', id: row.trip_id }).catch((e) => ({ error: e.message }))]);
    s.check('no server errors', rs.every((r) => !r.error), rs.map((r) => r.error || 'ok').join('; '));
    const fin = await converged(row.trip_id, [1, 2]);
    s.check('central and node 2 converge to the same state', !!fin, fin ? `is_deleted=${fin.is_deleted} version=${fin.version}` : '');
    return s;
  },
  async consistency() {
    const s = scenario('Global consistency after the case: central == node2 + node3');
    await C.flushAll();
    const c = await C.consistency();
    s.check('fragment checksums match', c.consistent, JSON.stringify(c.fragments));
    return s;
  },
};

// Isolation comparison: reader txn (read, wait 600ms, read) on node 2 while a writer updates the same row.
async function isolationExperiment() {
  P('\n===== ISOLATION LEVEL COMPARISON =====');
  P('level            | reader repeatable | writer latency(ms) | mixed workload: 60 ops (45 reads, 15 writes on 5 hot rows)');
  for (const lvl of C.ISOLATION_LEVELS) {
    C.state.isolation = lvl;
    const row = await pick(2);
    const reader = C.readLocal(2, row.trip_id, 600);
    await C.sleep(150);
    const w = await C.write(2, { type: 'update', id: row.trip_id, fields: { fare_amount: row.fare_amount + 1 } }).catch((e) => ({ ms: -1, error: e.message }));
    const rd = await reader;
    const hot = await pick(2, 5);
    const workload = async () => {
      let errors = 0; const ops = [];
      for (let i = 0; i < 60; i++) {
        const r = hot[i % 5];
        ops.push(i % 4 === 3
          ? C.write([1, 2][i % 2], { type: 'update', id: r.trip_id, fields: { fare_amount: 10 + i } }).catch(() => { errors++; })
          : C.read([1, 2, 3][i % 3], r.trip_id, 80).catch(() => { errors++; }));
      }
      await Promise.all(ops); return errors;
    };
    await workload();                                  // warm-up (connections) so levels are comparable
    const t0 = Date.now(); const errors = await workload();
    P(`${lvl.padEnd(16)} | ${String(rd.repeatable).padEnd(17)} | ${String(w.error ? 'ERR ' + w.error : w.ms).padEnd(18)} | ${Date.now() - t0}ms, ${errors} errors`);
  }
  C.state.isolation = 'REPEATABLE READ';
}

(async () => {
  C.state.isolation = 'REPEATABLE READ';
  let total = 0, failed = 0;
  for (let run = 1; run <= RUNS; run++) {
    P(`\n===== RUN ${run}/${RUNS} (isolation: ${C.state.isolation}) =====`);
    for (const name of ['case1', 'case2', 'case3a', 'case3b', 'consistency']) {
      const r = await cases[name]();
      total++; if (!r.pass) failed++;
      P(`${r.pass ? 'PASS' : 'FAIL'}  ${r.name}`);
      r.checks.forEach((c) => P(`   ${c.ok ? '[ok] ' : '[BAD]'} ${c.d}${c.detail ? '  -> ' + c.detail : ''}`));
    }
  }
  P(`\nSUMMARY: ${total - failed}/${total} scenario executions passed`);
  await isolationExperiment();
  const dir = path.join(__dirname, 'results'); fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, `step3-${new Date().toISOString().replace(/[:.]/g, '-')}.log`), lines.join('\n'));
  await C.close(); process.exit(failed ? 1 : 0);
})();
