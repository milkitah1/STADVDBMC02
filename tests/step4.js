// Step 4 simulations: global failure and recovery. Usage: node tests/step4.js [runs=3]
// Case #1: Node 2/3 -> Central replication fails (insert/update) | Case #2: Central recovers missed writes
// Case #3: Central -> Node 2/3 replication fails (insert/update) | Case #4: Node 2/3 recovers missed writes
// All cases run with concurrent transactions and verify user shielding (failover) + global consistency.
// Log -> tests/results/step4-*.log
const fs = require('fs'), path = require('path');
const C = require('../src/cluster');
const S4 = require('../src/step4');

const RUNS = +process.argv[2] || 3;
const lines = [];
const P = (s) => { console.log(s); lines.push(s); };
const local = async (n, id) => (await C.readLocal(n, id, 0, true)).row;

async function pick(n) {
  const [r] = await C.pools[n].query(
    'SELECT * FROM trips WHERE is_deleted=0 ORDER BY trip_id LIMIT 1 OFFSET ?',
    [Math.floor(Math.random() * 20000)],
  );
  return r[0];
}

function sampleInsert(frag, fare) {
  return {
    pickup_datetime: frag === 2 ? '2025-04-10 12:00:00' : '2025-10-10 12:00:00',
    pu_location_id: frag === 2 ? 142 : 237,
    trip_distance: frag === 2 ? 2.8 : 6.1,
    fare_amount: fare,
    payment_type: 1,
  };
}

function scenario(name) {
  const s = { name, pass: true, checks: [] };
  s.check = (d, ok, detail = '') => { s.checks.push({ d, ok: !!ok, detail }); if (!ok) s.pass = false; };
  return s;
}

async function runPairCentral(frag) {
  // ---- Case #1: Fragment (Node 2 or 3) -> Central replication fails on INSERT & UPDATE ----
  const s1 = scenario(`Case #1: Replication Node ${frag} -> Central (Node 1) fails on insert/update`);
  const row = await pick(frag);
  const updFare1 = +(row.fare_amount + 4.5).toFixed(2);
  const updFare2 = +(row.fare_amount + 6.5).toFixed(2);
  const insFare = +(29.5 + frag).toFixed(2);

  S4.crashNode(1);
  const [ins, upd, foRead, foWrite] = await Promise.all([
    S4.failoverWrite(frag, { type: 'insert', fields: sampleInsert(frag, insFare) }),
    S4.failoverWrite(frag, { type: 'update', id: row.trip_id, fields: { fare_amount: updFare1 } }),
    S4.failoverRead(1, row.trip_id, 200),
    S4.failoverWrite(1, { type: 'update', id: row.trip_id, fields: { fare_amount: updFare2 } }),
  ]);

  const insertedId = ins.row.trip_id;
  const pending1 = await S4.pendingOutbox();
  const details1 = await S4.outboxDetails(10);
  const queuedForCentral = (details1[frag] || []).filter((e) => e.target === 1);

  s1.check('INSERT commits locally on fragment node and queues replication to central', ins.handledBy === frag && ins.replication[1] === 'queued', `trip_id=${insertedId} repl=${JSON.stringify(ins.replication)}`);
  s1.check('UPDATE commits locally on fragment node and queues replication to central', upd.handledBy === frag && upd.replication[1] === 'queued', `trip_id=${row.trip_id} repl=${JSON.stringify(upd.replication)}`);
  s1.check('user READ issued at down central fails over transparently to fragment', foRead.row && foRead.servedBy === frag && foRead.failover === true, `servedBy=${foRead.servedBy} failover=${foRead.failover}`);
  s1.check('user WRITE issued at down central fails over transparently to fragment', foWrite.handledBy === frag && foWrite.failover === true && foWrite.replication[1] === 'queued', `handledBy=${foWrite.handledBy} failover=${foWrite.failover}`);
  s1.check('outbox on fragment holds queued entries with error/attempts recorded', (pending1[frag] || 0) >= 3 && queuedForCentral.every((e) => e.attempts >= 1 && e.last_error), `pending=${JSON.stringify(pending1)}`);

  // ---- Case #2: Central recovers after missing INSERT & UPDATE while concurrent txns run ----
  const s2 = scenario(`Case #2: Central (Node 1) recovers missed insert/update from Node ${frag} under concurrency`);
  const liveFare = +(row.fare_amount + 9.75).toFixed(2);
  const [rec, liveUpd, liveRd] = await Promise.all([
    S4.recoverNode(1),
    S4.failoverWrite(frag, { type: 'update', id: row.trip_id, fields: { fare_amount: liveFare } }),
    S4.failoverRead(frag, insertedId, 150),
  ]);
  await S4.flushAll();

  const pending2 = await S4.pendingOutbox();
  const [cIns, fIns, cUpd, fUpd, globalCons] = await Promise.all([
    local(1, insertedId), local(frag, insertedId),
    local(1, row.trip_id), local(frag, row.trip_id),
    C.consistency(),
  ]);

  s2.check('central recovery replays queued outbox entries', rec.pushedFromOutbox >= 3, JSON.stringify(rec));
  s2.check('concurrent write & read succeed during recovery', !liveUpd.error && liveRd.row && liveRd.row.trip_id === insertedId, `liveUpd=${liveUpd.row.fare_amount}`);
  s2.check('all outboxes drained to 0 after recovery', Object.values(pending2).every((v) => v === 0), JSON.stringify(pending2));
  s2.check('missed INSERT matches on Central and fragment', S4.sameRow(cIns, fIns) && cIns.fare_amount === insFare, cIns ? `fare=${cIns.fare_amount} v=${cIns.version}` : 'missing');
  s2.check('missed + concurrent UPDATE matches on Central and fragment', S4.sameRow(cUpd, fUpd), cUpd ? `fare=${cUpd.fare_amount} v=${cUpd.version}` : 'missing');
  s2.check('global consistency holds (Node 1 == Node 2 + Node 3)', globalCons.consistent, JSON.stringify(globalCons.fragments));

  return [s1, s2];
}

async function runPairFragment(frag) {
  // ---- Case #3: Central -> Fragment (Node 2 or 3) replication fails on INSERT & UPDATE ----
  const s3 = scenario(`Case #3: Replication Central (Node 1) -> Node ${frag} fails on insert/update`);
  const row = await pick(frag);
  const updFare1 = +(row.fare_amount + 5.25).toFixed(2);
  const updFare2 = +(row.fare_amount + 8.25).toFixed(2);
  const insFare = +(39.5 + frag).toFixed(2);

  S4.crashNode(frag);
  const [ins, upd, foRead, foWrite] = await Promise.all([
    S4.failoverWrite(1, { type: 'insert', fields: sampleInsert(frag, insFare) }),
    S4.failoverWrite(1, { type: 'update', id: row.trip_id, fields: { fare_amount: updFare1 } }),
    S4.failoverRead(frag, row.trip_id, 200),
    S4.failoverWrite(frag, { type: 'update', id: row.trip_id, fields: { fare_amount: updFare2 } }),
  ]);

  const insertedId = ins.row.trip_id;
  const pending3 = await S4.pendingOutbox();
  const details3 = await S4.outboxDetails(10);
  const queuedForFrag = (details3[1] || []).filter((e) => e.target === frag);

  s3.check('INSERT commits at Central and queues replication to fragment', ins.handledBy === 1 && ins.replication[frag] === 'queued', `trip_id=${insertedId} repl=${JSON.stringify(ins.replication)}`);
  s3.check('UPDATE commits at Central and queues replication to fragment', upd.handledBy === 1 && upd.replication[frag] === 'queued', `trip_id=${row.trip_id} repl=${JSON.stringify(upd.replication)}`);
  s3.check('user READ issued at down fragment fails over transparently to Central', foRead.row && foRead.servedBy === 1 && foRead.failover === true, `servedBy=${foRead.servedBy} failover=${foRead.failover}`);
  s3.check('user WRITE issued at down fragment fails over transparently to Central', foWrite.handledBy === 1 && foWrite.failover === true && foWrite.replication[frag] === 'queued', `handledBy=${foWrite.handledBy} failover=${foWrite.failover}`);
  s3.check('outbox on Central holds queued entries targeting fragment', (pending3[1] || 0) >= 3 && queuedForFrag.every((e) => e.attempts >= 1 && e.last_error), `pending=${JSON.stringify(pending3)}`);

  // ---- Case #4: Fragment (Node 2 or 3) recovers after missing INSERT & UPDATE while concurrent txns run ----
  const s4 = scenario(`Case #4: Node ${frag} recovers missed insert/update from Central (Node 1) under concurrency`);
  const liveFare = +(row.fare_amount + 11.5).toFixed(2);
  const [rec, liveUpd, liveRd] = await Promise.all([
    S4.recoverNode(frag),
    S4.failoverWrite(1, { type: 'update', id: row.trip_id, fields: { fare_amount: liveFare } }),
    S4.failoverRead(1, insertedId, 150),
  ]);
  await S4.flushAll();

  const pending4 = await S4.pendingOutbox();
  const [cIns, fIns, cUpd, fUpd, globalCons] = await Promise.all([
    local(1, insertedId), local(frag, insertedId),
    local(1, row.trip_id), local(frag, row.trip_id),
    C.consistency(),
  ]);

  s4.check(`Node ${frag} recovery replays queued outbox entries`, rec.pushedFromOutbox >= 3, JSON.stringify(rec));
  s4.check('concurrent write & read on Central succeed during recovery', !liveUpd.error && liveRd.row && liveRd.row.trip_id === insertedId, `liveUpd=${liveUpd.row.fare_amount}`);
  s4.check('all outboxes drained to 0 after recovery', Object.values(pending4).every((v) => v === 0), JSON.stringify(pending4));
  s4.check('missed INSERT matches on Central and fragment', S4.sameRow(cIns, fIns) && fIns.fare_amount === insFare, fIns ? `fare=${fIns.fare_amount} v=${fIns.version}` : 'missing');
  s4.check('missed + concurrent UPDATE matches on Central and fragment', S4.sameRow(cUpd, fUpd), fUpd ? `fare=${fUpd.fare_amount} v=${fUpd.version}` : 'missing');
  s4.check('global consistency holds (Node 1 == Node 2 + Node 3)', globalCons.consistent, JSON.stringify(globalCons.fragments));

  return [s3, s4];
}

(async () => {
  C.state.isolation = 'REPEATABLE READ';
  let total = 0, failed = 0;
  try {
    for (let run = 1; run <= RUNS; run++) {
      const frag = run % 2 === 1 ? 2 : 3; // alternates Node 2 and Node 3 across runs
      P(`\n===== STEP 4 RUN ${run}/${RUNS} (fragment: Node ${frag}, isolation: ${C.state.isolation}) =====`);
      const results = [...(await runPairCentral(frag)), ...(await runPairFragment(frag))];
      for (const r of results) {
        total++; if (!r.pass) failed++;
        P(`${r.pass ? 'PASS' : 'FAIL'}  ${r.name}`);
        r.checks.forEach((c) => P(`   ${c.ok ? '[ok] ' : '[BAD]'} ${c.d}${c.detail ? '  -> ' + c.detail : ''}`));
      }
    }
  } finally {
    for (const n of C.NODES) if (!C.isUp(n)) { try { await S4.recoverNode(n); } catch (_) { C.state.down[n] = false; } }
  }
  P(`\nSUMMARY: ${total - failed}/${total} Step 4 scenario executions passed`);
  const dir = path.join(__dirname, 'results'); fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, `step4-${new Date().toISOString().replace(/[:.]/g, '-')}.log`), lines.join('\n'));
  await C.close();
  process.exit(failed ? 1 : 0);
})();
