// Step 4: Global Failure and Recovery (modular extension on top of src/cluster.js).
// Implements failover reads/writes (user shielding), transactional outbox inspection,
// custom 3-phase recovery (outbox replay + MySQL timestamp catch-up + final sweep),
// and the 4 Step 4 failure/recovery simulation cases.
const C = require('./cluster');

const ID_BASE = { 1: 3000000, 2: 1000000, 3: 2000000 };
const UPDATABLE = ['pu_location_id', 'trip_distance', 'fare_amount', 'payment_type'];
const COLS = ['trip_id', 'pickup_datetime', 'pu_location_id', 'trip_distance', 'fare_amount', 'payment_type', 'version', 'origin_node', 'is_deleted'];
const COMPARE_KEYS = ['version', 'origin_node', 'is_deleted', 'fare_amount', 'trip_distance', 'payment_type', 'pu_location_id'];

const counters = { ...ID_BASE };
const counterReady = { 1: false, 2: false, 3: false };
const lastOutage = { central: null, fragment: { 2: null, 3: null } };

const httpErr = (status, msg) => Object.assign(new Error(msg), { status });
const sameRow = (a, b) => !!a && !!b && COMPARE_KEYS.every((k) => a[k] === b[k]);
const replicaTargets = (row, origin) => [...new Set([1, C.fragmentOf(row.pickup_datetime)])].filter((n) => n !== origin);
const CONN_ERR_CODES = new Set([
  'ECONNREFUSED', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENOTFOUND', 'ECONNRESET',
  'EPIPE', 'PROTOCOL_CONNECTION_LOST', 'PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR', 'ER_SERVER_SHUTDOWN',
]);
const isConnErr = (e) => !!e && (e.status === 503 || CONN_ERR_CODES.has(e.code) || /node \d is down|timed out/i.test(e.message || ''));

function withTimeout(promise, ms, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, rej) => { timer = setTimeout(() => rej(httpErr(503, `${label} timed out after ${ms}ms`)), ms); }),
  ]).finally(() => clearTimeout(timer));
}

const need = (n) => { if (!C.isUp(n)) throw httpErr(503, `node ${n} is down`); };

async function logEvent(n, event, detail = '') {
  if (!C.isUp(n)) return;
  try {
    await withTimeout(
      C.pools[n].query('INSERT INTO event_log (event, detail) VALUES (?, ?)', [String(event).slice(0, 40), String(detail).slice(0, 500)]),
      2500,
      `node ${n} event_log`,
    );
  } catch (_) { /* best-effort logging */ }
}

function crashNode(n) {
  if (!C.NODES.includes(n)) throw httpErr(400, 'node must be 1, 2, or 3');
  C.crash(n);
  for (const p of C.NODES) {
    if (p !== n && C.isUp(p)) logEvent(p, 'NODE_CRASH', `Node ${n} marked down (simulated crash)`).catch(() => {});
  }
}

async function ping(n) {
  if (!C.isUp(n)) return { up: false, simulatedDown: true, reachable: false, error: `node ${n} is simulated down` };
  try {
    await withTimeout(C.pools[n].query('SELECT 1'), 2500, `node ${n} ping`);
    return { up: true, simulatedDown: false, reachable: true, error: null };
  } catch (e) {
    return { up: false, simulatedDown: false, reachable: false, error: e.message };
  }
}

async function withTx(n, fn, retries = 8) {
  need(n);
  for (let a = 0; ; a++) {
    const c = await withTimeout(C.pools[n].getConnection(), 3000, `node ${n} connect`);
    try {
      await c.query(`SET SESSION TRANSACTION ISOLATION LEVEL ${C.state.isolation}`);
      await c.beginTransaction();
      const r = await fn(c);
      await c.commit();
      return r;
    } catch (e) {
      try { await c.rollback(); } catch (_) { /* ignore */ }
      if ((e.errno === 1213 || e.errno === 1205) && a < retries) {
        await C.sleep(20 + Math.random() * 60);
        continue;
      }
      throw e;
    } finally { c.release(); }
  }
}

function cleanFields(fields = {}) {
  const out = {};
  for (const k of UPDATABLE) if (fields[k] !== undefined && fields[k] !== '') {
    const v = Number(fields[k]);
    if (!Number.isFinite(v)) throw httpErr(400, `bad value for ${k}`);
    out[k] = v;
  }
  return out;
}

async function nextTripId(n, c) {
  if (!counterReady[n]) {
    const lo = ID_BASE[n], hi = ID_BASE[n] + 999999;
    const [[r]] = await c.query('SELECT MAX(trip_id) m FROM trips WHERE trip_id BETWEEN ? AND ?', [lo, hi]);
    if (r && r.m && Number(r.m) > counters[n]) counters[n] = Number(r.m);
    counterReady[n] = true;
  }
  return ++counters[n];
}

// ---- Failover reads (shields users when target node is down) ----
async function failoverRead(at, id, holdMs = 0) {
  let atFailed = !C.isUp(at);
  let anyReachable = false;
  if (C.isUp(at)) {
    try {
      const probe = await withTimeout(C.readLocal(at, id, 0), 3000, `node ${at} read`);
      anyReachable = true;
      if (probe.row) {
        const res = holdMs ? await C.readLocal(at, id, holdMs) : probe;
        return { ...res, servedBy: at, failover: false };
      }
    } catch (e) {
      if (!isConnErr(e)) throw e;
      atFailed = true;
    }
  }
  for (const n of C.NODES.filter((x) => x !== at && C.isUp(x))) {
    try {
      const r = await withTimeout(C.readLocal(n, id, holdMs), 3000 + holdMs, `node ${n} read`);
      anyReachable = true;
      if (r.row) return { ...r, servedBy: n, failover: atFailed };
    } catch (e) {
      if (!isConnErr(e)) throw e;
    }
  }
  if (!anyReachable) throw httpErr(503, 'all nodes are unreachable');
  return { row: null, servedBy: null, failover: false };
}

// ---- Local writes + transactional outbox + idempotent LWW replication ----
async function applyReplica(n, row) {
  if (!C.holds(n, row)) throw httpErr(400, 'row does not belong to this node');
  return withTx(n, async (c) => {
    const [cur] = await c.query('SELECT version, origin_node FROM trips WHERE trip_id=? FOR UPDATE', [row.trip_id]);
    if (!cur.length) {
      await c.query('INSERT INTO trips SET ?', [Object.fromEntries(COLS.map((k) => [k, row[k]]))]);
      return 'inserted';
    }
    if (row.version > cur[0].version || (row.version === cur[0].version && row.origin_node > cur[0].origin_node)) {
      await c.query(
        'UPDATE trips SET pickup_datetime=?, pu_location_id=?, trip_distance=?, fare_amount=?, payment_type=?, version=?, origin_node=?, is_deleted=? WHERE trip_id=?',
        [row.pickup_datetime, row.pu_location_id, row.trip_distance, row.fare_amount, row.payment_type, row.version, row.origin_node, row.is_deleted, row.trip_id],
      );
      return 'updated';
    }
    return 'ignored-stale';
  });
}

async function deliver(e) {
  let err;
  try {
    need(e.source);
    need(e.target);
    await applyReplica(e.target, e.payload);
    await C.pools[e.source].query('DELETE FROM outbox WHERE id=?', [e.id]);
    return true;
  } catch (x) {
    err = x.message || String(x);
  }
  try {
    await C.pools[e.source].query('UPDATE outbox SET attempts=attempts+1, last_error=? WHERE id=?', [err.slice(0, 200), e.id]);
    await logEvent(e.source, 'REPL_QUEUED', `trip ${e.payload.trip_id} -> node ${e.target} failed (${err.slice(0, 120)})`);
  } catch (_) { /* source unreachable */ }
  return false;
}

async function writeLocal(n, op) {
  const t0 = Date.now();
  const result = await withTx(n, async (c) => {
    let row;
    if (op.type === 'insert') {
      const f = op.fields || {};
      if (!/^2025-\d\d-\d\d \d\d:\d\d:\d\d$/.test(f.pickup_datetime || '')) {
        throw httpErr(400, 'pickup_datetime must be "2025-MM-DD HH:MM:SS"');
      }
      const v = cleanFields(f);
      for (const k of UPDATABLE) if (v[k] === undefined) throw httpErr(400, `missing ${k}`);
      const tripId = await nextTripId(n, c);
      row = { trip_id: tripId, pickup_datetime: f.pickup_datetime, ...v, version: 1, origin_node: n, is_deleted: 0 };
      await c.query('INSERT INTO trips SET ?', [row]);
    } else {
      const [rows] = await c.query('SELECT * FROM trips WHERE trip_id=? FOR UPDATE', [op.id]);
      if (!rows.length || rows[0].is_deleted) throw httpErr(404, 'trip not found');
      row = { ...rows[0], version: rows[0].version + 1, origin_node: n };
      if (op.type === 'delete') row.is_deleted = 1;
      else Object.assign(row, cleanFields(op.fields));
      await c.query(
        'UPDATE trips SET pu_location_id=?, trip_distance=?, fare_amount=?, payment_type=?, version=?, origin_node=?, is_deleted=? WHERE trip_id=?',
        [row.pu_location_id, row.trip_distance, row.fare_amount, row.payment_type, row.version, row.origin_node, row.is_deleted, row.trip_id],
      );
    }
    if (op.holdMs) await C.sleep(op.holdMs);
    const payload = Object.fromEntries(COLS.map((k) => [k, row[k]]));
    const entries = [];
    for (const t of replicaTargets(row, n)) {
      const [ins] = await c.query('INSERT INTO outbox (target, trip_id, payload) VALUES (?,?,?)', [t, row.trip_id, JSON.stringify(payload)]);
      entries.push({ id: ins.insertId, source: n, target: t, payload });
    }
    return { row: payload, entries };
  });
  const replication = {};
  await Promise.all(result.entries.map(async (e) => {
    replication[e.target] = (await deliver(e)) ? 'replicated' : 'queued';
  }));
  return { row: result.row, replication, handledBy: n, ms: Date.now() - t0 };
}

async function failoverWrite(at, op) {
  let frag;
  if (op.type === 'insert') {
    frag = C.fragmentOf((op.fields || {}).pickup_datetime || '2025-01-01');
  } else {
    const f = await failoverRead(at, op.id);
    if (!f.row) throw httpErr(404, 'trip not found');
    frag = C.fragmentOf(f.row.pickup_datetime);
  }
  const candidates = (at === 1 || at === frag) ? [at, at === 1 ? frag : 1] : [frag, 1];
  let atFailed = !C.isUp(at);
  for (const n of candidates) {
    if (!C.isUp(n)) { if (n === at) atFailed = true; continue; }
    try {
      const res = await writeLocal(n, op);
      return n === at ? res : { ...res, routedVia: n, failover: atFailed };
    } catch (e) {
      if (!isConnErr(e)) throw e;
      if (n === at) atFailed = true;
    }
  }
  throw httpErr(503, 'owner node and central node are both unreachable');
}

// ---- Outbox flushing & observability ----
async function flushOutbox(source, targetFilter = null) {
  if (!C.isUp(source)) return 0;
  let rows;
  try {
    const q = targetFilter ? 'SELECT * FROM outbox WHERE target=? ORDER BY id LIMIT 1000' : 'SELECT * FROM outbox ORDER BY id LIMIT 1000';
    [rows] = await withTimeout(C.pools[source].query(q, targetFilter ? [targetFilter] : []), 3000, `node ${source} outbox`);
  } catch (e) {
    if (isConnErr(e)) return 0;
    throw e;
  }
  let sent = 0;
  for (const r of rows) {
    const payload = typeof r.payload === 'string' ? JSON.parse(r.payload) : r.payload;
    if (await deliver({ id: r.id, source, target: r.target, payload })) sent++;
  }
  return sent;
}

const flushAll = async () => (await Promise.all(C.NODES.map((n) => flushOutbox(n)))).reduce((a, b) => a + b, 0);

async function pendingOutbox() {
  const out = {};
  for (const n of C.NODES) {
    if (!C.isUp(n)) { out[n] = null; continue; }
    try {
      const [rows] = await withTimeout(C.pools[n].query('SELECT COUNT(*) c FROM outbox'), 2500, `node ${n} outbox count`);
      out[n] = rows[0].c;
    } catch (_) { out[n] = null; }
  }
  return out;
}

async function outboxDetails(limit = 20) {
  const out = {};
  for (const n of C.NODES) {
    if (!C.isUp(n)) { out[n] = null; continue; }
    try {
      const [rows] = await withTimeout(
        C.pools[n].query('SELECT id, target, trip_id, attempts, last_error, created_at FROM outbox ORDER BY id LIMIT ?', [limit]),
        2500,
        `node ${n} outbox details`,
      );
      out[n] = rows;
    } catch (_) { out[n] = null; }
  }
  return out;
}

async function recentEvents(limit = 15) {
  const all = [];
  for (const n of C.NODES) {
    if (!C.isUp(n)) continue;
    try {
      const [rows] = await withTimeout(
        C.pools[n].query('SELECT id, ts, event, detail FROM event_log ORDER BY id DESC LIMIT ?', [limit]),
        2500,
        `node ${n} events`,
      );
      for (const r of rows) all.push({ node: n, ...r });
    } catch (_) { /* ignore unreachable */ }
  }
  return all.sort((a, b) => String(b.ts).localeCompare(String(a.ts))).slice(0, limit);
}

async function status() {
  const nodes = {};
  const [counts, previews] = await Promise.all([pendingOutbox(), outboxDetails(10)]);
  await Promise.all(C.NODES.map(async (n) => {
    const p = await ping(n);
    nodes[n] = { ...p, pendingOutbox: counts[n], outboxPreview: previews[n] || [] };
  }));
  return { nodes, isolation: C.state.isolation };
}

async function copies(id, { flush = false, hintFrag = null } = {}) {
  if (flush) await flushAll();
  const probed = {};
  for (const n of C.NODES) {
    if (!C.isUp(n)) { probed[n] = { _down: true }; continue; }
    try {
      probed[n] = (await withTimeout(C.readLocal(n, id, 0, true), 2500, `node ${n} copy`)).row;
    } catch (_) {
      probed[n] = { _down: true };
    }
  }
  const foundRow = C.NODES.map((n) => probed[n]).find((r) => r && !r._down);
  const frag = foundRow ? C.fragmentOf(foundRow.pickup_datetime) : (hintFrag || null);
  const nodes = frag ? [1, frag] : [1];
  const out = {};
  for (const n of nodes) out[n] = probed[n];
  const allUp = nodes.every((n) => out[n] && !out[n]._down);
  return { out, consistent: allUp && nodes.every((n) => sameRow(out[n], out[nodes[0]])) };
}

// ---- Custom 3-phase Recovery Strategy ----
async function recoverNode(n) {
  if (!C.NODES.includes(n)) throw httpErr(400, 'node must be 1, 2, or 3');
  const wasDown = C.state.down[n];
  C.state.down[n] = false;
  const health = await ping(n);
  if (!health.reachable) {
    C.state.down[n] = wasDown;
    throw httpErr(503, `node ${n} database is still unreachable: ${health.error}`);
  }
  await logEvent(n, 'RECOVER_START', `Node ${n} back online; starting 3-phase recovery`);

  // Phase 1: Replay peers' queued outbox rows targeting node n + node n's own outbox
  let replayedToNode = 0;
  let replayedFromNode = 0;
  for (let pass = 0; pass < 5; pass++) {
    let passSent = 0;
    for (const p of C.NODES.filter((x) => x !== n && C.isUp(x))) {
      const s = await flushOutbox(p, n);
      replayedToNode += s;
      passSent += s;
    }
    const own = await flushOutbox(n);
    replayedFromNode += own;
    passSent += own;
    if (passSent === 0) break;
  }

  // Phase 2: MySQL-side timestamp catch-up scan (avoids JS/MySQL timezone mismatch)
  const [m] = await C.pools[n].query(
    'SELECT DATE_FORMAT(DATE_SUB(MAX(updated_at), INTERVAL 10 SECOND), "%Y-%m-%d %H:%i:%s.%f") s FROM trips',
  );
  const since = (m[0] && m[0].s) ? m[0].s.slice(0, 23) : '1970-01-01 00:00:00.000';
  let pulledByCatchUp = 0;
  for (const p of (n === 1 ? [2, 3] : [1]).filter(C.isUp)) {
    try {
      const [rows] = await C.pools[p].query('SELECT * FROM trips WHERE updated_at >= ?', [since]);
      for (const r of rows.filter((x) => C.holds(n, x))) {
        if ((await applyReplica(n, r)) !== 'ignored-stale') pulledByCatchUp++;
      }
    } catch (e) {
      if (!isConnErr(e)) throw e;
    }
  }

  // Phase 3: Final sweep for any concurrent writes queued during catch-up
  const extra = await flushAll();
  const pushedFromOutbox = replayedToNode + replayedFromNode + extra;
  const remainingOutbox = await pendingOutbox();
  await logEvent(n, 'RECOVER_DONE', `replayedTo=${replayedToNode} replayedFrom=${replayedFromNode} catchUp=${pulledByCatchUp} extra=${extra}`);
  return { node: n, pushedFromOutbox, replayedToNode, replayedFromNode, pulledByCatchUp, remainingOutbox };
}

// ---- Step 4 Simulation Cases (Cases #1 through #4) ----
async function pickFragmentTrip(frag, preferredId) {
  if (preferredId) {
    const r = await failoverRead(frag, preferredId).catch(() => ({ row: null }));
    if (r.row && C.fragmentOf(r.row.pickup_datetime) === frag) return r.row;
  }
  const monthCond = frag === 2 ? 'MONTH(pickup_datetime) BETWEEN 1 AND 6' : 'MONTH(pickup_datetime) BETWEEN 7 AND 12';
  const src = C.isUp(frag) ? frag : 1;
  if (!C.isUp(src)) throw httpErr(503, `nodes ${frag} and 1 are both down`);
  const [rows] = await C.pools[src].query(`SELECT * FROM trips WHERE is_deleted=0 AND ${monthCond} ORDER BY RAND() LIMIT 1`);
  if (!rows.length) throw httpErr(404, `no trips found for node ${frag}`);
  return rows[0];
}

function sampleInsertFields(frag, fare) {
  return {
    pickup_datetime: frag === 2 ? '2025-03-15 10:30:00' : '2025-09-15 10:30:00',
    pu_location_id: frag === 2 ? 142 : 237,
    trip_distance: frag === 2 ? 3.4 : 5.2,
    fare_amount: fare,
    payment_type: 1,
  };
}

// Case #1: Node 2 or Node 3 -> Central replication fails on INSERT / UPDATE
async function runCase1(frag = 2, preferredId = null) {
  frag = frag === 3 ? 3 : 2;
  if (!C.isUp(frag)) await recoverNode(frag);
  if (!C.isUp(1)) await recoverNode(1);

  const row = await pickFragmentTrip(frag, preferredId);
  const updatedFare = +(row.fare_amount + 5.5).toFixed(2);
  const insertFare = +(25.0 + frag).toFixed(2);

  crashNode(1);

  const [insRes, updRes, rdRes] = await Promise.all([
    failoverWrite(frag, { type: 'insert', fields: sampleInsertFields(frag, insertFare) }),
    failoverWrite(frag, { type: 'update', id: row.trip_id, fields: { fare_amount: updatedFare } }),
    failoverRead(1, row.trip_id, 200),
  ]);

  const insertedId = insRes.row.trip_id;
  const steps = [
    { node: 1, action: 'CRASH central node', result: 'Node 1 marked DOWN (unreachable)', ms: 0 },
    { node: frag, action: `INSERT trip ${insertedId} (fare ${insertFare})`, ms: insRes.ms, replication: insRes.replication },
    { node: frag, action: `UPDATE trip ${row.trip_id} (${row.fare_amount} -> ${updatedFare})`, ms: updRes.ms, replication: updRes.replication },
    { node: 1, action: `READ trip ${row.trip_id} (issued at down Node 1)`, fare: rdRes.row && rdRes.row.fare_amount, ms: rdRes.ms, servedBy: rdRes.servedBy, failover: rdRes.failover },
  ];

  const [updCopies, insCopies, pending, details] = await Promise.all([
    copies(row.trip_id, { flush: false, hintFrag: frag }),
    copies(insertedId, { flush: false, hintFrag: frag }),
    pendingOutbox(),
    outboxDetails(10),
  ]);

  lastOutage.central = { fragmentNode: frag, updatedId: row.trip_id, insertedId, updatedFare, insertFare };

  return {
    case: '4.1',
    title: `Case #1: Replication Node ${frag} -> Central (Node 1) fails on insert/update`,
    crashedNode: 1,
    fragmentNode: frag,
    steps,
    affectedTrips: [
      { tripId: insertedId, type: 'insert', copies: insCopies.out, consistent: insCopies.consistent },
      { tripId: row.trip_id, type: 'update', copies: updCopies.out, consistent: updCopies.consistent },
    ],
    pendingOutbox: pending,
    outboxDetails: details,
    queuedReplication: insRes.replication[1] === 'queued' && updRes.replication[1] === 'queued',
    status: await status(),
  };
}

// Case #2: Central recovers after missing INSERT / UPDATE transactions (under concurrency)
async function runCase2(frag = 2, preferredId = null) {
  frag = frag === 3 ? 3 : 2;
  let setup = null;
  const preCheck = await pendingOutbox();
  const hasOutage = !C.isUp(1) && lastOutage.central && ((preCheck[2] || 0) > 0 || (preCheck[3] || 0) > 0);
  if (!hasOutage) setup = await runCase1(frag, preferredId);

  const ctx = lastOutage.central;
  const fNode = ctx.fragmentNode;
  const pendingBefore = await pendingOutbox();
  const liveFare = +(ctx.updatedFare + 1.25).toFixed(2);

  const [rec, liveUpd, liveRd] = await Promise.all([
    recoverNode(1),
    failoverWrite(fNode, { type: 'update', id: ctx.updatedId, fields: { fare_amount: liveFare } }),
    failoverRead(fNode, ctx.insertedId, 150),
  ]);
  await flushAll();

  const [updCopies, insCopies, pendingAfter, globalCons] = await Promise.all([
    copies(ctx.updatedId, { flush: false, hintFrag: fNode }),
    copies(ctx.insertedId, { flush: false, hintFrag: fNode }),
    pendingOutbox(),
    C.consistency(),
  ]);

  lastOutage.central = null;
  const steps = [
    ...(setup ? setup.steps : []),
    { node: 1, action: 'RECOVER central node (outbox replay + catch-up)', result: `replayed ${rec.pushedFromOutbox} outbox, pulled ${rec.pulledByCatchUp} catch-up`, ms: 0 },
    { node: fNode, action: `Concurrent UPDATE trip ${ctx.updatedId} -> ${liveFare} during recovery`, ms: liveUpd.ms, replication: liveUpd.replication },
    { node: fNode, action: `Concurrent READ inserted trip ${ctx.insertedId} during recovery`, fare: liveRd.row && liveRd.row.fare_amount, ms: liveRd.ms },
  ];

  return {
    case: '4.2',
    title: `Case #2: Central (Node 1) recovers missed insert/update from Node ${fNode}`,
    recoveredNode: 1,
    fragmentNode: fNode,
    ranSetupAutomatically: !!setup,
    pendingBefore,
    pendingOutbox: pendingAfter,
    recovery: rec,
    steps,
    affectedTrips: [
      { tripId: ctx.insertedId, type: 'insert', copies: insCopies.out, consistent: insCopies.consistent },
      { tripId: ctx.updatedId, type: 'update', copies: updCopies.out, consistent: updCopies.consistent },
    ],
    consistent: insCopies.consistent && updCopies.consistent && globalCons.consistent,
    consistency: globalCons,
    status: await status(),
  };
}

// Case #3: Central -> Node 2 or Node 3 replication fails on INSERT / UPDATE
async function runCase3(frag = 2, preferredId = null) {
  frag = frag === 3 ? 3 : 2;
  if (!C.isUp(1)) await recoverNode(1);
  if (!C.isUp(frag)) await recoverNode(frag);

  const row = await pickFragmentTrip(frag, preferredId);
  const updatedFare = +(row.fare_amount + 7.25).toFixed(2);
  const insertFare = +(35.0 + frag).toFixed(2);

  crashNode(frag);

  const [insRes, updRes, rdRes] = await Promise.all([
    failoverWrite(1, { type: 'insert', fields: sampleInsertFields(frag, insertFare) }),
    failoverWrite(1, { type: 'update', id: row.trip_id, fields: { fare_amount: updatedFare } }),
    failoverRead(frag, row.trip_id, 200),
  ]);

  const insertedId = insRes.row.trip_id;
  const steps = [
    { node: frag, action: `CRASH fragment Node ${frag}`, result: `Node ${frag} marked DOWN (unreachable)`, ms: 0 },
    { node: 1, action: `INSERT trip ${insertedId} (fare ${insertFare})`, ms: insRes.ms, replication: insRes.replication },
    { node: 1, action: `UPDATE trip ${row.trip_id} (${row.fare_amount} -> ${updatedFare})`, ms: updRes.ms, replication: updRes.replication },
    { node: frag, action: `READ trip ${row.trip_id} (issued at down Node ${frag})`, fare: rdRes.row && rdRes.row.fare_amount, ms: rdRes.ms, servedBy: rdRes.servedBy, failover: rdRes.failover },
  ];

  const [updCopies, insCopies, pending, details] = await Promise.all([
    copies(row.trip_id, { flush: false, hintFrag: frag }),
    copies(insertedId, { flush: false, hintFrag: frag }),
    pendingOutbox(),
    outboxDetails(10),
  ]);

  lastOutage.fragment[frag] = { fragmentNode: frag, updatedId: row.trip_id, insertedId, updatedFare, insertFare };

  return {
    case: '4.3',
    title: `Case #3: Replication Central (Node 1) -> Node ${frag} fails on insert/update`,
    crashedNode: frag,
    fragmentNode: frag,
    steps,
    affectedTrips: [
      { tripId: insertedId, type: 'insert', copies: insCopies.out, consistent: insCopies.consistent },
      { tripId: row.trip_id, type: 'update', copies: updCopies.out, consistent: updCopies.consistent },
    ],
    pendingOutbox: pending,
    outboxDetails: details,
    queuedReplication: insRes.replication[frag] === 'queued' && updRes.replication[frag] === 'queued',
    status: await status(),
  };
}

// Case #4: Node 2 or Node 3 recovers after missing INSERT / UPDATE transactions (under concurrency)
async function runCase4(frag = 2, preferredId = null) {
  frag = frag === 3 ? 3 : 2;
  let setup = null;
  const preCheck = await pendingOutbox();
  const hasOutage = !C.isUp(frag) && lastOutage.fragment[frag] && (preCheck[1] || 0) > 0;
  if (!hasOutage) setup = await runCase3(frag, preferredId);

  const ctx = lastOutage.fragment[frag];
  const pendingBefore = await pendingOutbox();
  const liveFare = +(ctx.updatedFare + 1.75).toFixed(2);

  const [rec, liveUpd, liveRd] = await Promise.all([
    recoverNode(frag),
    failoverWrite(1, { type: 'update', id: ctx.updatedId, fields: { fare_amount: liveFare } }),
    failoverRead(1, ctx.insertedId, 150),
  ]);
  await flushAll();

  const [updCopies, insCopies, pendingAfter, globalCons] = await Promise.all([
    copies(ctx.updatedId, { flush: false, hintFrag: frag }),
    copies(ctx.insertedId, { flush: false, hintFrag: frag }),
    pendingOutbox(),
    C.consistency(),
  ]);

  lastOutage.fragment[frag] = null;
  const steps = [
    ...(setup ? setup.steps : []),
    { node: frag, action: `RECOVER Node ${frag} (outbox replay + catch-up)`, result: `replayed ${rec.pushedFromOutbox} outbox, pulled ${rec.pulledByCatchUp} catch-up`, ms: 0 },
    { node: 1, action: `Concurrent UPDATE trip ${ctx.updatedId} -> ${liveFare} during recovery`, ms: liveUpd.ms, replication: liveUpd.replication },
    { node: 1, action: `Concurrent READ inserted trip ${ctx.insertedId} during recovery`, fare: liveRd.row && liveRd.row.fare_amount, ms: liveRd.ms },
  ];

  return {
    case: '4.4',
    title: `Case #4: Node ${frag} recovers missed insert/update from Central (Node 1)`,
    recoveredNode: frag,
    fragmentNode: frag,
    ranSetupAutomatically: !!setup,
    pendingBefore,
    pendingOutbox: pendingAfter,
    recovery: rec,
    steps,
    affectedTrips: [
      { tripId: ctx.insertedId, type: 'insert', copies: insCopies.out, consistent: insCopies.consistent },
      { tripId: ctx.updatedId, type: 'update', copies: updCopies.out, consistent: updCopies.consistent },
    ],
    consistent: insCopies.consistent && updCopies.consistent && globalCons.consistent,
    consistency: globalCons,
    status: await status(),
  };
}

module.exports = {
  crashNode, recoverNode, ping, status, failoverRead, failoverWrite,
  flushOutbox, flushAll, pendingOutbox, outboxDetails, recentEvents,
  copies, pickFragmentTrip, sameRow, logEvent,
  runCase1, runCase2, runCase3, runCase4,
};
