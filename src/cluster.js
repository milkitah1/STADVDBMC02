// Distributed-DB library: application-level sharding, replication and concurrency control over 3 MySQL nodes.
//   Node 1 = central (all rows) | Node 2 = pickup months 1-6 | Node 3 = pickup months 7-12
// Every operation is issued "at" a coordinator node (the site the user is connected to).
const mysql = require('mysql2/promise');

const NODES = [1, 2, 3];
const DEFAULT_PORT = { 1: 3407, 2: 3408, 3: 3409 };
const ID_BASE = { 1: 3000000, 2: 1000000, 3: 2000000 };     // insert id ranges never collide across nodes
const UPDATABLE = ['pu_location_id', 'trip_distance', 'fare_amount', 'payment_type'];
const COLS = ['trip_id', 'pickup_datetime', 'pu_location_id', 'trip_distance', 'fare_amount', 'payment_type', 'version', 'origin_node', 'is_deleted'];
const ISOLATION_LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];

const pools = {};
for (const n of NODES) {
  pools[n] = mysql.createPool({
    host: process.env[`DB${n}_HOST`] || '127.0.0.1', port: +(process.env[`DB${n}_PORT`] || DEFAULT_PORT[n]),
    user: process.env.DB_USER || 'root', password: process.env.DB_PASSWORD || 'root', database: process.env.DB_NAME || 'mco2', connectionLimit: 30, dateStrings: true, decimalNumbers: true,
  });
}
const state = { isolation: 'REPEATABLE READ', down: { 1: false, 2: false, 3: false } };
const counters = { ...ID_BASE };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const httpErr = (status, msg) => Object.assign(new Error(msg), { status });

// ---- fragmentation rule (application level)
const fragmentOf = (dt) => (parseInt(String(dt).slice(5, 7), 10) <= 6 ? 2 : 3);
const holds = (node, row) => node === 1 || fragmentOf(row.pickup_datetime) === node;
const replicaTargets = (row, origin) => [...new Set([1, fragmentOf(row.pickup_datetime)])].filter((n) => n !== origin);
const fragmentSql = (f) => (f === 2 ? 'MONTH(pickup_datetime) BETWEEN 1 AND 6' : 'MONTH(pickup_datetime) BETWEEN 7 AND 12');

const crash = (n) => { state.down[n] = true; };                // simulated node crash (node unreachable)
const isUp = (n) => !state.down[n];
const need = (n) => { if (state.down[n]) throw httpErr(503, `node ${n} is down`); };

async function withTx(n, fn, retries = 8) {
  need(n);
  for (let a = 0; ; a++) {
    const c = await pools[n].getConnection();
    try {
      await c.query(`SET SESSION TRANSACTION ISOLATION LEVEL ${state.isolation}`);
      await c.beginTransaction();
      const r = await fn(c);
      await c.commit();
      return r;
    } catch (e) {
      try { await c.rollback(); } catch (_) { /* ignore */ }
      if ((e.errno === 1213 || e.errno === 1205) && a < retries) { await sleep(20 + Math.random() * 60); continue; }   // deadlock / lock timeout -> retry
      throw e;
    } finally { c.release(); }
  }
}

// ---- reads
async function readLocal(n, id, holdMs = 0, includeDeleted = false) {
  const t0 = Date.now();
  return withTx(n, async (c) => {
    const q = 'SELECT * FROM trips WHERE trip_id=?';
    const [r1] = await c.query(q, [id]);
    let r2 = null;
    if (holdMs) { await sleep(holdMs); r2 = (await c.query(q, [id]))[0][0]; }   // long-running txn: read again
    let row = r1[0] || null;
    if (row && row.is_deleted && !includeDeleted) row = null;
    return { row, repeatable: holdMs ? JSON.stringify(r1[0] || null) === JSON.stringify(r2 || null) : null, ms: Date.now() - t0 };
  });
}

// Read at coordinator `at`. Local if it holds the row, otherwise transparently routed to central / owner.
async function read(at, id, holdMs = 0) {
  need(at);
  const probe = await readLocal(at, id, 0);               // cheap local lookup first (no long hold on a miss)
  if (probe.row) return { ...(holdMs ? await readLocal(at, id, holdMs) : probe), servedBy: at };
  for (const n of NODES.filter((x) => x !== at && isUp(x))) {
    const r = await readLocal(n, id, holdMs);
    if (r.row) return { ...r, servedBy: n };
  }
  return { row: null, servedBy: null };
}

// ---- writes (+ transactional outbox for replication)
function cleanFields(fields = {}) {
  const out = {};
  for (const k of UPDATABLE) if (fields[k] !== undefined) {
    const v = Number(fields[k]);
    if (!Number.isFinite(v)) throw httpErr(400, `bad value for ${k}`);
    out[k] = v;
  }
  return out;
}

async function writeLocal(n, op) {
  const t0 = Date.now();
  const result = await withTx(n, async (c) => {
    let row;
    if (op.type === 'insert') {
      const f = op.fields || {};
      if (!/^2025-\d\d-\d\d \d\d:\d\d:\d\d$/.test(f.pickup_datetime || '')) throw httpErr(400, 'pickup_datetime must be "2025-MM-DD HH:MM:SS"');
      const v = cleanFields(f);
      for (const k of UPDATABLE) if (v[k] === undefined) throw httpErr(400, `missing ${k}`);
      row = { trip_id: ++counters[n], pickup_datetime: f.pickup_datetime, ...v, version: 1, origin_node: n, is_deleted: 0 };
      await c.query('INSERT INTO trips SET ?', [row]);
    } else {
      const [rows] = await c.query('SELECT * FROM trips WHERE trip_id=? FOR UPDATE', [op.id]);   // row lock serialises writers
      if (!rows.length || rows[0].is_deleted) throw httpErr(404, 'trip not found');
      row = { ...rows[0], version: rows[0].version + 1, origin_node: n };
      if (op.type === 'delete') row.is_deleted = 1; else Object.assign(row, cleanFields(op.fields));
      await c.query('UPDATE trips SET pu_location_id=?, trip_distance=?, fare_amount=?, payment_type=?, version=?, origin_node=?, is_deleted=? WHERE trip_id=?',
        [row.pu_location_id, row.trip_distance, row.fare_amount, row.payment_type, row.version, row.origin_node, row.is_deleted, row.trip_id]);
    }
    if (op.holdMs) await sleep(op.holdMs);          // keep the transaction (and its locks) open
    const payload = Object.fromEntries(COLS.map((k) => [k, row[k]]));
    const entries = [];
    for (const t of replicaTargets(row, n)) {
      const [ins] = await c.query('INSERT INTO outbox (target, trip_id, payload) VALUES (?,?,?)', [t, row.trip_id, JSON.stringify(payload)]);
      entries.push({ id: ins.insertId, source: n, target: t, payload });
    }
    return { row: payload, entries };
  });
  const replication = {};
  await Promise.all(result.entries.map(async (e) => { replication[e.target] = (await deliver(e)) ? 'replicated' : 'queued'; }));
  return { row: result.row, replication, handledBy: n, ms: Date.now() - t0 };
}

async function deliver(e) {
  let err;
  try {
    need(e.source); need(e.target);
    await applyReplica(e.target, e.payload);
    await pools[e.source].query('DELETE FROM outbox WHERE id=?', [e.id]);
    return true;
  } catch (x) { err = x.message; }
  try { await pools[e.source].query('UPDATE outbox SET attempts=attempts+1, last_error=? WHERE id=?', [err.slice(0, 200), e.id]); } catch (_) { /* source unreachable */ }
  return false;
}

// idempotent apply, last-writer-wins on (version, origin_node) => replicas converge regardless of arrival order
async function applyReplica(n, row) {
  if (!holds(n, row)) throw httpErr(400, 'row does not belong to this node');
  return withTx(n, async (c) => {
    const [cur] = await c.query('SELECT version, origin_node FROM trips WHERE trip_id=? FOR UPDATE', [row.trip_id]);
    if (!cur.length) { await c.query('INSERT INTO trips SET ?', [Object.fromEntries(COLS.map((k) => [k, row[k]]))]); return 'inserted'; }
    if (row.version > cur[0].version || (row.version === cur[0].version && row.origin_node > cur[0].origin_node)) {
      await c.query('UPDATE trips SET pickup_datetime=?, pu_location_id=?, trip_distance=?, fare_amount=?, payment_type=?, version=?, origin_node=?, is_deleted=? WHERE trip_id=?',
        [row.pickup_datetime, row.pu_location_id, row.trip_distance, row.fare_amount, row.payment_type, row.version, row.origin_node, row.is_deleted, row.trip_id]);
      return 'updated';
    }
    return 'ignored-stale';
  });
}

async function flushOutbox(source) {            // retry replication entries queued at `source`
  if (!isUp(source)) return 0;
  const [rows] = await pools[source].query('SELECT * FROM outbox ORDER BY id LIMIT 1000');
  let sent = 0;
  for (const r of rows) {
    const payload = typeof r.payload === 'string' ? JSON.parse(r.payload) : r.payload;
    if (await deliver({ id: r.id, source, target: r.target, payload })) sent++;
  }
  return sent;
}
const flushAll = async () => (await Promise.all(NODES.map(flushOutbox))).reduce((a, b) => a + b, 0);

// Write at coordinator `at`. Central or the owning fragment node executes it; others forward transparently.
async function write(at, op) {
  need(at);
  let frag;
  if (op.type === 'insert') frag = fragmentOf((op.fields || {}).pickup_datetime || '2025-01-01');
  else {
    const f = await read(at, op.id);
    if (!f.row) throw httpErr(404, 'trip not found');
    frag = fragmentOf(f.row.pickup_datetime);
  }
  if (at === 1 || at === frag) return writeLocal(at, op);
  for (const n of [frag, 1]) if (isUp(n)) return { ...(await writeLocal(n, op)), routedVia: n };
  throw httpErr(503, 'owner node and central node are both unreachable');
}

// ---- consistency check & recovery
async function checksum(n, f) {
  const [r] = await pools[n].query(`SELECT COUNT(*) c, CAST(COALESCE(BIT_XOR(CRC32(CONCAT_WS('|',trip_id,version,origin_node,is_deleted,pickup_datetime,pu_location_id,trip_distance,fare_amount,payment_type))),0) AS CHAR) h FROM trips WHERE ${fragmentSql(f)}`);
  return { count: r[0].c, hash: r[0].h };
}
async function consistency() {
  const fragments = {};
  for (const f of [2, 3]) {
    const [central, node] = await Promise.all([checksum(1, f), checksum(f, f)]);
    fragments[f] = { central, node, match: central.count === node.count && central.hash === node.hash };
  }
  return { consistent: fragments[2].match && fragments[3].match, fragments };
}
async function pendingOutbox() {
  const out = {};
  for (const n of NODES) out[n] = isUp(n) ? (await pools[n].query('SELECT COUNT(*) c FROM outbox'))[0][0].c : null;
  return out;
}
async function recover(n) {
  state.down[n] = false;
  const sent = await flushAll();                 // own queued writes + peers' writes that were waiting for this node
  const [m] = await pools[n].query('SELECT DATE_FORMAT(MAX(updated_at), "%Y-%m-%d %H:%i:%s.%f") s FROM trips');
  const since = new Date(new Date(m[0].s.replace(' ', 'T') + 'Z').getTime() - 5000).toISOString().slice(0, 23).replace('T', ' ');
  let pulled = 0;
  for (const p of (n === 1 ? [2, 3] : [1]).filter(isUp)) {         // catch-up for anything the outbox missed
    const [rows] = await pools[p].query('SELECT * FROM trips WHERE updated_at > ?', [since]);
    for (const r of rows.filter((x) => holds(n, x))) if ((await applyReplica(n, r)) !== 'ignored-stale') pulled++;
  }
  return { node: n, pushedFromOutbox: sent, pulledByCatchUp: pulled };
}
const close = () => Promise.all(NODES.map((n) => pools[n].end()));

module.exports = { NODES, ISOLATION_LEVELS, pools, state, sleep, crash, isUp, fragmentOf, holds, read, readLocal, write, flushAll, recover, consistency, pendingOutbox, close };
