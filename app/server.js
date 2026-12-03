// every route just calls a function from ../src/cluster.js and returns the result as JSON.
// Run:  node app/server.js
const express = require("express");
const path = require("path");
const C = require("../src/cluster");

const app = express();
const PORT = process.env.PORT || 3000;
const NODE_ID = +(process.env.NODE_ID || 1);
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

// wrap async routes so errors come back as JSON
const route = (fn) => async (req, res) => {
  try {
    res.json(await fn(req));
  } catch (e) {
    res.status(e.status || 500).json({ error: e.message });
  }
};

// Which keys we compare to decide if two copies of a row are "the same"
const KEYS = [
  "version",
  "origin_node",
  "is_deleted",
  "fare_amount",
  "trip_distance",
  "payment_type",
  "pu_location_id",
];
const same = (a, b) => !!a && !!b && KEYS.every((k) => a[k] === b[k]);

// ---------- basic info ----------
app.get(
  "/api/info",
  route(async () => ({
    nodeId: NODE_ID,
    isolation: C.state.isolation,
    levels: C.ISOLATION_LEVELS,
  })),
);

app.post(
  "/api/isolation",
  route(async (req) => {
    if (!C.ISOLATION_LEVELS.includes(req.body.level))
      throw Object.assign(new Error("unknown isolation level"), {
        status: 400,
      });
    C.state.isolation = req.body.level;
    return { isolation: C.state.isolation };
  }),
);

// a random existing trip
app.get(
  "/api/random",
  route(async (req) => {
    const node = +req.query.node === 3 ? 3 : 2;
    const [rows] = await C.pools[node].query(
      "SELECT * FROM trips WHERE is_deleted=0 ORDER BY RAND() LIMIT 1",
    );
    return rows[0];
  }),
);

// ---------- single read / write ----------
app.post(
  "/api/read",
  route(async (req) =>
    C.read(+req.body.node, +req.body.id, +req.body.holdMs || 0),
  ),
);

app.post(
  "/api/write",
  route(async (req) => {
    const { node, type, id, fields, holdMs } = req.body;
    return C.write(+node, { type, id: +id, fields, holdMs: +holdMs || 0 });
  }),
);

// ---------- look at one item on every node that stores it ----------
async function copies(id) {
  await C.flushAll(); // push any queued replication first
  const first = await C.readLocal(1, id, 0, true).catch(() => null); // true = include deleted rows, so deleted trips still tell us their fragment
  const frag =
    first && first.row ? C.fragmentOf(first.row.pickup_datetime) : null;
  const nodes = frag ? [1, frag] : [1];
  const out = {};
  for (const n of nodes)
    out[n] = (
      await C.readLocal(n, id, 0, true).catch(() => ({ row: null }))
    ).row;
  return { out, consistent: nodes.every((n) => same(out[n], out[nodes[0]])) };
}
app.get(
  "/api/copies/:id",
  route(async (req) => copies(+req.params.id)),
);
app.get(
  "/api/consistency",
  route(async () => {
    await C.flushAll();
    return C.consistency();
  }),
);

// ---------- the three cases ----------
// body: { id }  (optional - a random trip is used if left out)
app.post(
  "/api/case/:n",
  route(async (req) => {
    const n = req.params.n;
    let id = +req.body.id;
    let row;
    if (id) {
      row = (await C.read(1, id)).row;
      if (!row)
        throw Object.assign(new Error("trip not found"), { status: 404 });
    } else {
      const [r] = await C.pools[2].query(
        "SELECT * FROM trips WHERE is_deleted=0 ORDER BY RAND() LIMIT 1",
      );
      row = r[0];
      id = row.trip_id;
    }
    const fare = row.fare_amount;
    let steps;

    if (n === "1") {
      // Case 1: three nodes READ the same item at the same time
      steps = await Promise.all(
        [1, 2, 3].map((x) =>
          C.read(x, id, 600).then((r) => ({
            node: x,
            action: "read",
            fare: r.row && r.row.fare_amount,
            ms: r.ms,
            repeatable: r.repeatable,
          })),
        ),
      );
    } else if (n === "2") {
      // Case 2: one WRITE (node 2) while nodes 1 and 3 READ the same item
      const readers = [1, 3].map((x) =>
        C.read(x, id, 800).then((r) => ({
          node: x,
          action: "read",
          fare: r.row && r.row.fare_amount,
          ms: r.ms,
          repeatable: r.repeatable,
        })),
      );
      await C.sleep(250);
      const w = await C.write(2, {
        type: "update",
        id,
        fields: { fare_amount: +(fare + 1).toFixed(2) },
      }).then((r) => ({
        node: 2,
        action: "update fare -> " + (fare + 1).toFixed(2),
        ms: r.ms,
        replication: r.replication,
      }));
      steps = [...(await Promise.all(readers)), w];
    } else if (n === "3") {
      // Case 3: three nodes WRITE (update) the same item at the same time
      const vals = { 1: 111.11, 2: 222.22, 3: 333.33 };
      steps = await Promise.all(
        [1, 2, 3].map((x) =>
          C.write(x, { type: "update", id, fields: { fare_amount: vals[x] } })
            .then((r) => ({
              node: x,
              action: "update fare -> " + vals[x],
              ms: r.ms,
              replication: r.replication,
            }))
            .catch((e) => ({
              node: x,
              action: "update fare -> " + vals[x],
              error: e.message,
            })),
        ),
      );
    } else if (n === "3b") {
      // Case 3 (variant): UPDATE at node 1 vs DELETE at node 2
      steps = await Promise.all([
        C.write(1, { type: "update", id, fields: { fare_amount: 77.77 } })
          .then((r) => ({ node: 1, action: "update fare -> 77.77", ms: r.ms }))
          .catch((e) => ({ node: 1, action: "update", error: e.message })),
        C.write(2, { type: "delete", id })
          .then((r) => ({ node: 2, action: "delete", ms: r.ms }))
          .catch((e) => ({ node: 2, action: "delete", error: e.message })),
      ]);
    } else throw Object.assign(new Error("unknown case"), { status: 400 });

    const final = await copies(id);
    return {
      case: n,
      isolation: C.state.isolation,
      id,
      startFare: fare,
      steps,
      finalCopies: final.out,
      consistent: final.consistent,
    };
  }),
);

app.use(require("./routes_step4"));

app.listen(PORT, () =>
  console.log(`Node ${NODE_ID} web app on http://localhost:${PORT}`),
);
