// Step 4 Express routes (modular router mounted by app/server.js).
// Exposes node status, crash/recover controls, failover read/write, outbox flush,
// copy inspector, and Step 4 Cases #1-#4 simulations.
const express = require("express");
const C = require("../src/cluster");
const S4 = require("../src/step4");

const router = express.Router();
const NODE_ID = +(process.env.NODE_ID || 1);

const route = (fn) => async (req, res) => {
  try {
    res.json(await fn(req));
  } catch (e) {
    res.status(e.status || 500).json({ error: e.message });
  }
};

// Live node health, pending outbox counts, and recent recovery events
router.get(
  "/api/step4/status",
  route(async () => ({
    nodeId: NODE_ID,
    ...(await S4.status()),
    events: await S4.recentEvents(15),
  })),
);

// Pick a random trip for fragment 2 or 3 (fails over to Central if fragment is down)
router.get(
  "/api/step4/random",
  route(async (req) => {
    const frag = +req.query.node === 3 ? 3 : 2;
    return S4.pickFragmentTrip(frag, null);
  }),
);

// Crash / recover individual nodes
router.post(
  "/api/step4/node/:n/crash",
  route(async (req) => {
    const n = +req.params.n;
    S4.crashNode(n);
    return { node: n, action: "crashed", status: await S4.status() };
  }),
);

router.post(
  "/api/step4/node/:n/recover",
  route(async (req) => {
    const n = +req.params.n;
    const recovery = await S4.recoverNode(n);
    const allUp = C.NODES.every((x) => C.isUp(x));
    const consistency = allUp ? await C.consistency() : null;
    return {
      node: n,
      action: "recovered",
      recovery,
      consistent: consistency ? consistency.consistent : null,
      consistency,
      status: await S4.status(),
    };
  }),
);

// Manual outbox flush
router.post(
  "/api/step4/flush",
  route(async () => {
    const flushed = await S4.flushAll();
    return { flushed, status: await S4.status() };
  }),
);

// Failover-aware read & write (supports insert, update, delete)
router.post(
  "/api/step4/read",
  route(async (req) =>
    S4.failoverRead(+req.body.node, +req.body.id, +req.body.holdMs || 0),
  ),
);

router.post(
  "/api/step4/write",
  route(async (req) => {
    const { node, type, id, fields, holdMs } = req.body;
    return S4.failoverWrite(+node, {
      type,
      id: id ? +id : undefined,
      fields,
      holdMs: +holdMs || 0,
    });
  }),
);

// Inspect copies of a trip across nodes (defaults to NOT flushing so outages are visible)
router.get(
  "/api/step4/copies/:id",
  route(async (req) =>
    S4.copies(+req.params.id, { flush: req.query.flush === "1" }),
  ),
);

// Run Step 4 Cases #1-#4
router.post(
  "/api/step4/case/:c",
  route(async (req) => {
    const c = String(req.params.c);
    const frag = +req.body.fragmentNode === 3 ? 3 : 2;
    const preferredId = req.body.id ? +req.body.id : null;
    if (c === "1") return S4.runCase1(frag, preferredId);
    if (c === "2") return S4.runCase2(frag, preferredId);
    if (c === "3") return S4.runCase3(frag, preferredId);
    if (c === "4") return S4.runCase4(frag, preferredId);
    throw Object.assign(new Error("unknown step4 case (use 1, 2, 3, or 4)"), {
      status: 400,
    });
  }),
);

module.exports = router;
