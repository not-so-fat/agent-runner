// Focused checks for weighted placement, account quota and Deck grants
// (NOT-1271). Three deterministic cases, doubles and virtual time only,
// no live service calls:
//   (1) two contending claims — only fitting weighted work starts; node
//       filters (health, signed-in CLI + account, labels, CPU, memory,
//       affinity, free weight/slots), leader preference and the reserved
//       Dealer slot all hold on the atomic claim reservation,
//   (2) a capped account yields zero across nodes, while an unknown
//       account / unknown probe snapshot is reported distinctly (never
//       a silent zero),
//   (3) Deck grants: an outage leaves the one job queued (process
//       alive), explicit denial fails closed, renewal fires at exactly
//       half TTL only for a live lease, and terminal/lost revoke with a
//       durable retry while freeing capacity immediately.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import {
  DeckGrantManager,
  createPlacement,
} from "../src/placement.js";

const NOW = 1_700_000_000_000;
const OWNER = { ownerId: "owner-a", sessionId: "s1" };
const CLIENT = "client-deck-1";
const ACCOUNT = "acct-deck-1";

function makeClock(start = NOW) {
  const clock = { t: start };
  clock.now = () => clock.t;
  clock.tick = (ms) => { clock.t += ms; return clock.t; };
  return clock;
}

function makeDispatcher({ clock = makeClock(), caps, deck = null, path = ":memory:", retryBaseMs = 1_000 } = {}) {
  let n = 0;
  const dispatcher = createJobDispatcher({
    path,
    now: clock.now,
    idGenerator: () => `id-${++n}`,
    placement: { manualCaps: caps ?? { [`${CLIENT}:${ACCOUNT}`]: 100 } },
    deckGrants: deck,
    grantRetryBaseMs: retryBaseMs,
  });
  return { dispatcher, clock };
}

function makeJob(id, {
  weight = 2,
  clientId = CLIENT,
  accountId = ACCOUNT,
  grantId = "grant-1",
  constraints = {},
} = {}) {
  const job = structuredClone(GOLDEN_VECTORS.deckEditJob);
  job.id = id;
  job.idempotencyKey = `idem-${id}`;
  job.owner = { kind: "deck", id: "owner-a" };
  job.clientId = clientId;
  job.accountId = accountId;
  job.grantId = grantId;
  job.weight = weight;
  job.constraints = { capabilities: ["read", "write"], ...constraints };
  job.createdAt = NOW;
  return job;
}

async function addNode(d, nodeId, opts = {}) {
  // Snapshot fields default when the key is absent; passing an explicit
  // `undefined` omits the field (an unprobed/unknown snapshot dimension).
  const pick = (key, fallback) => (Object.hasOwn(opts, key) ? opts[key] : fallback);
  const freeCpu = pick("freeCpu", 4);
  const freeRamMb = pick("freeRamMb", 4096);
  const freeSlots = pick("freeSlots", 3);
  const cliLogin = pick("cliLogin", "runner");
  const cliAccount = pick("cliAccount", ACCOUNT);
  return d.enrollNode({
    nodeId,
    capabilities: opts.capabilities ?? ["read", "write"],
    capacity: {
      totalWeight: opts.totalWeight ?? 10,
      availableWeight: opts.availableWeight ?? 10,
    },
    labels: opts.labels ?? { host: "vps" },
    kind: "local-vps",
    os: "linux/x64",
    ...(freeCpu !== undefined ? { freeCpu } : {}),
    ...(freeRamMb !== undefined ? { freeRamMb } : {}),
    ...(freeSlots !== undefined ? { freeSlots } : {}),
    ...(cliLogin !== undefined ? { cliLogin } : {}),
    ...(cliAccount !== undefined ? { cliAccount } : {}),
  });
}

const nodeEval = (evaluation, nodeId) => evaluation.nodes.find((n) => n.nodeId === nodeId);

function deckDouble(mode, clock) {
  const calls = { check: [], renew: [], revoke: [] };
  const grantFor = (id) => ({
    contractVersion: "1.0.0",
    id,
    subject: { kind: "deck", id: "owner-a" },
    scopes: ["job.edit"],
    issuedAt: clock.now(),
    expiresAt: clock.now() + 60_000,
    revokedAt: null,
    status: "active",
    reference: `ref-${id}`,
  });
  return {
    calls,
    async check({ grantId }) {
      calls.check.push(grantId);
      if (mode.check === "outage") throw new Error("deck unavailable");
      if (mode.check === "denied") return { status: "denied" };
      return { status: "allowed", grant: grantFor(grantId) };
    },
    async renew(grant, { expiresAt } = {}) {
      calls.renew.push(grant.id);
      if (mode.renew === "outage") throw new Error("deck unavailable");
      return { ...grantFor(grant.id), expiresAt };
    },
    async revoke(grant) {
      calls.revoke.push(grant?.id ?? null);
      if (mode.revoke === "outage") throw new Error("deck unavailable");
      return { revoked: true };
    },
  };
}

test("contending claims reserve atomically: only fitting work starts; filters, leader preference and Dealer reserve hold", async () => {
  // Phase A — two contending claims against one node with 5 free weight:
  // the first weight-3 job takes it, the second cannot fit and stays
  // queued; exactly one running job, reservation recorded once.
  {
    const { dispatcher: d } = makeDispatcher({ caps: { [`${CLIENT}:${ACCOUNT}`]: 6 } });
    try {
      await addNode(d, "node-a", { availableWeight: 5, freeSlots: 2 });
      await d.submit({ principal: OWNER, job: makeJob("job-a-fit-1", { weight: 3 }) });
      await d.submit({ principal: OWNER, job: makeJob("job-b-fit-2", { weight: 3 }) });
      const [first, second] = await Promise.all([
        d.claimNext({ nodeId: "node-a" }),
        d.claimNext({ nodeId: "node-a" }),
      ]);
      const claims = [first, second].filter(Boolean);
      assert.equal(claims.length, 1);
      assert.equal(claims[0].jobId, "job-a-fit-1");
      assert.equal(claims[0].status, "running");
      assert.equal(claims[0].reservation.nodeId, "node-a");
      assert.equal(d.placement.reservationFor("job-a-fit-1").weight, 3);
      assert.equal(d.placement.reservationFor("job-b-fit-2"), null);
      assert.equal((await d.getNode({ nodeId: "node-a" })).capacity.availableWeight, 2);
      assert.equal((await d.status({ principal: OWNER, jobId: "job-b-fit-2" })).status, "queued");
      // Remaining account quota is 3 but the node only has 2 free: no_fit
      // (a known zero for this weight), distinct from capped below.
      const noFit = await d.capacity(CLIENT, ACCOUNT, 3, {});
      assert.equal(noFit.status, "no_fit");
      assert.equal(noFit.availableWeight, 0);
      assert.equal(noFit.account.remainingWeight, 3);
      assert.equal((await d.capacity(CLIENT, ACCOUNT, 2, {})).status, "ok");
    } finally { d.close(); }
  }

  // Phase B — every filter dimension on its own node; only the fitting
  // node can claim the CPU/memory-demanding job.
  {
    const { dispatcher: d } = makeDispatcher();
    try {
      await addNode(d, "node-offline");
      await d.setNodeAvailable("node-offline", false);
      await addNode(d, "node-unsigned", { cliLogin: undefined, cliAccount: undefined });
      await addNode(d, "node-wrong-acct", { cliAccount: "acct-other" });
      await addNode(d, "node-low-cpu", { freeCpu: 0.5 });
      await addNode(d, "node-low-mem", { freeRamMb: 512 });
      await addNode(d, "node-wrong-label", { labels: { host: "other" } });
      await addNode(d, "node-good");
      const job = makeJob("job-filter-1", {
        weight: 2,
        constraints: { minFreeCpu: 2, minRamMb: 2048 },
      });
      await d.submit({ principal: OWNER, job });
      const evaluation = await d.capacity({ job });
      assert.equal(evaluation.chosenNodeId, "node-good");
      assert.ok(nodeEval(evaluation, "node-offline").reasons.includes("node_offline"));
      assert.ok(nodeEval(evaluation, "node-unsigned").reasons.includes("cli_login_unknown"));
      assert.equal(nodeEval(evaluation, "node-unsigned").status, "unknown");
      assert.ok(nodeEval(evaluation, "node-wrong-acct").reasons.includes("cli_account_mismatch"));
      assert.ok(nodeEval(evaluation, "node-low-cpu").reasons.includes("insufficient_cpu"));
      assert.ok(nodeEval(evaluation, "node-low-mem").reasons.includes("insufficient_memory"));
      assert.ok(nodeEval(evaluation, "node-wrong-label").reasons.includes("label_mismatch"));
      for (const bad of ["node-offline", "node-unsigned", "node-wrong-acct", "node-low-cpu", "node-low-mem", "node-wrong-label"]) {
        if (bad === "node-offline") continue; // offline claims throw node_unavailable (legacy gate)
        assert.equal(await d.claimNext({ nodeId: bad }), null, `${bad} must not claim`);
      }
      assert.equal((await d.status({ principal: OWNER, jobId: "job-filter-1" })).status, "queued");
      const claimed = await d.claimNext({ nodeId: "node-good" });
      assert.equal(claimed.jobId, "job-filter-1");

      // Resume affinity pins placement to the recorded node only. The
      // still-queued affinity job evaluates as a mismatch everywhere else.
      const affinityJob = makeJob("job-affinity-1", {
        weight: 1,
        constraints: { affinityNodeId: "node-good" },
      });
      await d.submit({ principal: OWNER, job: affinityJob });
      const affinityEval = await d.capacity({ job: affinityJob });
      assert.equal(affinityEval.chosenNodeId, "node-good");
      assert.ok(nodeEval(affinityEval, "node-low-cpu").reasons.includes("affinity_mismatch"));
    } finally { d.close(); }
  }

  // Phase C — leaders are preferred in the pull claim, and one eligible
  // slot is held for waiting Dealer work.
  {
    const { dispatcher: d } = makeDispatcher();
    try {
      await addNode(d, "node-follower");
      await addNode(d, "node-leader", { labels: { host: "vps", role: "leader" } });
      const normal = makeJob("job-a-normal-1", { weight: 2 });
      await d.submit({ principal: OWNER, job: normal });
      const followerEval = await d.capacity({ ...normal, jobId: normal.id, nodeId: "node-follower" });
      assert.ok(nodeEval(followerEval, "node-follower").reasons.includes("leader_preferred"));
      assert.equal(await d.claimNext({ nodeId: "node-follower" }), null);
      assert.equal((await d.claimNext({ nodeId: "node-leader" })).jobId, "job-a-normal-1");
    } finally { d.close(); }
  }
  {
    const { dispatcher: d } = makeDispatcher();
    try {
      await addNode(d, "node-single-slot", { freeSlots: 1 });
      await d.submit({ principal: OWNER, job: makeJob("job-a-normal-2", { weight: 2 }) });
      await d.submit({
        principal: OWNER,
        job: makeJob("job-z-dealer-2", { weight: 2, constraints: { dealer: true } }),
      });
      const normalEval = await d.capacity({ jobId: "job-a-normal-2", nodeId: "node-single-slot" });
      assert.ok(nodeEval(normalEval, "node-single-slot").reasons.includes("dealer_reserve"));
      // The non-Dealer job cannot take the last slot; the waiting Dealer
      // job itself claims it.
      const claimed = await d.claimNext({ nodeId: "node-single-slot" });
      assert.equal(claimed.jobId, "job-z-dealer-2");
      assert.equal((await d.status({ principal: OWNER, jobId: "job-a-normal-2" })).status, "queued");
    } finally { d.close(); }
  }
});

test("a capped account yields zero across nodes; unknown account and unknown probes are reported distinctly", async () => {
  const cappedCaps = {
    [`${CLIENT}:acct-capped`]: 0,
    [`${CLIENT}:${ACCOUNT}`]: 4,
  };
  const { dispatcher: d } = makeDispatcher({ caps: cappedCaps });
  try {
    await addNode(d, "node-cap-1", { cliAccount: "acct-capped" });
    await addNode(d, "node-cap-2", { cliAccount: "acct-capped" });
    await addNode(d, "node-good-empty", { cliAccount: ACCOUNT });

    // Capped: a known zero on every node, whatever their free weight.
    const capped = await d.capacity(CLIENT, "acct-capped", 1, { host: "vps" });
    assert.equal(capped.status, "capped");
    assert.equal(capped.availableWeight, 0);
    assert.equal(capped.eligibleWeight, 0);
    assert.equal(capped.account.status, "capped");
    assert.equal(capped.account.remainingWeight, 0);
    assert.deepEqual(capped.fittingNodeIds, []);
    assert.equal(capped.chosenNodeId, null);
    const viaHandle = await d.handle({
      method: "GET", path: "/capacity",
      query: { clientId: CLIENT, accountId: "acct-capped", weight: "1" },
    });
    assert.equal(viaHandle.status, 200);
    assert.equal(viaHandle.body.status, "capped");
    assert.equal(viaHandle.body.availableWeight, 0);
    await d.submit({
      principal: OWNER,
      job: makeJob("job-capped-1", { weight: 1, accountId: "acct-capped" }),
    });
    assert.equal(await d.claimNext({ nodeId: "node-cap-1" }), null);
    assert.equal(await d.claimNext({ nodeId: "node-cap-2" }), null);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-capped-1" })).status, "queued");

    // Unknown account: no cap input at all — reported as unknown with a
    // null weight, never collapsed into the capped zero above.
    const unknown = await d.capacity(CLIENT, "acct-unknown", 1, {});
    assert.equal(unknown.status, "unknown");
    assert.equal(unknown.availableWeight, null);
    assert.equal(unknown.account.status, "unknown");
    assert.equal(unknown.account.capWeight, null);
    assert.equal(unknown.account.remainingWeight, null);
    assert.equal(unknown.chosenNodeId, null);

    // Quota accounting: the good account (cap 4) runs one weight-3 job,
    // leaving 1 — weight 2 is capped-zero, weight 1 still fits.
    await d.submit({ principal: OWNER, job: makeJob("job-quota-1", { weight: 3 }) });
    // The capped job is queued first but cannot fit anywhere; the quota
    // job claims on the good node ahead of it by placement, not FIFO.
    const claimedQuota = await d.claimNext({ nodeId: "node-good-empty" });
    assert.equal(claimedQuota.jobId, "job-quota-1");
    const overQuota = await d.capacity(CLIENT, ACCOUNT, 2, {});
    assert.equal(overQuota.status, "capped");
    assert.equal(overQuota.availableWeight, 0);
    assert.equal(overQuota.account.usedWeight, 3);
    assert.equal(overQuota.account.remainingWeight, 1);
    assert.equal((await d.capacity(CLIENT, ACCOUNT, 1, {})).status, "ok");
  } finally { d.close(); }

  // Unknown probes: a node whose snapshot has no CLI/slot fields is
  // unknown (not zero, not eligible) and admits nothing.
  {
    const { dispatcher: d2 } = makeDispatcher();
    try {
      await addNode(d2, "node-no-probes", {
        cliLogin: undefined, cliAccount: undefined, freeSlots: undefined,
      });
      await d2.submit({ principal: OWNER, job: makeJob("job-probe-1", { weight: 1 }) });
      const evaluation = await d2.capacity({ jobId: "job-probe-1" });
      assert.equal(evaluation.status, "unknown");
      assert.equal(evaluation.availableWeight, null);
      const bare = nodeEval(evaluation, "node-no-probes");
      assert.equal(bare.status, "unknown");
      assert.ok(bare.unknownReasons.includes("cli_login_unknown"));
      assert.ok(bare.unknownReasons.includes("slot_unknown"));
      assert.equal(await d2.claimNext({ nodeId: "node-no-probes" }), null);
      assert.equal((await d2.status({ principal: OWNER, jobId: "job-probe-1" })).status, "queued");
    } finally { d2.close(); }
  }

  // The standalone capacity(client, account, weight, labels) shape over a
  // registered node snapshot, plus atomic reserve/release in one process.
  {
    const clock = makeClock();
    const placement = createPlacement({
      now: clock.now,
      manualCaps: { [`${CLIENT}:${ACCOUNT}`]: 5 },
    });
    placement.setNodes([{
      nodeId: "node-solo", state: "active", labels: { host: "vps" },
      capabilities: ["read", "write"],
      capacity: { totalWeight: 5, availableWeight: 5 },
      freeCpu: 4, freeRamMb: 4096, freeSlots: 2,
      cliLogin: "runner", cliAccount: ACCOUNT, heartbeatAt: NOW,
    }]);
    const ok = placement.capacity(CLIENT, ACCOUNT, 3, { host: "vps" });
    assert.equal(ok.status, "ok");
    assert.equal(ok.chosenNodeId, "node-solo");
    const jobA = makeJob("job-solo-a", { weight: 3 });
    const jobB = makeJob("job-solo-b", { weight: 3 });
    placement.reserve(jobA);
    assert.throws(() => placement.reserve(jobB), /placement refused/);
    placement.release(jobA.id);
    assert.equal(placement.reserve(jobB).jobId, "job-solo-b");
    // Cap 5 with 3 reserved: another weight-3 piece exceeds the quota.
    assert.equal(placement.capacity(CLIENT, ACCOUNT, 3, {}).status, "capped");
    assert.equal(placement.capacity(CLIENT, ACCOUNT, 3, {}).availableWeight, 0);
  }
});

test("Deck grants: outage queues, denial fails closed, half-TTL renewal needs a live lease, terminal/lost revoke retries durably and frees capacity", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-placement-"));
  const dbPath = join(dir, "placement.sqlite");
  const clock = makeClock();
  const mode = { check: "outage", renew: "ok", revoke: "outage" };
  const deck = deckDouble(mode, clock);
  try {
    // Phase A — outage leaves exactly one queued job; explicit denial
    // fails closed the same way (without degradation); recovery admits.
    const { dispatcher: d } = makeDispatcher({ clock, deck, path: dbPath });
    await addNode(d, "node-grant", { totalWeight: 6, availableWeight: 6 });
    await d.submit({ principal: OWNER, job: makeJob("job-grant-1", { weight: 2, grantId: "grant-1" }) });

    assert.equal(await d.claimNext({ nodeId: "node-grant" }), null);
    assert.equal((await d.list({ principal: OWNER })).length, 1);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-grant-1" })).status, "queued");
    assert.equal(d.grantManager.degraded, true);
    assert.match(d.grantManager.lastError, /deck unavailable/);
    assert.deepEqual(deck.calls.check, ["grant-1"]);
    // The process/dispatcher stays usable through the outage.
    assert.equal((await d.capacity({ jobId: "job-grant-1", grantStatus: "unknown" })).status, "unknown");

    mode.check = "denied";
    assert.equal(await d.claimNext({ nodeId: "node-grant" }), null);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-grant-1" })).status, "queued");
    assert.deepEqual(deck.calls.check, ["grant-1", "grant-1"]);
    assert.equal((await d.capacity({ jobId: "job-grant-1", grantStatus: "denied" })).status, "denied");

    mode.check = "allowed";
    const claimed = await d.claimNext({ nodeId: "node-grant" });
    assert.equal(claimed.jobId, "job-grant-1");
    assert.equal(claimed.lease.expiresAt - claimed.lease.acquiredAt, 60_000);
    assert.equal(d.grantManager.entryFor("job-grant-1").grantId, "grant-1");
    assert.equal(d.grantManager.entryFor("job-grant-1").leaseExpiresAt, claimed.lease.expiresAt);
    assert.equal((await d.getNode({ nodeId: "node-grant" })).capacity.availableWeight, 4);

    // Terminal completion frees capacity immediately, even though the
    // Deck revoke meets an outage and stays pending for retry.
    const fence = {
      jobId: "job-grant-1", nodeId: "node-grant",
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const completed = await d.complete({ ...fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
    assert.equal((await d.getNode({ nodeId: "node-grant" })).capacity.availableWeight, 6);
    assert.equal(d.placement.reservationFor("job-grant-1"), null);
    assert.equal(d.grantManager.pendingRevokes().length, 1);
    assert.equal(d.grantManager.pendingRevokes()[0].jobId, "job-grant-1");
    assert.equal(d.grantManager.pendingRevokes()[0].terminalStatus, "completed");
    assert.equal(d.grantManager.entryFor("job-grant-1").terminal, true);
    assert.equal(d.grantManager.entryFor("job-grant-1").revoked, false);
    assert.equal(d.grantManager.degraded, true);
    // Not yet due: a retry pass before the backoff instant does nothing.
    assert.deepEqual(await d.grantManager.retryRevokes(), []);
    d.close();

    // Durable retry: reopening the same file reloads the pending revoke;
    // once Deck recovers and the backoff instant passes, it revokes.
    clock.tick(1_000);
    const reopened = makeDispatcher({ clock, deck, path: dbPath });
    const d2 = reopened.dispatcher;
    try {
      assert.equal(d2.grantManager.pendingRevokes().length, 1);
      assert.equal(d2.grantManager.pendingRevokes()[0].attempts, 1);
      mode.revoke = "ok";
      const outcomes = await d2.grantManager.retryRevokes();
      assert.equal(outcomes.length, 1);
      assert.equal(outcomes[0].status, "revoked");
      assert.equal(d2.grantManager.pendingRevokes().length, 0);
      assert.equal(d2.grantManager.entryFor("job-grant-1").revoked, true);
      assert.equal((await d2.status({ principal: OWNER, jobId: "job-grant-1" })).status, "completed");
    } finally { d2.close(); }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // Phase B — lost jobs revoke too (with the same durable retry), and
  // capacity is freed at the lost commit, before the revoke lands.
  {
    const lostClock = makeClock();
    const lostMode = { check: "allowed", renew: "ok", revoke: "outage" };
    const lostDeck = deckDouble(lostMode, lostClock);
    const { dispatcher: d } = makeDispatcher({ clock: lostClock, deck: lostDeck });
    try {
      await addNode(d, "node-lost", { totalWeight: 4, availableWeight: 4 });
      await d.submit({ principal: OWNER, job: makeJob("job-lost-grant", { weight: 2, grantId: "grant-lost" }) });
      const claimed = await d.claimNext({ nodeId: "node-lost" });
      assert.equal(claimed.jobId, "job-lost-grant");
      lostClock.tick(60_000); // lease boundary: now >= lease_expires_at
      const swept = await d.sweepExpiredLeases();
      assert.deepEqual(swept.map((r) => r.jobId), ["job-lost-grant"]);
      assert.equal((await d.status({ principal: OWNER, jobId: "job-lost-grant" })).status, "lost");
      assert.equal((await d.getNode({ nodeId: "node-lost" })).capacity.availableWeight, 4);
      assert.equal(d.placement.reservationFor("job-lost-grant"), null);
      assert.equal(d.grantManager.pendingRevokes().length, 1);
      assert.equal(d.grantManager.pendingRevokes()[0].terminalStatus, "lost");
      lostMode.revoke = "ok";
      lostClock.tick(1_000);
      assert.equal((await d.grantManager.retryRevokes())[0].status, "revoked");
      assert.equal(d.grantManager.pendingRevokes().length, 0);
    } finally { d.close(); }
  }

  // Phase C — half-TTL renewal boundary, live-lease only, outage-safe.
  {
    const renewClock = makeClock();
    const renewMode = { check: "allowed", renew: "ok", revoke: "ok" };
    const renewDeck = deckDouble(renewMode, renewClock);
    const manager = new DeckGrantManager({ client: renewDeck, now: renewClock.now, retryBaseMs: 1_000 });
    const grant = (id) => ({
      contractVersion: "1.0.0", id,
      subject: { kind: "deck", id: "owner-a" }, scopes: ["job.edit"],
      issuedAt: NOW, expiresAt: NOW + 60_000, revokedAt: null,
      status: "active", reference: `ref-${id}`,
    });
    manager.register({ jobId: "job-live", grant: grant("g-live"), leaseExpiresAt: NOW + 90_000, acquiredAt: NOW });
    manager.register({ jobId: "job-dead-lease", grant: grant("g-dead"), leaseExpiresAt: NOW + 10_000, acquiredAt: NOW });
    assert.equal(manager.entryFor("job-live").nextRenewAt, NOW + 30_000);

    renewClock.tick(29_999);
    await manager.renewDue();
    assert.deepEqual(renewDeck.calls.renew, []);

    renewClock.tick(1); // exactly half TTL
    const outcomes = await manager.renewDue();
    assert.deepEqual(renewDeck.calls.renew, ["g-live"]);
    assert.equal(outcomes.find((o) => o.jobId === "job-live").status, "renewed");
    assert.equal(outcomes.find((o) => o.jobId === "job-dead-lease").reason, "lease_expired");
    assert.equal(manager.entryFor("job-live").expiresAt, NOW + 90_000);
    assert.equal(manager.entryFor("job-live").nextRenewAt, NOW + 60_000);

    // A renew outage degrades without throwing; recovery renews on retry.
    manager.register({
      jobId: "job-renew-outage", grant: { ...grant("g-out"), issuedAt: NOW + 30_000, expiresAt: NOW + 90_000 },
      leaseExpiresAt: NOW + 120_000, acquiredAt: NOW + 30_000,
    });
    renewMode.renew = "outage";
    renewClock.tick(30_000); // NOW+60_000: g-out hits its half TTL
    const outageOutcomes = await manager.renewDue();
    assert.equal(outageOutcomes.find((o) => o.jobId === "job-renew-outage").status, "pending");
    assert.equal(manager.degraded, true);
    renewMode.renew = "ok";
    renewClock.tick(1_000);
    await manager.renewDue();
    assert.equal(manager.degraded, false);
    assert.ok(renewDeck.calls.renew.includes("g-out"));

    // Terminal entries never renew again.
    const before = renewDeck.calls.renew.length;
    await manager.revokeForJob("job-live", { status: "completed" });
    renewClock.tick(60_000);
    await manager.renewDue();
    assert.equal(renewDeck.calls.renew.length, before);
  }
});
