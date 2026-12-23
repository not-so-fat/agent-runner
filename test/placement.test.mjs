import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import * as adaptersApi from "../src/adapters.js";

const { discoverLocalCapabilities } = adaptersApi;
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
    ...(opts.runtimeCapabilities !== undefined ? { runtimeCapabilities: opts.runtimeCapabilities } : {}),
  });
}

async function addMacNode(d, nodeId, opts = {}) {
  const pick = (key, fallback) => (Object.hasOwn(opts, key) ? opts[key] : fallback);
  const freeCpu = pick("freeCpu", 4);
  const freeRamMb = pick("freeRamMb", 8192);
  const freeSlots = pick("freeSlots", 2);
  const cliLogin = pick("cliLogin", "mac-user");
  const cliAccount = pick("cliAccount", ACCOUNT);
  return d.enrollNode({
    nodeId,
    kind: "tailnet-mac",
    peerId: "peer-mac-1",
    mcpEndpoint: "https://mac-1.tailnet.example.test/mcp",
    capabilities: opts.capabilities ?? ["read", "write"],
    capacity: {
      totalWeight: opts.totalWeight ?? 10,
      availableWeight: opts.availableWeight ?? 10,
    },
    labels: opts.labels ?? { host: "mac" },
    os: "darwin/arm64",
    ...(freeCpu !== undefined ? { freeCpu } : {}),
    ...(freeRamMb !== undefined ? { freeRamMb } : {}),
    ...(freeSlots !== undefined ? { freeSlots } : {}),
    ...(cliLogin !== undefined ? { cliLogin } : {}),
    ...(cliAccount !== undefined ? { cliAccount } : {}),
  });
}

function makeFleetDispatcher({ clock = makeClock(), caps, pool, remoteRehearsal = false, legacyOptIn = false, defaultLabels } = {}) {
  let n = 0;
  const dispatcher = createJobDispatcher({
    now: clock.now,
    idGenerator: () => `id-${++n}`,
    tailnet: { bind: "100.64.1.2:8443", serverId: "dispatcher-vps-1", allowRemote: true },
    placement: {
      manualCaps: caps ?? { [`${CLIENT}:${ACCOUNT}`]: 100 },
      ...(pool && { pool }),
      ...(remoteRehearsal ? { remoteRehearsal: true } : {}),
      ...(legacyOptIn ? { legacyOptIn: true } : {}),
      ...(defaultLabels !== undefined ? { defaultLabels } : {}),
    },
  });
  return { dispatcher, clock };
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

test("contending claims reserve atomically: only fitting work starts; filters, leader preference without a Dealer reserve", async () => {
  // Both jobs fit despite obsolete node and job fields.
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
      assert.equal(claims.length, 2);
      assert.equal(claims[0].jobId, "job-a-fit-1");
      assert.equal(claims[0].status, "running");
      assert.equal(claims[0].reservation.nodeId, "node-a");
      assert.equal("weight" in claims[0].reservation, false);
      assert.equal("capacity" in await d.getNode({ nodeId: "node-a" }), false);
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
      // Explicitly pinned: in the fleet pool an unlabelled job carries
      // no host requirement, so the label filter is exercised with an
      // explicit `host:vps` pin (explicit labels pin in both pools).
      const job = makeJob("job-filter-1", {
        weight: 2,
        constraints: { minFreeCpu: 2, minRamMb: 2048, labels: { host: "vps" } },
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
      assert.equal(nodeEval(normalEval, "node-single-slot").eligible, true);
      const claimed = await d.claimNext({ nodeId: "node-single-slot" });
      assert.equal(claimed.jobId, "job-a-normal-2");
      assert.equal((await d.status({ principal: OWNER, jobId: "job-z-dealer-2" })).status, "queued");
    } finally { d.close(); }
  }

  {
    const { dispatcher: d } = makeDispatcher();
    try {
      await addNode(d, "node-one-slot", { availableWeight: 10, totalWeight: 10, freeSlots: 1 });
      for (const id of ["job-slot-1", "job-slot-2", "job-slot-3"]) {
        await d.submit({ principal: OWNER, job: makeJob(id, { weight: 1 }) });
      }
      const [first, second] = await Promise.all([
        d.claimNext({ nodeId: "node-one-slot" }),
        d.claimNext({ nodeId: "node-one-slot" }),
      ]);
      assert.deepEqual([first.jobId, second.jobId], ["job-slot-1", "job-slot-2"]);
      await d.heartbeatNode({ nodeId: "node-one-slot", freeSlots: 0 });
      assert.equal((await d.getNode({ nodeId: "node-one-slot" })).freeSlots, 0);
      assert.equal((await d.claimNext({ nodeId: "node-one-slot" })).jobId, "job-slot-3");
    } finally { d.close(); }
  }

  // A denied Dealer grant does not prevent another job from starting.
  {
    const deck = {
      async check({ grantId }) {
        return grantId === "grant-dealer-deny" ? { status: "denied" } : { status: "allowed", grant: null };
      },
      async renew(grant) { return grant; },
      async revoke() { return { revoked: true }; },
    };
    const { dispatcher: d } = makeDispatcher({ deck });
    try {
      await addNode(d, "node-g", { freeSlots: 1 });
      await d.submit({
        principal: OWNER,
        job: makeJob("job-a-dealer-grant", {
          weight: 1, grantId: "grant-dealer-deny", constraints: { dealer: true },
        }),
      });
      const normal = makeJob("job-b-normal-g", { weight: 1, grantId: "grant-normal-ok" });
      await d.submit({ principal: OWNER, job: normal });
      const evaluation = await d.capacity({ job: normal });
      assert.equal((await d.claimNext({ nodeId: "node-g" })).jobId, "job-b-normal-g");
      assert.equal((await d.status({ principal: OWNER, jobId: "job-a-dealer-grant" })).status, "queued");
    } finally { d.close(); }
  }

});

test("default placement reserves unlabelled work for the VPS even after remote rehearsal", async () => {
  const { dispatcher: d } = makeFleetDispatcher({ remoteRehearsal: true });
  try {
    await addNode(d, "node-default-vps", { freeSlots: 1 });
    await addMacNode(d, "node-default-mac", { freeSlots: 2 });
    const job = makeJob("job-default-vps", { weight: 1 });
    await d.submit({ principal: OWNER, job });
    assert.equal(await d.claimNext({ nodeId: "node-default-mac", peerId: "peer-mac-1" }), null);
    assert.deepEqual((await d.capacity({ job })).labels, { host: "vps" });
    assert.equal((await d.claimNext({ nodeId: "node-default-vps" })).jobId, "job-default-vps");
  } finally { d.close(); }
});

test("fleet pool keeps unlabelled work eligible on both nodes while pinned work waits", async () => {
  {
    const { dispatcher: d } = makeFleetDispatcher({
      pool: "fleet",
      caps: { [`${CLIENT}:${ACCOUNT}`]: 100, [`${CLIENT}:acct-capped`]: { status: "capped" } },
      remoteRehearsal: true,
    });
    try {
      await addNode(d, "node-j-vps", { freeSlots: 1, availableWeight: 10, totalWeight: 10 });
      await addMacNode(d, "node-j-mac", { freeSlots: 2 });
      const pinned = makeJob("job-j-pinned-1", {
        weight: 1, constraints: { labels: { host: "vps" } },
      });
      const unlabelled = makeJob("job-j-unlabelled-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: pinned });
      await d.submit({ principal: OWNER, job: unlabelled });

      const evaluation = await d.capacity({ job: unlabelled });
      assert.equal(evaluation.pool, "fleet");
      assert.deepEqual(evaluation.labels, {});
      assert.equal(evaluation.chosenNodeId, "node-j-mac");
      assert.equal(nodeEval(evaluation, "node-j-mac").eligible, true);
      assert.ok(nodeEval(evaluation, "node-j-vps").eligible);

      assert.equal((await d.claimNext({ nodeId: "node-j-mac", peerId: "peer-mac-1" })).jobId, "job-j-unlabelled-1");
      assert.equal((await d.claimNext({ nodeId: "node-j-vps" })).jobId, "job-j-pinned-1");
      assert.equal((await d.status({ principal: OWNER, jobId: "job-j-unlabelled-1" })).currentNodeId, "node-j-mac");
      assert.equal((await d.status({ principal: OWNER, jobId: "job-j-pinned-1" })).currentNodeId, "node-j-vps");

      const capped = makeJob("job-j-capped-1", { weight: 1, accountId: "acct-capped" });
      await d.submit({ principal: OWNER, job: capped });
      const cappedEval = await d.capacity({ job: capped });
      assert.equal(cappedEval.status, "capped");
      assert.equal(cappedEval.chosenNodeId, null);
      assert.deepEqual(cappedEval.fittingNodeIds, []);
      assert.equal(await d.claimNext({ nodeId: "node-j-mac", peerId: "peer-mac-1" }), null);
      assert.equal((await d.status({ principal: OWNER, jobId: "job-j-capped-1" })).status, "queued");
    } finally { d.close(); }
  }

  {
    const { dispatcher: d } = makeFleetDispatcher({ pool: "fleet", remoteRehearsal: true });
    try {
      await addNode(d, "node-j2-vps", { freeSlots: 1, availableWeight: 10, totalWeight: 10 });
      await addMacNode(d, "node-j2-mac", { freeSlots: 2 });
      const pinned = makeJob("job-j2-pinned-1", {
        weight: 1, constraints: { labels: { host: "vps" } },
      });
      const dealer = makeJob("job-j2-dealer-1", {
        weight: 1, constraints: { dealer: true },
      });
      await d.submit({ principal: OWNER, job: pinned });
      await d.submit({ principal: OWNER, job: dealer });
      const dealerEval = await d.capacity({ job: dealer });
      assert.ok(nodeEval(dealerEval, "node-j2-vps").eligible);
      assert.equal(dealerEval.chosenNodeId, "node-j2-mac");
      assert.equal((await d.claimNext({ nodeId: "node-j2-mac", peerId: "peer-mac-1" })).jobId, "job-j2-dealer-1");
      assert.equal((await d.claimNext({ nodeId: "node-j2-vps" })).jobId, "job-j2-pinned-1");
    } finally { d.close(); }
  }

  // Repair regression (configured defaults): a previously supported
  // `defaultLabels: { host: "vps" }` placement config must not silently
  // disable the fleet default — the pool stays fleet, unlabelled work
  // carries no host label, and the rehearsed Mac fits it. Host defaults
  // apply only under the legacy override (asserted in case 3).
  {
    const { dispatcher: d } = makeFleetDispatcher({
      pool: "fleet", remoteRehearsal: true, defaultLabels: { host: "vps" },
    });
    try {
      await addNode(d, "node-j3-vps", { freeSlots: 2 });
      await addMacNode(d, "node-j3-mac", { freeSlots: 2 });
      const unlabelled = makeJob("job-j3-unlabelled-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: unlabelled });
      const evaluation = await d.capacity({ job: unlabelled });
      assert.equal(evaluation.pool, "fleet");
      assert.deepEqual(evaluation.labels, {});
      assert.equal(evaluation.chosenNodeId, "node-j3-mac");
      assert.equal(nodeEval(evaluation, "node-j3-mac").eligible, true);
      assert.equal((await d.claimNext({ nodeId: "node-j3-mac", peerId: "peer-mac-1" })).jobId, "job-j3-unlabelled-1");
    } finally { d.close(); }
  }
});

test("pool boundaries, capped/unknown quota and Deck grants: absent resume node is node_unavailable, legacyOptIn restores VPS default, query cannot self-attest rehearsal", async () => {
  // Acceptance criterion 2 (NOT-1311), asserted first so this case
  // fails on its own criterion against the pre-fleet base: resuming
  // work with no recorded node fails `node_unavailable` and assigns
  // nothing, and `legacyOptIn` restores the `host:vps` default.
  {
    const { dispatcher: d } = makeFleetDispatcher({ pool: "fleet" });
    try {
      await addNode(d, "node-k-vps", { freeSlots: 2 });
      await addMacNode(d, "node-k-mac", { freeSlots: 2 });
      const neverClaimed = makeJob("job-k-resume-absent-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: neverClaimed });
      await assert.rejects(
        d.resume({ principal: OWNER, jobId: "job-k-resume-absent-1" }),
        (error) => error.code === "node_unavailable",
      );
      assert.equal((await d.status({ principal: OWNER, jobId: "job-k-resume-absent-1" })).status, "queued");
    } finally { d.close(); }
  }
  {
    const { dispatcher: d } = makeFleetDispatcher({ remoteRehearsal: true, legacyOptIn: true });
    try {
      await addNode(d, "node-k2-vps", { freeSlots: 2 });
      await addMacNode(d, "node-k2-mac", { freeSlots: 2 });
      const unlabelled = makeJob("job-k-legacy-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: unlabelled });
      const evaluation = await d.capacity({ job: unlabelled });
      assert.equal(evaluation.pool, "legacy");
      assert.deepEqual(evaluation.labels, { host: "vps" });
      assert.equal(evaluation.chosenNodeId, "node-k2-vps");
      assert.ok(nodeEval(evaluation, "node-k2-mac").reasons.includes("remote_not_opted_in"));
      assert.equal((await d.claimNext({ nodeId: "node-k2-mac", peerId: "peer-mac-1" })), null);
      assert.equal((await d.claimNext({ nodeId: "node-k2-vps" })).jobId, "job-k-legacy-1");
    } finally { d.close(); }
  }

  // Repair regression (configured defaults): under `legacyOptIn` a
  // configured `defaultLabels: { host: "vps" }` is the intended host
  // default — unlabelled work stays pinned to VPS and fits no Mac.
  {
    const { dispatcher: d } = makeFleetDispatcher({
      remoteRehearsal: true, legacyOptIn: true, defaultLabels: { host: "vps" },
    });
    try {
      await addNode(d, "node-k3-vps", { freeSlots: 2 });
      await addMacNode(d, "node-k3-mac", { freeSlots: 2 });
      const unlabelled = makeJob("job-k3-legacy-default-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: unlabelled });
      const evaluation = await d.capacity({ job: unlabelled });
      assert.equal(evaluation.pool, "legacy");
      assert.deepEqual(evaluation.labels, { host: "vps" });
      assert.equal(evaluation.chosenNodeId, "node-k3-vps");
      assert.ok(nodeEval(evaluation, "node-k3-mac").reasons.includes("remote_not_opted_in"));
    } finally { d.close(); }
  }

  // Remaining boundaries: without an attested remote rehearsal a Mac
  // stays out of the unlabelled fleet pool (explicit remote opt-in
  // work still reaches it), and a query/job can never self-attest the
  // rehearsal — only the trusted placement config can.
  {
    const { dispatcher: d } = makeFleetDispatcher({ pool: "fleet" });
    try {
      await addNode(d, "node-k-vps", { freeSlots: 2 });
      await addMacNode(d, "node-k-mac", { freeSlots: 2 });
      const unlabelled = makeJob("job-k-unlabelled-1", { weight: 1 });
      await d.submit({ principal: OWNER, job: unlabelled });
      const evaluation = await d.capacity({ job: unlabelled });
      assert.equal(evaluation.pool, "fleet");
      assert.equal(evaluation.chosenNodeId, "node-k-vps");
      assert.ok(nodeEval(evaluation, "node-k-mac").reasons.includes("remote_rehearsal_required"));

      // Repair regression: `remoteRehearsal` flags on the query do not
      // admit the unrehearsed Mac through the dispatcher either.
      const sneakyEval = await d.capacity({
        job: makeJob("job-k-sneaky-1", { weight: 1 }), remoteRehearsal: true,
      });
      assert.equal(sneakyEval.chosenNodeId, "node-k-vps");
      assert.ok(nodeEval(sneakyEval, "node-k-mac").reasons.includes("remote_rehearsal_required"));
      const sneakyAliasEval = await d.capacity({
        job: makeJob("job-k-sneaky-2", { weight: 1 }), remoteRehearsalPassed: true,
      });
      assert.ok(nodeEval(sneakyAliasEval, "node-k-mac").reasons.includes("remote_rehearsal_required"));

      const macOptIn = makeJob("job-k-mac-optin-1", {
        weight: 1, constraints: { remote: true, labels: { host: "mac" } },
      });
      await d.submit({ principal: OWNER, job: macOptIn });
      assert.equal((await d.capacity({ job: macOptIn })).chosenNodeId, "node-k-mac");

      const absentAffinity = await d.capacity({
        job: makeJob("job-k-affinity-absent-1", {
          weight: 1, constraints: { affinityNodeId: "node-k-absent" },
        }),
      });
      assert.equal(absentAffinity.chosenNodeId, null);
      assert.equal(absentAffinity.status, "no_fit");
      assert.ok(absentAffinity.nodes.every((n) => n.reasons.includes("affinity_mismatch")));
      await assert.rejects(
        d.claimNext({ nodeId: "node-k-absent" }),
        (error) => error.code === "not_found",
      );
      // Same-node resume affinity still pins placement to present nodes.
      const macAffinity = await d.capacity({
        job: makeJob("job-k-affinity-mac-1", {
          weight: 1, constraints: { affinityNodeId: "node-k-mac" },
        }),
      });
      assert.equal(macAffinity.chosenNodeId, "node-k-mac");
    } finally { d.close(); }
  }

  // Repair regression (pure Placement): evaluate/reserve with a query
  // `remoteRehearsal` flag still cannot place unlabelled work on a Mac
  // when the placement config has no attested rehearsal.
  {
    const clock = makeClock();
    const placement = createPlacement({
      pool: "fleet",
      now: clock.now,
      manualCaps: { [`${CLIENT}:${ACCOUNT}`]: 100 },
    });
    const pureNode = (nodeId, kind, labels) => ({
      nodeId, state: "active", kind, labels,
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      freeCpu: 4, freeRamMb: 4096, freeSlots: 2,
      cliLogin: "runner", cliAccount: ACCOUNT, heartbeatAt: NOW,
    });
    placement.setNodes([
      pureNode("node-k-pure-vps", "local-vps", { host: "vps" }),
      pureNode("node-k-pure-mac", "tailnet-mac", { host: "mac" }),
    ]);
    const pureEval = placement.evaluate({
      job: makeJob("job-k-pure-1", { weight: 1 }), remoteRehearsal: true,
    });
    assert.equal(pureEval.chosenNodeId, "node-k-pure-vps");
    assert.ok(nodeEval(pureEval, "node-k-pure-mac").reasons.includes("remote_rehearsal_required"));
    const reservation = placement.reserve({
      job: makeJob("job-k-pure-2", { weight: 1 }), remoteRehearsal: true,
    });
    assert.equal(reservation.nodeId, "node-k-pure-vps");
  }

  // Capped/unknown quota phases, consolidated into this case to stay
  // within the frozen three-case budget.
  {
  const cappedCaps = {
    [`${CLIENT}:acct-capped`]: { status: "capped" },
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
    assert.equal(capped.account.status, "capped");
    assert.deepEqual(capped.fittingNodeIds, []);
    assert.equal(capped.chosenNodeId, null);
    const viaHandle = await d.handle({
      method: "GET", path: "/capacity",
      query: { clientId: CLIENT, accountId: "acct-capped", weight: "1" },
    });
    assert.equal(viaHandle.status, 200);
    assert.equal(viaHandle.body.status, "capped");
    await d.submit({
      principal: OWNER,
      job: makeJob("job-capped-1", { weight: 1, accountId: "acct-capped" }),
    });
    assert.equal(await d.claimNext({ nodeId: "node-cap-1" }), null);
    assert.equal(await d.claimNext({ nodeId: "node-cap-2" }), null);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-capped-1" })).status, "queued");

    const unknown = await d.capacity(CLIENT, "acct-unknown", 1, {});
    assert.equal(unknown.account.status, "unknown");
    assert.equal(unknown.chosenNodeId, null);

    await d.submit({ principal: OWNER, job: makeJob("job-quota-1", { weight: 3 }) });
    // The capped job is queued first but cannot fit anywhere; the quota
    // job claims on the good node ahead of it by placement, not FIFO.
    const claimedQuota = await d.claimNext({ nodeId: "node-good-empty" });
    assert.equal(claimedQuota.jobId, "job-quota-1");
    const overQuota = await d.capacity(CLIENT, ACCOUNT, 2, {});
    assert.equal(overQuota.status, "ok");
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
      const bare = nodeEval(evaluation, "node-no-probes");
      assert.equal(bare.status, "unknown");
      assert.ok(bare.unknownReasons.includes("cli_login_unknown"));
      assert.equal(await d2.claimNext({ nodeId: "node-no-probes" }), null);
      assert.equal((await d2.status({ principal: OWNER, jobId: "job-probe-1" })).status, "queued");
    } finally { d2.close(); }
  }

  // The standalone capacity(client, account, labels) shape over a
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
    assert.equal(placement.reserve(jobB).jobId, jobB.id);
    placement.release(jobA.id);
    placement.release(jobB.id);

    const slotPlacement = createPlacement({
      now: clock.now,
      manualCaps: { [`${CLIENT}:${ACCOUNT}`]: 100 },
    });
    slotPlacement.setNodes([{
      nodeId: "node-slot-solo", state: "active", labels: { host: "vps" },
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      freeCpu: 4, freeRamMb: 4096, freeSlots: 1,
      cliLogin: "runner", cliAccount: ACCOUNT, heartbeatAt: NOW,
    }]);
    slotPlacement.reserve(makeJob("job-slot-solo-a", { weight: 1 }));
    assert.equal(slotPlacement.reserve(makeJob("job-slot-solo-b", { weight: 1 })).jobId, "job-slot-solo-b");

    // Explicitly unavailable wins over an active state string: an
    // otherwise-fitting node with { state: "active", available: false }
    // (inconsistent/migrated row) is node_unavailable, admits nothing,
    // and cannot be reserved.
    const unavailablePlacement = createPlacement({
      now: clock.now,
      manualCaps: { [`${CLIENT}:${ACCOUNT}`]: 100 },
    });
    unavailablePlacement.setNodes([{
      nodeId: "node-explicitly-unavailable", state: "active", available: false,
      labels: { host: "vps" },
      capabilities: ["read", "write"],
      capacity: { totalWeight: 5, availableWeight: 5 },
      freeCpu: 4, freeRamMb: 4096, freeSlots: 2,
      cliLogin: "runner", cliAccount: ACCOUNT, heartbeatAt: NOW,
    }]);
    const unavailableEval = unavailablePlacement.capacity(CLIENT, ACCOUNT, 1, { host: "vps" });
    assert.equal(unavailableEval.status, "no_fit");
    assert.equal(unavailableEval.admissible, false);
    assert.equal(unavailableEval.chosenNodeId, null);
    const unavailableNode = nodeEval(unavailableEval, "node-explicitly-unavailable");
    assert.equal(unavailableNode.eligible, false);
    assert.ok(unavailableNode.reasons.includes("node_unavailable"));
    assert.throws(
      () => unavailablePlacement.reserve(makeJob("job-explicitly-unavailable", { weight: 1 })),
      /placement refused/,
    );
  }
  }

  // Deck-grant phases, consolidated into this case to stay within the
  // frozen three-case budget.
  {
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

    // Terminal completion frees capacity immediately, even though the
    // Deck revoke meets an outage and stays pending for retry.
    const fence = {
      jobId: "job-grant-1", nodeId: "node-grant",
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const completed = await d.complete({ ...fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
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
      assert.equal((await d.getNode({ nodeId: "node-lost" })).freeSlots, 3);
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
  }
});

test("runtime capabilities: incapable node cannot claim, capable node outside the host label stays excluded, admission names the missing capability, heartbeat refresh re-enables", async () => {
  assert.equal(typeof discoverLocalCapabilities, "function", "node discovery shares the launch-setup resolver and feeds registration/heartbeat reports");
  const SENTINEL = "sentinel-meta-key-do-not-publish";
  const installed = new Set(["claude", "codex", "cursor-agent", "muse"]);
  const binaryAvailable = (name) => installed.has(name);
  const capableView = () => discoverLocalCapabilities({
    env: { HOME: "/home/fixture", META_API_KEY: SENTINEL },
    binaryAvailable, fileExists: () => false,
  });
  const incapableView = () => discoverLocalCapabilities({
    env: { HOME: "/home/fixture" },
    binaryAvailable, fileExists: () => false,
  });
  // Anthropic-only view: Claude runs default/Anthropic models, but
  // Ember (Meta) is unavailable. `capableView` above is Meta-only:
  // Ember-capable, but with no Anthropic credential.
  const anthropicView = () => discoverLocalCapabilities({
    env: { HOME: "/home/fixture", ANTHROPIC_API_KEY: "sentinel-anthropic-key-do-not-publish" },
    binaryAvailable, fileExists: () => false,
  });
  assert.equal(anthropicView().clients.claude.provider, "anthropic");
  assert.equal(anthropicView().ember, false);
  assert.equal(capableView().ember, true);
  assert.equal(incapableView().clients.claude.available, false);

  const { dispatcher: d } = makeDispatcher();
  try {
    // host:vps node lacks the Claude auth/Meta capability; the capable
    // node sits outside the job's host:vps label.
    await addNode(d, "node-vps-1", { labels: { host: "vps" }, runtimeCapabilities: incapableView() });
    await addNode(d, "node-mac-1", { labels: { host: "mac" }, runtimeCapabilities: capableView() });

    // Registration reports the sanitized view only — sentinel never lands.
    const listed = await d.listNodes();
    assert.ok(!JSON.stringify(listed).includes(SENTINEL));
    assert.equal(listed.find((n) => n.nodeId === "node-mac-1").runtimeCapabilities.ember, true);
    assert.equal(listed.find((n) => n.nodeId === "node-vps-1").runtimeCapabilities.clients.claude.available, false);

    const emberJob = (id) => {
      const job = makeJob(id, { clientId: "claude", constraints: { labels: { host: "vps" } } });
      job.model = "muse-ember-1.1";
      return job;
    };

    // No eligible live node for host:vps Ember work: submission fails
    // immediately, naming the missing capability (the capable Mac is
    // excluded by the host label, the VPS node lacks client/model).
    await assert.rejects(
      d.submit({ principal: OWNER, job: emberJob("job-ember-1") }),
      (error) => error.code === "missing_capability"
        && /missing capability/.test(error.message)
        && /model:muse-ember-\*/.test(error.message)
        && !error.message.includes(SENTINEL),
    );
    assert.deepEqual(await d.list({ principal: OWNER }), []);

    // Heartbeat refresh: the VPS node gains Ember capability (with a
    // smuggled sentinel field that sanitization must drop).
    const refreshed = await d.heartbeatNode({
      nodeId: "node-vps-1",
      runtimeCapabilities: { ...capableView(), token: SENTINEL, meta: { ...capableView().meta, api_key: SENTINEL } },
    });
    assert.equal(refreshed.runtimeCapabilities.ember, true);
    assert.ok(!JSON.stringify(refreshed).includes(SENTINEL));
    assert.ok(!JSON.stringify(await d.listNodes()).includes(SENTINEL));
    const fleet = await d.fleetSnapshot({ principal: OWNER });
    assert.equal(fleet.nodes.find((n) => n.nodeId === "node-vps-1").runtimeCapabilities.ember, true);
    assert.ok(!JSON.stringify(fleet).includes(SENTINEL));

    const submitted = await d.submit({ principal: OWNER, job: emberJob("job-ember-2") });
    assert.equal(submitted.status, "queued");

    // Capability lost again before claim: placement (checked inside the
    // claim transaction against the current view) refuses the claim,
    // and the capable Mac stays excluded by the host label.
    await d.heartbeatNode({ nodeId: "node-vps-1", runtimeCapabilities: incapableView() });
    const evaluation = await d.capacity({ job: submitted.job });
    const vpsNode = nodeEval(evaluation, "node-vps-1");
    assert.ok(vpsNode.reasons.includes("runtime_capability_missing"));
    assert.ok(vpsNode.missingRuntimeCapabilities.includes("model:muse-ember-*"));
    assert.ok(nodeEval(evaluation, "node-mac-1").reasons.includes("label_mismatch"));
    assert.equal(await d.claimNext({ nodeId: "node-vps-1" }), null);
    assert.equal(await d.claimNext({ nodeId: "node-mac-1" }), null);

    // Capability restored: the label-fitting node claims.
    await d.heartbeatNode({ nodeId: "node-vps-1", runtimeCapabilities: capableView() });
    const claim = await d.claimNext({ nodeId: "node-vps-1" });
    assert.equal(claim?.jobId, "job-ember-2");

    // Model-less Claude work is Anthropic work: a Meta-only node
    // (Ember-capable, no Anthropic credential) must not admit or
    // claim it, even though it offers runtime:claude. The off-label
    // Mac is likewise Meta-only, so no eligible live node remains
    // for host:vps and submission names provider:anthropic.
    await d.heartbeatNode({ nodeId: "node-vps-1", runtimeCapabilities: capableView() });
    const defaultModelJob = (id) => {
      const job = makeJob(id, { clientId: "claude", constraints: { labels: { host: "vps" } } });
      delete job.model;
      return job;
    };
    const defaultEval = await d.capacity({ job: defaultModelJob("job-default-eval") });
    const defaultVps = nodeEval(defaultEval, "node-vps-1");
    assert.ok(defaultVps.reasons.includes("runtime_capability_missing"));
    assert.ok(defaultVps.missingRuntimeCapabilities.includes("provider:anthropic"));
    assert.ok(!defaultVps.missingRuntimeCapabilities.includes("runtime:claude"));
    await assert.rejects(
      d.submit({ principal: OWNER, job: defaultModelJob("job-default-1") }),
      (error) => error.code === "missing_capability"
        && /provider:anthropic/.test(error.message)
        && !error.message.includes(SENTINEL),
    );

    // An Anthropic-capable node runs the default-model job: heartbeat
    // refresh re-enables admission and claim.
    await d.heartbeatNode({ nodeId: "node-vps-1", runtimeCapabilities: anthropicView() });
    const defaultSubmitted = await d.submit({ principal: OWNER, job: defaultModelJob("job-default-2") });
    assert.equal(defaultSubmitted.status, "queued");
    assert.equal((await d.claimNext({ nodeId: "node-vps-1" }))?.jobId, "job-default-2");
  } finally {
    d.close();
  }
});

test("runtime capabilities: legacy claim fails closed when the node has reported no capability view", async () => {
  const client = (available, provider) => ({
    binary: available, auth: available, available,
    provider: available ? provider : null, providers: available ? [provider] : [],
  });
  const metaView = {
    clients: { claude: client(true, "meta"), codex: client(false), cursor: client(false), muse: client(false) },
    meta: { available: true, source: "env", provider: "meta" },
    ember: true,
    token: "sentinel-meta-key-do-not-publish",
  };
  const anthropicView = {
    clients: { claude: client(true, "anthropic"), codex: client(false), cursor: client(false), muse: client(false) },
    meta: { available: false, source: null, provider: null },
    ember: false,
  };
  // Legacy claim path (no placement configured): a migrated node
  // whose stored view is still null (never re-registered/heartbeated
  // since the capability column landed) cannot claim runtime/model
  // work until a heartbeat reports current capability. Registration
  // reports are sanitized (a smuggled credential field never lands).
  const legacy = createJobDispatcher({
    path: ":memory:",
    now: makeClock().now,
    idGenerator: (() => { let n = 0; return () => `legacy-id-${++n}`; })(),
  });
  try {
    await legacy.enrollNode({ nodeId: "legacy-node", capabilities: ["read", "write"] });
    await legacy.enrollNode({ nodeId: "reporting-node", capabilities: ["read", "write"], runtimeCapabilities: metaView });
    const listed = await legacy.listNodes();
    assert.equal(listed.find((n) => n.nodeId === "reporting-node")?.runtimeCapabilities?.ember, true);
    assert.ok(!JSON.stringify(listed).includes("sentinel-meta-key-do-not-publish"));
    const legacyJob = makeJob("job-legacy-claude", { clientId: "claude" });
    delete legacyJob.model;
    await legacy.submit({ principal: OWNER, job: legacyJob });
    assert.equal(listed.find((n) => n.nodeId === "legacy-node").runtimeCapabilities, null);
    assert.equal(await legacy.claimNext({ nodeId: "legacy-node" }), null);
    await legacy.heartbeatNode({ nodeId: "legacy-node", runtimeCapabilities: anthropicView });
    assert.equal((await legacy.claimNext({ nodeId: "legacy-node" }))?.jobId, "job-legacy-claude");
  } finally {
    legacy.close();
  }
});
