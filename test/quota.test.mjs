// Focused checks for centralized runtime quota probes by provider account
// (NOT-1304). Three deterministic cases, doubles and virtual time only,
// no live service calls:
//   (1) concurrent/sequential probes for one account execute once, two
//       machines sharing the account read one allowance, and a cap
//       reported by either machine blocks new grants for both,
//   (2) through the durable dispatcher, a cap blocks new claims on both
//       nodes without terminating the running job, and the account's
//       fake reset permits fresh capacity again,
//   (3) boundary semantics: reset and the 60s freshness window are exact,
//       a stale or failed probe propagates `unknown` distinctly from a
//       capped zero, and diagnostics omit all login/credential data.

import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
import { createJobDispatcher } from "../src/jobs.js";
import {
  QUOTA_FRESH_AFTER_MS,
  createAccountQuotaRegistry,
} from "../src/quota.js";
import { evaluatePlacement } from "../src/placement.js";

const NOW = 1_700_000_000_000;
const CLIENT = "client-deck-1";
const ACCOUNT = "acct-deck-1";
const OWNER_A = { ownerId: "owner-a", sessionId: "s1" };
const LOGIN_SENTINEL = "login-secret-sentinel";
const TOKEN_SENTINEL = "token-secret-sentinel";

const clone = (value) => structuredClone(value);

function assertNoSecrets(value, label) {
  const text = JSON.stringify(value);
  assert.ok(!text.includes(LOGIN_SENTINEL), `${label} leaked login data: ${text}`);
  assert.ok(!text.includes(TOKEN_SENTINEL), `${label} leaked token data: ${text}`);
  assert.ok(!/cliLogin|credential|password|secret/i.test(text), `${label} carried a login field: ${text}`);
}

test("probes dedupe per account and two machines share one allowance; a cap on either blocks both", async () => {
  let t = NOW;
  let calls = 0;
  const registry = createAccountQuotaRegistry({
    now: () => t,
    probe: async () => {
      calls += 1;
      return {
        status: "active",
        capWeight: 10,
        usedWeight: 2,
        resetAt: NOW + 120_000,
        cliLogin: LOGIN_SENTINEL,
        token: TOKEN_SENTINEL,
      };
    },
  });

  // Concurrent refreshes share one in-flight probe; a sequential refresh
  // inside the freshness window reuses it instead of probing again.
  const [first, second, third] = await Promise.all([
    registry.refresh(CLIENT, ACCOUNT),
    registry.refresh(CLIENT, ACCOUNT),
    registry.refresh(CLIENT, ACCOUNT),
  ]);
  assert.equal(calls, 1);
  for (const view of [first, second, third]) {
    assert.equal(view.status, "active");
    assert.equal(view.capWeight, 10);
    assert.equal(view.usedWeight, 2);
    assert.equal(view.remainingWeight, 8);
    assert.equal(view.fresh, true);
  }
  await registry.refresh(CLIENT, ACCOUNT);
  assert.equal(calls, 1);
  // A different account is a different allowance and probes separately.
  await registry.refresh(CLIENT, "acct-other");
  assert.equal(calls, 2);

  // Both machines report the same shared account: one allowance, usage
  // counted once (max, never the per-node sum), never per-machine caps.
  registry.observeNode("node-vps-1", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 2, cliLogin: LOGIN_SENTINEL,
  });
  t += 1_000;
  registry.observeNode("node-vps-2", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 2, cliLogin: LOGIN_SENTINEL,
  });
  const shared = registry.observation(CLIENT, ACCOUNT);
  assert.equal(shared.status, "active");
  assert.equal(shared.remainingWeight, 8);
  assert.deepEqual(shared.nodeIds, ["node-vps-1", "node-vps-2"]);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 8), true);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 9), false);
  const diag = registry.diagnostics();
  assert.equal(diag.accounts.filter((a) => a.accountId === ACCOUNT).length, 1);
  assertNoSecrets(diag, "diagnostics");
  assertNoSecrets(shared, "observation");

  // A cap seen on either machine is the one account's cap: new grants are
  // blocked account-wide, while the recorded usage (running work) stands.
  t += 1_000;
  registry.observeNode("node-vps-2", {
    clientId: CLIENT, accountId: ACCOUNT, status: "capped",
    capWeight: 10, usedWeight: 10, resetAt: NOW + 120_000,
  });
  const capped = registry.observation(CLIENT, ACCOUNT);
  assert.equal(capped.status, "capped");
  assert.equal(capped.remainingWeight, 0);
  assert.equal(capped.usedWeight, 10);
  assert.deepEqual(capped.nodeIds, ["node-vps-1", "node-vps-2"]);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 1), false);
  assert.deepEqual(registry.accountProvider(CLIENT, ACCOUNT), { status: "capped", capWeight: 0 });
});

function makeJob(id, { prompt = "quota fixture prompt", weight = 1 } = {}) {
  const job = clone(api.GOLDEN_VECTORS.deckEditJob);
  job.id = id;
  job.idempotencyKey = `idem-${id}`;
  job.owner = { kind: "deck", id: "owner-a" };
  job.prompt = prompt;
  job.clientId = CLIENT;
  job.accountId = ACCOUNT;
  job.weight = weight;
  job.constraints = { capabilities: ["read", "write"] };
  job.createdAt = NOW;
  return job;
}

const NODE_SNAPSHOT = {
  capabilities: ["read", "write"],
  labels: { host: "vps", pool: "local-vps" },
  kind: "local-vps",
  os: "linux/x64",
  freeCpu: 4,
  freeRamMb: 4096,
  freeSlots: 3,
  load: 0.2,
  cliLogin: "runner",
  cliAccount: ACCOUNT,
};

test("dispatcher: a cap blocks new claims on both nodes without terminating running work; reset admits fresh work", async () => {
  let t = NOW;
  let n = 0;
  let calls = 0;
  const registry = createAccountQuotaRegistry({
    now: () => t,
    probe: async () => {
      calls += 1;
      return { status: "active", capWeight: 10, usedWeight: 0, token: TOKEN_SENTINEL };
    },
  });
  await registry.refresh(CLIENT, ACCOUNT);
  assert.equal(calls, 1);

  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
    quotaRegistry: registry,
  });
  try {
    const enrol = async (nodeId) => {
      const token = await d.createEnrolmentToken({ nodeId });
      return d.enrolNodeWithToken({
        enrolmentToken: token.enrolmentToken,
        nodeId,
        capacity: { totalWeight: 10, availableWeight: 10 },
        ...NODE_SNAPSHOT,
      });
    };
    const node1 = await enrol("node-vps-1");
    const node2 = await enrol("node-vps-2");

    await d.submit({ principal: OWNER_A, job: makeJob("job-quota-1", { weight: 2 }) });
    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential: node1.credential });
    assert.equal(claimed.status, "running");
    await d.submit({ principal: OWNER_A, job: makeJob("job-quota-2", { weight: 1 }) });

    // The second machine observes the account capped (with a fake reset
    // 30s out). New claims stop on BOTH nodes; the running job keeps
    // running — a cap gates grants, it never terminates current work.
    t += 1_000;
    registry.observeNode("node-vps-2", {
      clientId: CLIENT, accountId: ACCOUNT, status: "capped",
      capWeight: 10, usedWeight: 10, resetAt: NOW + 30_000, cliLogin: LOGIN_SENTINEL,
    });
    assert.equal(registry.canGrant(CLIENT, ACCOUNT, 1), false);
    const evaluation = await d.capacity({ clientId: CLIENT, accountId: ACCOUNT, weight: 1 });
    assert.equal(evaluation.status, "capped");
    assert.equal(evaluation.availableWeight, 0);
    assert.equal(await d.claimNext({ nodeId: "node-vps-1", credential: node1.credential }), null);
    assert.equal(await d.claimNext({ nodeId: "node-vps-2", credential: node2.credential }), null);
    let snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(snapshot.runningJobs.map((j) => j.jobId), ["job-quota-1"]);
    assert.deepEqual(snapshot.queuedJobs.map((j) => j.jobId), ["job-quota-2"]);
    // Fleet quota counts the shared account once, capped at a known
    // zero through placement (running usage 2 retained, not summed).
    assert.deepEqual(snapshot.accounts, [{
      clientId: CLIENT, accountId: ACCOUNT, status: "capped",
      capWeight: 0, usedWeight: 2, remainingWeight: 0,
      runningJobCount: 1, queuedJobCount: 1,
    }]);
    assertNoSecrets(snapshot.accounts, "fleet accounts");

    // At the fake reset the allowance is fresh again without any new
    // probe: the queued job claims normally on either node.
    t = NOW + 30_000;
    const afterReset = registry.observation(CLIENT, ACCOUNT);
    assert.equal(afterReset.status, "active");
    assert.equal(afterReset.usedWeight, 0);
    assert.equal(afterReset.remainingWeight, 10);
    assert.equal(calls, 1);
    const claimed2 = await d.claimNext({ nodeId: "node-vps-2", credential: node2.credential });
    assert.equal(claimed2.status, "running");
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(snapshot.runningJobs.map((j) => j.jobId).sort(), ["job-quota-1", "job-quota-2"]);
    assertNoSecrets(registry.diagnostics(), "diagnostics");
  } finally {
    d.close?.();
  }
});

test("boundaries: reset instant, 60s freshness to unknown, failed probe unknown, diagnostics omit login data", async () => {
  let t = NOW;
  let calls = 0;
  let fail = false;
  const registry = createAccountQuotaRegistry({
    now: () => t,
    probe: async () => {
      calls += 1;
      if (fail) throw new Error("provider outage");
      return {
        status: "capped",
        capWeight: 10,
        usedWeight: 10,
        resetAt: NOW + 30_000,
        cliLogin: LOGIN_SENTINEL,
        token: TOKEN_SENTINEL,
      };
    },
  });

  const capped = await registry.refresh(CLIENT, ACCOUNT);
  assert.equal(capped.status, "capped");
  assert.equal(capped.remainingWeight, 0);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 1), false);
  assert.deepEqual(registry.accountProvider(CLIENT, ACCOUNT), { status: "capped", capWeight: 0 });
  const cappedEval = evaluatePlacement(
    { clientId: CLIENT, accountId: ACCOUNT, weight: 1, nodes: [] },
    { accountProvider: (c, a) => registry.accountProvider(c, a) },
  );
  assert.equal(cappedEval.status, "capped");
  assert.equal(cappedEval.availableWeight, 0);

  // Reset boundary: capped one millisecond before, fresh capacity at it.
  t = NOW + 30_000 - 1;
  assert.equal(registry.observation(CLIENT, ACCOUNT).status, "capped");
  t = NOW + 30_000;
  const reset = registry.observation(CLIENT, ACCOUNT);
  assert.equal(reset.status, "active");
  assert.equal(reset.usedWeight, 0);
  assert.equal(reset.remainingWeight, 10);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 10), true);

  // Freshness boundary: the probe at NOW is stale at exactly +60s and
  // propagates as `unknown` (null remainder), distinctly from capped.
  assert.equal(QUOTA_FRESH_AFTER_MS, 60_000);
  t = NOW + QUOTA_FRESH_AFTER_MS - 1;
  assert.equal(registry.observation(CLIENT, ACCOUNT).fresh, true);
  t = NOW + QUOTA_FRESH_AFTER_MS;
  const stale = registry.observation(CLIENT, ACCOUNT);
  assert.equal(stale.status, "unknown");
  assert.equal(stale.fresh, false);
  assert.equal(stale.remainingWeight, null);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT, 1), false);
  assert.deepEqual(registry.accountProvider(CLIENT, ACCOUNT), { status: "unknown", capWeight: null });
  const unknownEval = evaluatePlacement(
    { clientId: CLIENT, accountId: ACCOUNT, weight: 1, nodes: [] },
    { accountProvider: (c, a) => registry.accountProvider(c, a) },
  );
  assert.equal(unknownEval.status, "unknown");
  assert.equal(unknownEval.availableWeight, null);

  // A failed probe propagates unknown without throwing, and the failure
  // itself is cached for the freshness window (no probe hammering).
  fail = true;
  const failed = await registry.refresh(CLIENT, ACCOUNT);
  assert.equal(failed.status, "unknown");
  assert.equal(calls, 2);
  await registry.refresh(CLIENT, ACCOUNT);
  assert.equal(calls, 2);

  // Node observations carrying login data are projected to the allowlist:
  // diagnostics show ids/counts only, never the login or token.
  registry.observeNode("node-vps-9", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 1, cliLogin: LOGIN_SENTINEL, token: TOKEN_SENTINEL,
  });
  const diag = registry.diagnostics();
  assertNoSecrets(diag, "diagnostics");
  assertNoSecrets(registry.observation(CLIENT, ACCOUNT), "observation");
  const projected = diag.accounts.find((a) => a.accountId === ACCOUNT);
  assert.ok(projected.nodeIds.includes("node-vps-9"));
  assert.deepEqual(Object.keys(projected).sort(), [
    "accountId", "capWeight", "clientId", "fresh", "nodeIds", "probedAt",
    "remainingWeight", "resetAt", "status", "usedWeight",
  ]);
});
