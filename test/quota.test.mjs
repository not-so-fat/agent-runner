// Focused checks for centralized runtime quota probes by provider account
// (NOT-1304). Three deterministic cases, doubles and virtual time only,
// no live service calls:
//   (1) concurrent/sequential probes for one account execute once, two
//       machines sharing the account read one allowance, and a cap
//       reported by either machine blocks new grants for both,
//   (2) through the durable dispatcher, the quota registry feeds the
//       fleet snapshot's per-account status (eligibility no longer
//       gates on quota — the Placement engine is gone, NOT-1410), and
//       the account's fake reset returns the status to active,
//   (3) boundary semantics: reset and the 60s freshness window are exact,
//       a stale or failed probe propagates `unknown` distinctly from a
//       capped zero, and diagnostics omit all login/credential data.

import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import {
  QUOTA_FRESH_AFTER_MS,
  createAccountQuotaRegistry,
} from "../src/quota.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";
import { discoverLocalCapabilities } from "../src/adapters.js";

// Compatible node report (see jobs.test.mjs): fixture nodes enrol
// with a capability report and the current runnerVersion.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    OPENAI_API_KEY: "fixture-openai-key",
    CURSOR_API_KEY: "fixture-cursor-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});

const NOW = 1_700_000_000_000;
const CLIENT = "claude";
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
  assert.deepEqual(shared.nodeIds, ["node-vps-1", "node-vps-2"]);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), true);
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
  assert.deepEqual(capped.nodeIds, ["node-vps-1", "node-vps-2"]);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), false);

  // The cap is sticky across machines: the other node's later active
  // reading (rosier usage, before the reset) does not clear node-vps-2's
  // cap — only the reset renews capacity.
  t += 1_000;
  registry.observeNode("node-vps-1", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 2,
  });
  const stillCapped = registry.observation(CLIENT, ACCOUNT);
  assert.equal(stillCapped.status, "capped");
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), false);
  // The provider shape now carries the reset/freshness evidence the
  // fleet snapshot publishes (NOT-1728), not just the status word.
  assert.deepEqual(registry.accountProvider(CLIENT, ACCOUNT), {
    status: "capped", resetAt: NOW + 120_000, probedAt: NOW + 3_000, fresh: true,
  });

  // A fresh active reading after reset allows work regardless of counters.
  t = NOW + 120_000;
  registry.observeNode("node-vps-1", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 9,
  });
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), true);
  assert.equal(registry.accountProvider(CLIENT, ACCOUNT).status, "active");
});

function makeJob(id, { prompt = "quota fixture prompt" } = {}) {
  const g = api.GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: CLIENT,
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: g.workspace.path },
    prompt,
    wakeTarget: g.wakeTarget,
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

// The grant carries the fixture quota account: expansion derives the
// stored account binding from the grant, never from the job.
function grantWithAccount() {
  return { ...clone(api.GOLDEN_VECTORS.deckEditGrant), accountId: ACCOUNT };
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

test("dispatcher: fleet account status follows the quota registry; a cap does not gate claims (no quota step in eligibility)", async () => {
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
  seedDeckKey(d, api.GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    const enrol = async (nodeId) => {
      const token = await d.createEnrolmentToken({ nodeId });
      return d.enrolNodeWithToken({
        enrolmentToken: token.enrolmentToken,
        nodeId,
        ...NODE_SNAPSHOT,
        runnerVersion: PROTOCOL_VERSION,
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      });
    };
    const node1 = await enrol("node-vps-1");
    const node2 = await enrol("node-vps-2");

    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-1", { weight: 2 }) });
    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential: node1.credential });
    assert.equal(claimed.status, "running");
    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-2", { weight: 1 }) });
    // Least-busy assignment: node-vps-1 is running one job and
    // node-vps-2 none, so the second job goes to node-vps-2.
    const claimedFinalUnit = await d.claimNext({ nodeId: "node-vps-2", credential: node2.credential });
    assert.equal(claimedFinalUnit.jobId, "job-quota-2");

    // The second machine observes the account capped (fake reset 30s
    // out). Eligibility has no quota step, so claims are NOT gated by
    // the cap any more; the registry still reports the account capped
    // to the fleet snapshot and to capacity reads, and running work is
    // untouched either way.
    t += 1_000;
    registry.observeNode("node-vps-2", {
      clientId: CLIENT, accountId: ACCOUNT, status: "capped",
      capWeight: 10, usedWeight: 10, resetAt: NOW + 30_000, cliLogin: LOGIN_SENTINEL,
    });
    assert.equal(registry.canGrant(CLIENT, ACCOUNT), false);
    const evaluation = await d.capacity({ clientId: CLIENT, accountId: ACCOUNT });
    assert.equal(evaluation.account.status, "capped");
    assert.equal(evaluation.status, "ok", "eligible nodes exist; quota does not gate eligibility");
    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-3", { weight: 1 }) });
    // Both nodes run one job; the tie goes to the lowest node ID.
    const claimedWhileCapped = await d.claimNext({ nodeId: "node-vps-1", credential: node1.credential });
    assert.equal(claimedWhileCapped.jobId, "job-quota-3");
    assert.equal(claimedWhileCapped.status, "running");

    let snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(snapshot.runningJobs.map((j) => j.jobId), ["job-quota-1", "job-quota-2", "job-quota-3"]);
    // Fleet quota counts the shared account once, capped as reported.
    assert.deepEqual(snapshot.accounts, [{
      clientId: CLIENT, accountId: ACCOUNT, status: "capped",
      resetAt: NOW + 30_000, probedAt: NOW + 1_000, fresh: true, evidence: "quota",
      runningJobCount: 3, queuedJobCount: 0,
    }]);
    assertNoSecrets(snapshot.accounts, "fleet accounts");

    // At the fake reset the reported status returns to active without
    // any new probe.
    t = NOW + 30_000;
    assert.equal(registry.observation(CLIENT, ACCOUNT).status, "active");
    assert.equal(calls, 1);
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active");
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
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), false);

  // Reset boundary: capped one millisecond before, fresh capacity at it.
  t = NOW + 30_000 - 1;
  assert.equal(registry.observation(CLIENT, ACCOUNT).status, "capped");
  t = NOW + 30_000;
  const reset = registry.observation(CLIENT, ACCOUNT);
  assert.equal(reset.status, "active");
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), true);

  // Freshness boundary: the probe at NOW is stale at exactly +60s and
  // propagates as `unknown` (null remainder), distinctly from capped.
  assert.equal(QUOTA_FRESH_AFTER_MS, 60_000);
  t = NOW + QUOTA_FRESH_AFTER_MS - 1;
  assert.equal(registry.observation(CLIENT, ACCOUNT).fresh, true);
  t = NOW + QUOTA_FRESH_AFTER_MS;
  const stale = registry.observation(CLIENT, ACCOUNT);
  assert.equal(stale.status, "unknown");
  assert.equal(stale.fresh, false);
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), true);
  assert.deepEqual(registry.accountProvider(CLIENT, ACCOUNT), {
    status: "unknown", resetAt: NOW + 30_000, probedAt: NOW, fresh: false,
  });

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
    "accountId", "clientId", "fresh", "nodeIds", "probedAt",
    "resetAt", "status",
  ]);

  // A cap from either machine stands until its own reset: another node's
  // active reading before the reset does not renew capacity; at the
  // reset fresh capacity returns, and the provider shape follows suit.
  registry.observeNode("node-vps-2", {
    clientId: CLIENT, accountId: ACCOUNT, status: "capped",
    capWeight: 10, usedWeight: 10, resetAt: t + 30_000, cliLogin: LOGIN_SENTINEL,
  });
  t += 1_000;
  registry.observeNode("node-vps-1", {
    clientId: CLIENT, accountId: ACCOUNT, status: "active",
    capWeight: 10, usedWeight: 1, cliLogin: LOGIN_SENTINEL,
  });
  assert.equal(registry.observation(CLIENT, ACCOUNT).status, "capped");
  assert.equal(registry.canGrant(CLIENT, ACCOUNT), false);
  assert.equal(registry.accountProvider(CLIENT, ACCOUNT).status, "capped");
  t += 29_000;
  const renewed = registry.observation(CLIENT, ACCOUNT);
  assert.equal(renewed.status, "active");
  assert.equal(registry.accountProvider(CLIENT, ACCOUNT).status, "active");
  assertNoSecrets(registry.diagnostics(), "diagnostics");

  // A failed probe before the cap's reset propagates `unknown`,
  // distinctly from a capped zero: sticky-cap merging must not swallow
  // the failure into a fresh capped reading.
  {
    let t2 = NOW;
    let fail2 = false;
    let calls2 = 0;
    const registry2 = createAccountQuotaRegistry({
      now: () => t2,
      probe: async () => {
        calls2 += 1;
        if (fail2) throw new Error("provider outage");
        return { status: "capped", capWeight: 10, usedWeight: 10, resetAt: NOW + 120_000 };
      },
    });
    const capped2 = await registry2.refresh(CLIENT, ACCOUNT);
    assert.equal(capped2.status, "capped");
    t2 = NOW + QUOTA_FRESH_AFTER_MS;
    assert.equal(registry2.observation(CLIENT, ACCOUNT).status, "unknown");
    fail2 = true;
    const failed2 = await registry2.refresh(CLIENT, ACCOUNT);
    assert.equal(failed2.status, "unknown");
    assert.equal(failed2.fresh, true);
    assert.equal(registry2.canGrant(CLIENT, ACCOUNT), true);
    assert.equal(registry2.accountProvider(CLIENT, ACCOUNT).status, "unknown");
    assert.equal(calls2, 2);
  }

  // An explicit unknown reading with exhausted counters stays unknown:
  // exhaustion-derived capping applies only to active readings, so
  // { status: "unknown", capWeight: 10, usedWeight: 10 } propagates
  // fail-closed (null remainder) distinctly from a capped zero — and
  // does not become capped, or active at its resetAt either.
  {
    let t3 = NOW;
    const registry3 = createAccountQuotaRegistry({ now: () => t3 });
    registry3.observeNode("node-vps-3", {
      clientId: CLIENT, accountId: ACCOUNT, status: "unknown",
      capWeight: 10, usedWeight: 10, resetAt: NOW + 30_000, cliLogin: LOGIN_SENTINEL,
    });
    const unknownExhausted = registry3.observation(CLIENT, ACCOUNT);
    assert.equal(unknownExhausted.status, "unknown");
    assert.equal(unknownExhausted.fresh, true);
    assert.equal(registry3.canGrant(CLIENT, ACCOUNT, 1), true);
    assert.equal(registry3.accountProvider(CLIENT, ACCOUNT).status, "unknown");
    t3 = NOW + 30_000;
    assert.equal(registry3.observation(CLIENT, ACCOUNT).status, "unknown");
    assertNoSecrets(registry3.diagnostics(), "diagnostics");
  }
});

test("fleet accounts: missing evidence is explicitly unknown, capability evidence fills it, quota refresh recovers with reset time", async () => {
  let t = NOW;
  let n = 0;
  // Probe double: capped (with reset) until the test flips it active.
  let probeReading = { status: "capped", resetAt: NOW + 30_000, token: TOKEN_SENTINEL };
  const registry = createAccountQuotaRegistry({
    now: () => t,
    probe: async () => probeReading,
  });
  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
    quotaRegistry: registry,
  });
  seedDeckKey(d, api.GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-evidence-1") });

    // No registry entry and no node evidence yet: explicitly unknown.
    let snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(snapshot.accounts, [{
      clientId: CLIENT, accountId: ACCOUNT, status: "unknown",
      resetAt: null, probedAt: null, fresh: false, evidence: "unknown",
      runningJobCount: 0, queuedJobCount: 1,
    }]);

    // A valid login with confirmed availability (node capability
    // report: claude signed in) no longer reads unknown.
    await d.enrollNode({
      nodeId: "node-vps-1",
      ...NODE_SNAPSHOT,
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active", "capability evidence confirms availability");
    assert.equal(snapshot.accounts[0].evidence, "capability");

    // Quota evidence outranks capability evidence and carries its reset.
    await registry.refresh(CLIENT, ACCOUNT);
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "capped");
    assert.equal(snapshot.accounts[0].resetAt, NOW + 30_000);
    assert.equal(snapshot.accounts[0].evidence, "quota");
    assert.equal(snapshot.accounts[0].fresh, true);
    assertNoSecrets(snapshot.accounts, "fleet accounts");

    // Recovery on refresh: past the freshness window, a fresh active
    // probe replaces the capped reading.
    probeReading = { status: "active", resetAt: null };
    t = NOW + QUOTA_FRESH_AFTER_MS + 1_000;
    await registry.refresh(CLIENT, ACCOUNT);
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active");
    assert.equal(snapshot.accounts[0].evidence, "quota");
    assert.equal(snapshot.accounts[0].resetAt, null);
    assert.equal(snapshot.accounts[0].fresh, true);
  } finally {
    d.close?.();
  }
});

test("fleet accounts: capability evidence from offline or stale nodes reads unknown, recovery heartbeat restores active", async () => {
  let t = NOW;
  let n = 0;
  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  seedDeckKey(d, api.GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-live-evidence-1") });
    await d.enrollNode({
      nodeId: "node-live-1",
      ...NODE_SNAPSHOT,
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });

    // A live node's signed-in report confirms availability.
    let snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active", "live capability evidence confirms availability");
    assert.equal(snapshot.accounts[0].evidence, "capability");

    // The node goes offline: its old report must not keep the account
    // reading active — the evidence is explicitly unknown again.
    await d.setNodeAvailable("node-live-1", false);
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(
      {
        status: snapshot.accounts[0].status,
        evidence: snapshot.accounts[0].evidence,
        fresh: snapshot.accounts[0].fresh,
      },
      { status: "unknown", evidence: "unknown", fresh: false },
      "offline node's capability report implies nothing",
    );

    // A recovery heartbeat (fresh heartbeat, node back) restores it.
    await d.heartbeatNode({ nodeId: "node-live-1", runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active", "recovery heartbeat restores capability evidence");
    assert.equal(snapshot.accounts[0].evidence, "capability");

    // Silence past the staleness window: stale evidence is unknown,
    // and only a fresh heartbeat brings the account back.
    t += 181_000;
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "unknown", "stale node's capability report implies nothing");
    assert.equal(snapshot.accounts[0].evidence, "unknown");
    await d.heartbeatNode({ nodeId: "node-live-1", runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.equal(snapshot.accounts[0].status, "active", "fresh heartbeat after staleness restores evidence");
  } finally {
    d.close?.();
  }
});

test("fleet accounts: capability evidence is attributed per account, not broadcast to every account of a runtime", async () => {
  let t = NOW;
  let n = 0;
  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  seedDeckKey(d, api.GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    await d.submit({ principal: OWNER_A, grant: grantWithAccount(), job: makeJob("job-quota-attr-1") });
    await d.submit({
      principal: OWNER_A,
      grant: { ...clone(api.GOLDEN_VECTORS.deckEditGrant), accountId: "acct-other" },
      job: makeJob("job-quota-attr-2"),
    });
    // The node's report names ACCOUNT as its login (cliAccount in
    // NODE_SNAPSHOT): only that pair may read active from capability
    // evidence; the other account has no evidence of its own.
    await d.enrollNode({
      nodeId: "node-attr-1",
      ...NODE_SNAPSHOT,
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    const byAccount = Object.fromEntries(snapshot.accounts.map((a) => [a.accountId, a]));
    assert.equal(byAccount[ACCOUNT].status, "active", "the node's own account reads active");
    assert.equal(byAccount[ACCOUNT].evidence, "capability");
    assert.equal(byAccount["acct-other"].status, "unknown", "a different account is not marked active by another login's report");
    assert.equal(byAccount["acct-other"].evidence, "unknown");
  } finally {
    d.close?.();
  }
});
