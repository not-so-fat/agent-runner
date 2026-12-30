// NOT-1636 regression: dispatcher placement must survive HTTP + client
// status/list, and authenticated job.capacity must reach
// dispatcher.capacity with per-node eligibility (grant-scoped).
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createHttpNodeDispatcher, createHttpTransport } from "../src/http.js";
import { createSubmitClient, OwnerAuthError } from "../src/client.js";
import { SUBMIT_TYPES } from "../src/client.js";
import { startDispatcherService } from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

const LEADER_DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const OUTSIDE_DECK = "11111111-2222-4333-8444-555555555555";

const CLAUDE_ANTHROPIC_CAPABILITIES = {
  clients: {
    claude: { binary: true, auth: true, available: true, provider: "anthropic", providers: ["anthropic"] },
    codex: { binary: false, auth: false, available: false, provider: null, providers: [] },
    cursor: { binary: false, auth: false, available: false, provider: null, providers: [] },
    muse: { binary: false, auth: false, available: false, provider: null, providers: [] },
  },
  meta: { available: false, source: null, provider: null },
  ember: false,
};

function makeJob(id, placement) {
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    prompt: "Say done.",
    mode: "edit",
    deckId: LEADER_DECK,
    workspace: { path: "/nonexistent" },
    wakeTarget: id,
    ...(placement ? { placement } : {}),
    ...(placement?.host !== undefined && placement.host !== "vps"
      ? { outboxReturn: { destination: "briefs" } }
      : {}),
  };
}

async function setup(t) {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-placement-"));
  const stateDir = join(root, "state");
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {} });
  t.after(async () => { await service.close(); rmSync(root, { recursive: true, force: true }); });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
  seedDeckKey(service.dispatcher, LEADER_DECK);
  const principal = { ownerId: "leader:personal" };
  const adminToken = readFileSync(join(stateDir, "admin-token"), "utf8").trim();
  const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
  const proxy = createHttpNodeDispatcher({ endpoint });
  const enrol = async (nodeId, labels, os) => {
    const token = await adminProxy.createEnrolmentToken({ nodeId });
    // A production dispatcher is headroom-configured (NOT-1728), so an
    // enrolled node must report a fresh runner.fleet.headroom.v1 sample
    // or required-sample admission refuses its claims. Report a healthy
    // sample at enrolment like a real updated node does.
    const headroom = {
      contract: "runner.fleet.headroom.v1",
      observedAt: Date.now(),
      load1: 0.8,
      cpuCount: 4,
      availableMemoryMiB: 4096,
      swapUsedMiB: 0,
      runningJobIds: [],
      accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
    };
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId,
      capabilities: ["read", "write"],
      runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      labels,
      os,
      headroom,
    });
    return enrolled.credential;
  };
  const vpsCredential = await enrol("vps-node", { host: "vps" }, "linux/x64");
  const macCredential = await enrol("mac-node", { host: "mac" }, "darwin/arm64");

  const client = createSubmitClient({
    transport: createHttpTransport({ endpoint }),
    ownerId: "leader:personal",
    grantId: issued.grantId,
    authReference: issued.reference,
  });
  t.after(() => client.close());

  const auth = { ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference };
  const rawRpc = async (type, payload) => {
    const res = await fetch(`http://${endpoint}/v1/rpc`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ type, payload }),
    });
    return { httpStatus: res.status, body: await res.json() };
  };

  // Simultaneous VPS + Mac jobs, claimed by their matching nodes, plus a
  // third Mac job left queued/unassigned.
  const macJob = makeJob("place-mac-1", { host: "mac", remote: true });
  const vpsJob = makeJob("place-vps-1", { host: "vps" });
  const queuedJob = makeJob("place-mac-queued-1", { host: "mac", remote: true });
  await service.dispatcher.submit({ principal, job: macJob });
  await service.dispatcher.submit({ principal, job: vpsJob });
  await service.dispatcher.submit({ principal, job: queuedJob });
  assert.equal((await proxy.claimNext({ nodeId: "mac-node", credential: macCredential })).jobId, "place-mac-1");
  assert.equal((await proxy.claimNext({ nodeId: "vps-node", credential: vpsCredential })).jobId, "place-vps-1");

  return { root, service, endpoint, issued, principal, client, auth, rawRpc, macJob, vpsJob, queuedJob, vpsCredential, macCredential };
}

const EXPECTED = [
  ["place-mac-1", "mac-node"],
  ["place-vps-1", "vps-node"],
  ["place-mac-queued-1", null],
];

test("status and list expose dispatcher currentNodeId over HTTP and the public client; queued has no invented node", async (t) => {
  const s = await setup(t);

  // Ground truth at the dispatcher (jobs.current_node_id via #record).
  for (const [jobId, nodeId] of EXPECTED) {
    const rec = await s.service.dispatcher.status({ principal: s.principal, jobId });
    assert.equal(rec.currentNodeId, nodeId, `dispatcher ground truth ${jobId}`);
  }

  // Raw HTTP layer.
  for (const [jobId, nodeId] of EXPECTED) {
    const res = await s.rawRpc(SUBMIT_TYPES.STATUS, { jobId, auth: s.auth });
    assert.equal(res.body.payload.error, undefined, JSON.stringify(res.body));
    assert.equal(res.body.payload.status.currentNodeId, nodeId, `HTTP status ${jobId}: ${JSON.stringify(res.body.payload.status)}`);
  }
  const listRes = await s.rawRpc(SUBMIT_TYPES.LIST, { auth: s.auth });
  assert.equal(listRes.body.payload.error, undefined);
  const httpList = new Map(listRes.body.payload.jobs.map((j) => [j.jobId, j.currentNodeId]));
  for (const [jobId, nodeId] of EXPECTED) {
    assert.equal(httpList.get(jobId), nodeId, `HTTP list ${jobId}: ${JSON.stringify(listRes.body.payload.jobs)}`);
  }

  // Public client layer.
  for (const [jobId, nodeId] of EXPECTED) {
    const st = await s.client.status(jobId);
    assert.equal(st.currentNodeId, nodeId, `client status ${jobId}: ${JSON.stringify(st)}`);
  }
  const clientList = new Map((await s.client.list()).map((j) => [j.jobId, j.currentNodeId]));
  for (const [jobId, nodeId] of EXPECTED) {
    assert.equal(clientList.get(jobId), nodeId, `client list ${jobId}`);
  }
});

test("valid grant: job.capacity reaches dispatcher.capacity with eligible/ineligible nodes and no out-of-scope leakage", async (t) => {
  const s = await setup(t);

  const macCapacityJob = { clientId: "claude", mode: "edit", deckId: LEADER_DECK, placement: { host: "mac", remote: true } };
  const direct = await s.service.dispatcher.capacity({ job: macCapacityJob });
  const directByNode = new Map(direct.nodes.map((n) => [n.nodeId, n]));

  // Raw HTTP with the full auth + a smuggled prompt/owner fields that must
  // not be echoed or used as scope.
  const res = await s.rawRpc(SUBMIT_TYPES.CAPACITY, {
    auth: s.auth,
    job: { ...macCapacityJob, prompt: "SECRET-PROMPT-SHOULD-NOT-ECHO", ownerId: "leader:other", wakeTarget: "secret-wake" },
  });
  assert.equal(res.body.payload.error, undefined, JSON.stringify(res.body));
  assert.notEqual(res.body.payload.error?.code, "unsupported_type");
  const httpNodes = res.body.payload.nodes;
  assert.ok(Array.isArray(httpNodes) && httpNodes.length >= 2, JSON.stringify(res.body.payload));
  for (const n of httpNodes) {
    const d = directByNode.get(n.nodeId);
    assert.ok(d, `unexpected node ${n.nodeId}`);
    assert.equal(n.eligible, d.eligible, `HTTP eligibility ${n.nodeId}`);
    if (!d.eligible) assert.equal(n.reason, d.reason, `HTTP reason ${n.nodeId}`);
  }
  assert.equal(httpNodes.find((n) => n.nodeId === "mac-node").eligible, true);
  assert.equal(httpNodes.find((n) => n.nodeId === "vps-node").eligible, false);
  assert.match(httpNodes.find((n) => n.nodeId === "vps-node").reason, /host mismatch/);
  const httpText = JSON.stringify(res.body);
  assert.equal(httpText.includes("SECRET-PROMPT-SHOULD-NOT-ECHO"), false, "prompt must not echo");
  assert.equal(httpText.includes("secret-wake"), false, "wakeTarget must not echo");
  assert.equal(httpText.includes(s.issued.reference), false, "grant reference must not echo");
  assert.equal(httpText.includes(s.macCredential), false, "node credential must not echo");
  assert.equal(httpText.includes(s.vpsCredential), false, "node credential must not echo");

  // Public client reaches the same verdicts.
  const viaClient = await s.client.capacity({ job: macCapacityJob });
  assert.equal(viaClient.nodes.find((n) => n.nodeId === "mac-node").eligible, true);
  assert.equal(viaClient.nodes.find((n) => n.nodeId === "vps-node").eligible, false);

  // Reverse placement flips eligibility, matching the dispatcher.
  const vpsJobQuery = { clientId: "claude", mode: "edit", deckId: LEADER_DECK, placement: { host: "vps" } };
  const viaClientVps = await s.client.capacity({ job: vpsJobQuery });
  assert.equal(viaClientVps.nodes.find((n) => n.nodeId === "vps-node").eligible, true);
  assert.equal(viaClientVps.nodes.find((n) => n.nodeId === "mac-node").eligible, false);

  // A placement.node query reports the pinned node's verdict over HTTP.
  const pinnedQuery = { clientId: "claude", mode: "edit", deckId: LEADER_DECK, placement: { node: "mac-node", remote: true } };
  const viaClientPinned = await s.client.capacity({ job: pinnedQuery });
  assert.equal(viaClientPinned.chosenNodeId, "mac-node", "capacity for a pinned job chooses the pinned node");
  assert.equal(viaClientPinned.nodes.find((n) => n.nodeId === "mac-node").eligible, true);
  assert.equal(viaClientPinned.nodes.find((n) => n.nodeId === "vps-node").eligible, false);

  // No-job capacity (existing operator call) still works under a valid grant.
  const bare = await s.client.capacity();
  assert.ok(bare.nodes.length >= 2);

  // Out-of-scope deck: fail without exposing nodes.
  const outside = await s.rawRpc(SUBMIT_TYPES.CAPACITY, {
    auth: s.auth,
    job: { ...macCapacityJob, deckId: OUTSIDE_DECK },
  });
  assert.equal(outside.body.payload.error?.code, "owner_unauthorized", JSON.stringify(outside.body.payload));
  assert.equal(outside.body.payload.nodes, undefined, "no nodes may leak for out-of-scope deck");
});

test("missing/unauthorized grants fail without placements or capacity; dispatcher failure errors cleanly and a valid retry succeeds", async (t) => {
  const s = await setup(t);

  // Missing auth over raw HTTP: status, list and capacity all fail closed.
  for (const [type, payload] of [
    [SUBMIT_TYPES.STATUS, { jobId: "place-mac-1" }],
    [SUBMIT_TYPES.LIST, {}],
    [SUBMIT_TYPES.CAPACITY, { job: { clientId: "claude", placement: { host: "mac", remote: true } } }],
  ]) {
    const res = await s.rawRpc(type, payload);
    assert.equal(res.body.payload.error?.code, "owner_unauthorized", `${type}: ${JSON.stringify(res.body.payload)}`);
    assert.equal(JSON.stringify(res.body.payload).includes("currentNodeId"), false, `${type} must not expose placement`);
    assert.equal(JSON.stringify(res.body.payload).includes("mac-node"), false, `${type} must not expose nodes`);
  }

  // Wrong reference through the public client: OwnerAuthError, no data.
  const bad = createSubmitClient({
    transport: createHttpTransport({ endpoint: s.endpoint }),
    ownerId: "leader:personal",
    grantId: s.issued.grantId,
    authReference: "not-the-reference",
  });
  t.after(() => bad.close());
  await assert.rejects(bad.status("place-mac-1"), OwnerAuthError);
  await assert.rejects(bad.list(), OwnerAuthError);
  await assert.rejects(bad.capacity({ job: { clientId: "claude", placement: { host: "mac", remote: true } } }), OwnerAuthError);

  // Dispatcher capacity failure surfaces as an error, never fabricated
  // availability (no nodes payload), and the next valid request succeeds.
  const dispatcher = s.service.dispatcher;
  const original = dispatcher.capacity;
  dispatcher.capacity = async () => { throw new Error("boom-capacity-backend"); };
  try {
    const res = await s.rawRpc(SUBMIT_TYPES.CAPACITY, {
      auth: s.auth,
      job: { clientId: "claude", deckId: LEADER_DECK, placement: { host: "mac", remote: true } },
    });
    assert.ok(res.body.payload.error, JSON.stringify(res.body.payload));
    assert.equal(res.body.payload.nodes, undefined, "failed capacity must not fabricate nodes");
    assert.notEqual(res.body.payload.error.code, "unsupported_type");
  } finally {
    dispatcher.capacity = original;
  }
  const recovered = await s.client.capacity({ job: { clientId: "claude", deckId: LEADER_DECK, placement: { host: "mac", remote: true } } });
  assert.equal(recovered.nodes.find((n) => n.nodeId === "mac-node").eligible, true);
  assert.equal((await s.client.status("place-mac-1")).currentNodeId, "mac-node");
});
