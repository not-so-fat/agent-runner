// Focused checks for fleet snapshots and deduplicated health events
// (NOT-1297). Three deterministic cases, doubles and virtual time only,
// no live service calls:
//   (1) the durable dispatcher's snapshot matches the two-node fixture
//       exactly (healthy + drained nodes, running job, queue reasons,
//       per-account quota counted once) and carries no secret, wake
//       target, grant reference or owner prompt,
//   (2) repeating a failed heartbeat / expiry sweep emits one
//       node_lost event per incident, recovery rearms it, the same
//       holds for login_expired and account_capped, and a cursor
//       reconnect replays exactly the missed transitions,
//   (3) the typed client, MCP reads and `fleet --json` over the fixture
//       transport return the same two-node snapshot and the same
//       deduplicated transitions.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import * as api from "../src/index.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import {
  buildFleetSnapshot,
  encodeFleetCursor,
  parseFleetCursor,
  validateFleetHealthEvent,
  validateFleetSnapshot,
} from "../src/fleet.js";
import { createFleetFixtureSnapshot } from "../src/fixture.js";
import { discoverLocalCapabilities, sanitizeRuntimeCapabilities } from "../src/adapters.js";
import {
  createOsHeadroomSampler,
  parseLinuxHeadroomSample,
  parseMacosHeadroomSample,
  validateHeadroomSample,
} from "../src/headroom.js";
import { createPullNode } from "../src/leases.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";

// Compatible node report (see jobs.test.mjs): the snapshot fixture
// nodes enrol with a capability report and the current runnerVersion,
// so compatibility is the first, unconditional eligibility gate.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    ANTHROPIC_API_KEY: "fleet-anthropic-key",
    OPENAI_API_KEY: "fleet-openai-key",
    CURSOR_API_KEY: "fleet-cursor-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});
const FLEET_REPORT = sanitizeRuntimeCapabilities(ALL_RUNTIME_CAPABILITIES);
const FLEET_CLIENTS = Object.fromEntries(
  Object.entries(FLEET_REPORT.clients).map(([runtime, client]) => [runtime, {
    state: client.state,
    reason: client.reason,
  }]),
);

// Legacy nodes report no v1 headroom sample: the projection says so
// explicitly (units + refusal reason) instead of implying capacity.
function headroomUnknown(runningJobIds) {
  return {
    contract: "runner.fleet.headroom.v1",
    status: "unknown",
    fresh: false,
    stale: false,
    observedAt: null,
    ageMs: null,
    load1: null,
    cpuCount: null,
    loadPerCore: null,
    availableMemoryMiB: null,
    swapUsedMiB: null,
    runningJobIds,
    runningJobCount: runningJobIds.length,
    units: {
      load1: "loadavg-1min",
      cpuCount: "logical-cores",
      loadPerCore: "loadavg-1min per logical core",
      availableMemoryMiB: "MiB",
      swapUsedMiB: "MiB",
      runningJobCount: "jobs",
    },
    limits: { minAvailableMemoryMiB: 512, maxLoadPerCore: 4, maxSwapUsedMiB: 8192 },
    refusalReason: "headroom unknown: no runner.fleet.headroom.v1 sample reported",
    accounts: [],
  };
}

const NOW = 1_700_000_000_000;
const CLIENT = "claude";
const ACCOUNT = "acct-deck-1";
const OWNER_A = { ownerId: "owner-a", sessionId: "s1" };
const OWNER_B = { ownerId: "owner-b", sessionId: "s1" };
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const BIN = join(root, "bin", "agent-runner.js");
const clone = (value) => structuredClone(value);

function harness({ initialStatus = "active" } = {}) {
  let t = NOW;
  let n = 0;
  let accountStatus = initialStatus;
  // Quota now feeds fleet account status through the dispatcher's
  // quotaRegistry option (the Placement engine is gone, NOT-1410).
  const quotaRegistry = {
    accountProvider: () => ({ status: accountStatus }),
    diagnostics: () => ({ accounts: [{ clientId: CLIENT, accountId: ACCOUNT }] }),
  };
  const dispatcher = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
    quotaRegistry,
  });
  seedDeckKey(dispatcher, api.GOLDEN_VECTORS.deckEditJob.deckId);
  return {
    dispatcher,
    tick(ms = 1_000) { t += ms; return t; },
    now: () => t,
    setAccountStatus(status) { accountStatus = status; },
  };
}

function makeJob(id, { prompt = "fixture prompt" } = {}) {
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

async function enrolBoundNode(d, nodeId) {
  const token = await d.createEnrolmentToken({ nodeId });
  return d.enrolNodeWithToken({
    enrolmentToken: token.enrolmentToken,
    nodeId,
    capacity: { totalWeight: 10, availableWeight: 10 },
    ...NODE_SNAPSHOT,
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
}

const isCode = (code) => (error) => error instanceof JobError && error.code === code;

test("dispatcher fleet snapshot matches the two-node fixture, accounts counted once, no secrets or prompts", async () => {
  const { dispatcher: d } = harness();
  try {
    const enrolled = await enrolBoundNode(d, "node-vps-1");
    const credential = enrolled.credential;
    assert.equal(typeof credential, "string");
    await d.enrollNode({
      nodeId: "node-vps-2",
      capacity: { totalWeight: 10, availableWeight: 10 },
      ...NODE_SNAPSHOT,
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      freeCpu: 2,
      load: 0.1,
    });
    await d.drainNode({ nodeId: "node-vps-2" });

    await d.submit({
      principal: OWNER_A,
      grant: grantWithAccount(),
      job: makeJob("job-fleet-1", { prompt: "RUNNING-PROMPT-SENTINEL", weight: 2 }),
      wakeTarget: "wake-secret-fleet-1",
    });
    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential });
    assert.equal(claimed.status, "running");
    await d.submit({
      principal: OWNER_A,
      grant: grantWithAccount(),
      job: makeJob("job-fleet-2", { prompt: "QUEUED-PROMPT-SENTINEL", weight: 3 }),
    });
    await d.submit({
      principal: OWNER_B,
      grant: grantWithAccount(),
      job: makeJob("job-fleet-3", { prompt: "OTHER-OWNER-PROMPT-SENTINEL", weight: 1 }),
    });

    const snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(validateFleetSnapshot(snapshot), { ok: true, errors: [] });
    assert.deepEqual(snapshot, {
      contractVersion: "1.0.0",
      ts: NOW,
      nodes: [
        {
          nodeId: "node-vps-1",
          health: "healthy",
          state: "active",
          draining: false,
          stale: false,
          kind: "local-vps",
          host: "vps",
          online: true,
          runnerVersion: PROTOCOL_VERSION,
          compatible: true,
          compatibility: "compatible",
          labels: { host: "vps", pool: "local-vps" },
          capabilities: ["read", "write"],
          os: "linux/x64",
          freeCpu: 4,
          freeRamMb: 4096,
          freeSlots: 3,
          load: 0.2,
          cliLogin: "runner",
          cliAccount: ACCOUNT,
          cliSignedIn: true,
          enrolledAt: NOW,
          heartbeatAt: NOW,
          runningJobIds: ["job-fleet-1"],
          headroom: headroomUnknown(["job-fleet-1"]),
          runtimeCapabilities: FLEET_REPORT,
          profile: null,
          nodeReport: { ...FLEET_REPORT.nodeReport, nodeId: "node-vps-1" },
          versions: FLEET_REPORT.versions,
          container: FLEET_REPORT.container,
          clients: FLEET_CLIENTS,
          modelConstraints: [{
            constraint: "ember", model: "muse-ember-*", met: false,
            reason: "ember models need the Meta API key on this node (meta: no)",
          }],
        },
        {
          nodeId: "node-vps-2",
          health: "drained",
          state: "draining",
          draining: true,
          stale: false,
          kind: "local-vps",
          host: "vps",
          online: true,
          runnerVersion: PROTOCOL_VERSION,
          compatible: true,
          compatibility: "compatible",
          labels: { host: "vps", pool: "local-vps" },
          capabilities: ["read", "write"],
          os: "linux/x64",
          freeCpu: 2,
          freeRamMb: 4096,
          freeSlots: 3,
          load: 0.1,
          cliLogin: "runner",
          cliAccount: ACCOUNT,
          cliSignedIn: true,
          enrolledAt: NOW,
          heartbeatAt: NOW,
          runningJobIds: [],
          headroom: headroomUnknown([]),
          runtimeCapabilities: FLEET_REPORT,
          profile: null,
          nodeReport: { ...FLEET_REPORT.nodeReport, nodeId: "node-vps-2" },
          versions: FLEET_REPORT.versions,
          container: FLEET_REPORT.container,
          clients: FLEET_CLIENTS,
          modelConstraints: [{
            constraint: "ember", model: "muse-ember-*", met: false,
            reason: "ember models need the Meta API key on this node (meta: no)",
          }],
        },
      ],
      runningJobs: [
        {
          jobId: "job-fleet-1", status: "running", nodeId: "node-vps-1",
          clientId: CLIENT, accountId: ACCOUNT, reason: null,
        },
      ],
      queuedJobs: [
        {
          jobId: "job-fleet-2", status: "queued", nodeId: null,
          clientId: CLIENT, accountId: ACCOUNT, reason: "waiting: eligible on node node-vps-1",
        },
        {
          jobId: "job-fleet-3", status: "queued", nodeId: null,
          clientId: CLIENT, accountId: ACCOUNT, reason: "waiting: eligible on node node-vps-1",
        },
      ],
      queuedByReason: { "waiting: eligible on node node-vps-1": 2 },
      // One account across two nodes and three jobs: counted once, with
      // only the running weight (2) used — never per-node or queued sums.
      accounts: [
        {
          clientId: CLIENT, accountId: ACCOUNT, status: "active",
          resetAt: null, probedAt: null, fresh: false, evidence: "quota",
          runningJobCount: 1, queuedJobCount: 2,
        },
      ],
      summary: {
        nodes: 2, healthy: 1, drained: 1, offline: 0, removed: 0,
        runningJobs: 1, queuedJobs: 2, accounts: 1, cappedAccounts: 0,
      },
    });

    const serialized = JSON.stringify(snapshot);
    for (const secret of [
      credential,
      "RUNNING-PROMPT-SENTINEL",
      "QUEUED-PROMPT-SENTINEL",
      "OTHER-OWNER-PROMPT-SENTINEL",
      "wake-secret-fleet-1",
      api.GOLDEN_VECTORS.deckEditGrant.reference,
      api.GOLDEN_VECTORS.deckEditJob.wakeTarget,
      '"prompt"',
    ]) {
      assert.ok(!serialized.includes(secret), `fleet snapshot leaked: ${secret}`);
    }
  } finally {
    d.close();
  }
});

test("repeated failed heartbeat emits one event per incident; recovery rearms; cursor reconnect loses nothing", async () => {
  const { dispatcher: d, tick, setAccountStatus } = harness();
  try {
    await d.enrollNode({
      nodeId: "node-vps-1",
      capacity: { totalWeight: 10, availableWeight: 10 },
      ...NODE_SNAPSHOT,
    });
    await d.fleetSnapshot();
    const readAll = () => d.readFleetHealthEvents();
    assert.deepEqual((await readAll()).events, []);

    // Lost node: 60s of silence, repeated sweeps and snapshot reads.
    tick(60_000);
    await d.expireStaleNodes();
    await d.expireStaleNodes();
    await d.fleetSnapshot();
    let all = await readAll();
    assert.deepEqual(
      all.events.map((e) => [e.seq, e.type, e.nodeId, e.reason]),
      [[1, "node_lost", "node-vps-1", "node heartbeat expired"]],
    );
    const cursorAfter1 = all.cursor;
    assert.equal(parseFleetCursor(cursorAfter1).afterSeq, 1);

    // Recovery rearms: the next loss is a new incident (seq 2).
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: "runner", cliAccount: ACCOUNT });
    tick(60_000);
    await d.expireStaleNodes();
    await d.expireStaleNodes();
    all = await readAll();
    assert.deepEqual(all.events.map((e) => e.seq), [1, 2]);
    // Cursor reconnect from before the second loss replays only seq 2.
    assert.deepEqual(
      (await d.readFleetHealthEvents({ cursor: cursorAfter1 })).events.map((e) => e.seq),
      [2],
    );

    // Expired login: repeated heartbeats with the login cleared emit once.
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: "runner", cliAccount: ACCOUNT });
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: null, cliAccount: ACCOUNT });
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: null, cliAccount: ACCOUNT });
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: null, cliAccount: ACCOUNT });
    all = await readAll();
    assert.deepEqual(
      all.events.map((e) => [e.seq, e.type, e.nodeId]),
      [
        [1, "node_lost", "node-vps-1"],
        [2, "node_lost", "node-vps-1"],
        [3, "login_expired", "node-vps-1"],
      ],
    );
    const cursorAfter3 = all.cursor;

    // Login recovery rearms; clearing the login again emits seq 4.
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: "runner", cliAccount: ACCOUNT });
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: null, cliAccount: ACCOUNT });
    all = await readAll();
    assert.deepEqual(all.events.map((e) => [e.seq, e.type]), [
      [1, "node_lost"], [2, "node_lost"], [3, "login_expired"], [4, "login_expired"],
    ]);

    // Newly capped account: one event while capped, rearm on uncapping.
    await d.heartbeatNode({ nodeId: "node-vps-1", cliLogin: "runner", cliAccount: ACCOUNT });
    setAccountStatus("capped");
    await d.fleetSnapshot();
    await d.fleetSnapshot();
    all = await readAll();
    assert.deepEqual(
      all.events.map((e) => [e.seq, e.type, e.clientId, e.accountId]),
      [
        [1, "node_lost", undefined, undefined],
        [2, "node_lost", undefined, undefined],
        [3, "login_expired", undefined, undefined],
        [4, "login_expired", undefined, undefined],
        [5, "account_capped", CLIENT, ACCOUNT],
      ],
    );
    setAccountStatus("active");
    await d.fleetSnapshot();
    setAccountStatus("capped");
    await d.fleetSnapshot();
    all = await readAll();
    assert.deepEqual(all.events.map((e) => e.seq), [1, 2, 3, 4, 5, 6]);
    assert.equal(all.events.at(-1).type, "account_capped");

    // Cursor reconnect: nothing after the cursor is lost or repeated.
    const reconnected = await d.readFleetHealthEvents({ cursor: cursorAfter3 });
    assert.deepEqual(reconnected.events.map((e) => e.seq), [4, 5, 6]);
    assert.equal(parseFleetCursor(reconnected.cursor).afterSeq, 6);
    assert.deepEqual((await d.readFleetHealthEvents({ cursor: reconnected.cursor })).events, []);
    await assert.rejects(d.readFleetHealthEvents({ cursor: "not-a-cursor" }), isCode("validation"));

    // Loopback reads: /fleet needs a principal; health-events honors afterSeq.
    const snapshotRoute = await d.handle({ method: "GET", path: "/fleet", principal: OWNER_A });
    assert.equal(snapshotRoute.status, 200);
    assert.equal(snapshotRoute.body.summary.cappedAccounts, 1);
    const unauthenticated = await d.handle({ method: "GET", path: "/fleet" });
    assert.equal(unauthenticated.status, 401);
    const eventsRoute = await d.handle({
      method: "GET", path: "/fleet/health-events", query: { afterSeq: "6" }, principal: OWNER_A,
    });
    assert.equal(eventsRoute.status, 200);
    assert.deepEqual(eventsRoute.body.events, []);
  } finally {
    d.close();
  }
});

test("client, MCP and fleet --json over the fixture return the same snapshot and deduplicated transitions", async () => {
  const now = () => NOW;
  assert.equal(api.createFleetFixtureSnapshot, createFleetFixtureSnapshot);
  const expected = createFleetFixtureSnapshot({ now });
  assert.deepEqual(validateFleetSnapshot(expected), { ok: true, errors: [] });
  // Boundary: validation is an allowlist over each projected object, so a
  // secret/prompt alias under any spelling — or any other unrecognized
  // field, or a wrongly typed known field — rejects the snapshot instead
  // of reaching client/MCP callers.
  const augmented = [
    (s) => { s.nodes[0].grantReference = "GRANT-SECRET"; },
    (s) => { s.runningJobs[0].ownerPrompt = "PROMPT-SECRET"; },
    (s) => { s.nodes[0].wake_target = "WAKE-SECRET"; },
    (s) => { s.queuedJobs[0].Prompt = "PROMPT-SECRET"; },
    (s) => { s.nodes[0].capacity = { secret: "SECRET" }; },
    (s) => { s.accounts[0].apiSecretValue = "SECRET"; },
    (s) => { s.summary.extra = 1; },
    (s) => { s.extraTopLevel = true; },
    (s) => { s.nodes[0].labels.ownerPrompt = "PROMPT-SECRET"; },
    (s) => { s.nodes[0].labels = { nested: { prompt: "PROMPT-SECRET" } }; },
    (s) => { s.queuedByReason["waiting: eligible on node node-dealer-1"] = "two"; },
    (s) => { s.nodes[0].freeCpu = "lots"; },
    (s) => { delete s.runningJobs[0].jobId; },
  ];
  for (const mutate of augmented) {
    const variant = clone(expected);
    mutate(variant);
    assert.equal(validateFleetSnapshot(variant).ok, false);
  }
  // The same allowlist guards health events crossing the client boundary.
  const healthEvent = {
    contractVersion: "1.0.0", eventId: "evt-1", seq: 1, ts: NOW,
    type: "node_lost", nodeId: "node-dealer-1", reason: "node heartbeat expired",
  };
  assert.deepEqual(validateFleetHealthEvent(healthEvent), { ok: true, errors: [] });
  assert.equal(validateFleetHealthEvent({ ...healthEvent, ownerPrompt: "PROMPT-SECRET" }).ok, false);
  assert.equal(validateFleetHealthEvent({ ...healthEvent, wake_target: "WAKE-SECRET" }).ok, false);
  assert.deepEqual(expected.nodes.map((n) => [n.nodeId, n.health]), [
    ["node-dealer-1", "healthy"],
    ["node-vps-2", "drained"],
  ]);
  assert.deepEqual(expected.accounts, [
    {
      // The fixture snapshot's account is its own hardcoded pair.
      clientId: "client-deck-1", accountId: ACCOUNT, status: "active",
      resetAt: null, probedAt: null, fresh: false, evidence: "reported",
      runningJobCount: 1, queuedJobCount: 1,
    },
  ]);

  const fx = api.createFixtureTransport({ now });
  const client = api.createSubmitClient({
    transport: fx, now, grant: clone(api.GOLDEN_VECTORS.deckEditGrant),
  });
  const snapshot = await client.fleet();
  assert.deepEqual(snapshot, expected);
  // The fixture transport refuses to publish an augmented snapshot, so the
  // client/MCP boundary never sees the secret-bearing variant either.
  const leaked = clone(expected);
  leaked.nodes[0].grantReference = "GRANT-SECRET";
  leaked.runningJobs[0].ownerPrompt = "PROMPT-SECRET";
  leaked.nodes[0].wake_target = "WAKE-SECRET";
  assert.throws(() => fx.setFleetSnapshot(leaked), TypeError);
  const serialized = JSON.stringify(snapshot);
  for (const secret of [
    api.GOLDEN_VECTORS.deckEditJob.prompt,
    api.GOLDEN_VECTORS.deckEditGrant.reference,
    api.GOLDEN_VECTORS.deckEditJob.wakeTarget,
    '"prompt"',
    '"wakeTarget"',
  ]) {
    assert.ok(!serialized.includes(secret), `fleet snapshot leaked: ${secret}`);
  }
  assert.deepEqual((await client.fleetEvents()).events, []);

  // Credential-free clients fail locally and send nothing.
  const bare = api.createSubmitClient({ transport: fx, now, ownerId: "owner-deck-1" });
  const sentBefore = fx.sent.length;
  await assert.rejects(bare.fleet(), api.OwnerAuthError);
  await assert.rejects(bare.fleetEvents(), api.OwnerAuthError);
  assert.equal(fx.sent.length, sentBefore);
  bare.close();

  // MCP reads mirror the client: same snapshot, cursor-based events.
  const handler = api.createMcpHandler({ client });
  const listed = await handler.handle({ jsonrpc: "2.0", id: 1, method: "tools/list" });
  const toolNames = listed.result.tools.map((t) => t.name);
  assert.ok(toolNames.includes("fleet_snapshot"));
  assert.ok(toolNames.includes("fleet_health_events"));
  const mcpFleet = await handler.handle({
    jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "fleet_snapshot", arguments: {} },
  });
  assert.equal(mcpFleet.result.isError, false);
  assert.deepEqual(mcpFleet.result.structuredContent, expected);
  const mcpEvents = await handler.handle({
    jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "fleet_health_events", arguments: {} },
  });
  assert.deepEqual(mcpEvents.result.structuredContent.events, []);

  // Repeated observations of a lost node publish once; recovery rearms.
  const lostSnapshot = () => {
    const variant = clone(expected);
    variant.nodes[0].health = "offline";
    variant.nodes[0].state = "offline";
    variant.nodes[0].stale = true;
    return variant;
  };
  fx.setFleetSnapshot(lostSnapshot());
  await client.fleet();
  await client.fleet();
  await client.fleet();
  let events = await client.fleetEvents();
  assert.deepEqual(
    events.events.map((e) => [e.seq, e.type, e.nodeId, e.reason]),
    [[1, "node_lost", "node-dealer-1", "node heartbeat expired"]],
  );
  const cursorAfter1 = events.cursor;
  fx.setFleetSnapshot(clone(expected));
  await client.fleet();
  fx.setFleetSnapshot(lostSnapshot());
  await client.fleet();
  events = await client.fleetEvents({ cursor: cursorAfter1 });
  assert.deepEqual(events.events.map((e) => e.seq), [2]);
  assert.equal(parseFleetCursor(events.cursor).afterSeq, 2);
  assert.deepEqual((await client.fleetEvents({ cursor: events.cursor })).events, []);

  // The pure builder agrees with the fixture on the same raw inputs:
  // the duplicated account projection is still counted once.
  const rebuilt = buildFleetSnapshot({
    now: NOW,
    nodes: expected.nodes.map((n) => ({
      nodeId: n.nodeId, state: n.state, draining: n.draining, available: n.health !== "offline",
      kind: n.kind, labels: n.labels, capabilities: n.capabilities, capacity: n.capacity,
      os: n.os, freeCpu: n.freeCpu, freeRamMb: n.freeRamMb, freeSlots: n.freeSlots,
      load: n.load, cliLogin: n.cliLogin, cliAccount: n.cliAccount,
      enrolledAt: n.enrolledAt, heartbeatAt: n.heartbeatAt,
    })),
    jobs: [
      { jobId: "job-fleet-running-1", status: "running", nodeId: "node-dealer-1", clientId: "client-deck-1", accountId: ACCOUNT, weight: 2 },
      { jobId: "job-fleet-queued-1", status: "queued", reason: "awaiting-capacity", originalNodeId: "node-vps-2", clientId: "client-deck-1", accountId: ACCOUNT, weight: 3 },
      // A duplicate projection of the running job must not double-count.
      { jobId: "job-fleet-running-1", status: "running", nodeId: "node-dealer-1", clientId: "client-deck-1", accountId: ACCOUNT, weight: 2 },
    ],
    accounts: [
      { clientId: "client-deck-1", accountId: ACCOUNT, status: "active", capWeight: 10, usedWeight: 2 },
      { clientId: "client-deck-1", accountId: ACCOUNT, status: "active", capWeight: 10, usedWeight: 2 },
    ],
  });
  assert.deepEqual(rebuilt.accounts, expected.accounts);
  assert.equal(rebuilt.summary.accounts, 1);

  // CLI: fleet --json prints the fixture snapshot; fleet --events reads
  // health events after a fleet cursor.
  const cliFleet = spawnSync(process.execPath, [BIN, "fleet", "--json", "--fixture"], {
    cwd: root, encoding: "utf8", timeout: 10_000,
  });
  assert.equal(cliFleet.status, 0, cliFleet.stderr);
  assert.deepEqual(JSON.parse(cliFleet.stdout.trim()), expected);
  const cliEvents = spawnSync(
    process.execPath,
    [BIN, "fleet", "--events", "--json", "--cursor", encodeFleetCursor({ afterSeq: 1 }), "--fixture"],
    { cwd: root, encoding: "utf8", timeout: 10_000 },
  );
  assert.equal(cliEvents.status, 0, cliEvents.stderr);
  const cliEventPage = JSON.parse(cliEvents.stdout.trim());
  assert.deepEqual(cliEventPage.events, []);
  assert.equal(parseFleetCursor(cliEventPage.cursor).afterSeq, 1);
  client.close();
});

test("admin retire clears a lost-node incident: removed nodes leave fleet.nodes and counts (except summary.removed) and never recur", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const retired = await enrolBoundNode(d, "node-retired-2021");
    const workerEnrolled = await enrolBoundNode(d, "node-worker-new");
    const otherCredential = (await enrolBoundNode(d, "node-offline-other")).credential;

    // All three go silent: every node raises node_lost.
    tick(60_000);
    await d.expireStaleNodes();
    let snapshot = await d.fleetSnapshot();
    assert.deepEqual(snapshot.nodes.map((n) => n.nodeId), ["node-offline-other", "node-retired-2021", "node-worker-new"]);
    let events = (await d.readFleetHealthEvents()).events;
    assert.deepEqual(
      events.filter((e) => e.type === "node_lost").map((e) => e.nodeId).sort(),
      ["node-offline-other", "node-retired-2021", "node-worker-new"],
    );

    // The replacement worker recovers; the other node stays offline.
    const worker = (await d.listNodes()).find((n) => n.nodeId === "node-worker-new");
    assert.ok(worker);
    await d.heartbeatNode({ nodeId: "node-worker-new", credential: workerEnrolled.credential, cliLogin: "runner", cliAccount: ACCOUNT });
    snapshot = await d.fleetSnapshot();
    const cursorBeforeRetire = (await d.readFleetHealthEvents()).cursor;

    // Retire the offline fixture without its credential.
    const result = await d.adminRetireNode({ nodeId: "node-retired-2021" });
    assert.equal(result.state, "removed");
    assert.equal(result.nodeId, "node-retired-2021");
    assert.equal(retired.credential !== otherCredential, true);

    snapshot = await d.fleetSnapshot();
    assert.deepEqual(validateFleetSnapshot(snapshot), { ok: true, errors: [] });
    assert.deepEqual(snapshot.nodes.map((n) => [n.nodeId, n.health]), [
      ["node-offline-other", "offline"],
      ["node-worker-new", "healthy"],
    ]);
    assert.equal(snapshot.summary.nodes, 2);
    assert.equal(snapshot.summary.healthy, 1);
    assert.equal(snapshot.summary.drained, 0);
    assert.equal(snapshot.summary.offline, 1);
    assert.equal(snapshot.summary.removed, 1);

    // Its node_lost condition is cleared and does not recur on refresh;
    // the separate offline node's alert is preserved.
    const after = await d.readFleetHealthEvents({ cursor: cursorBeforeRetire });
    assert.deepEqual(after.events, [], "retirement publishes no new node_lost event");
    await d.fleetSnapshot();
    await d.fleetSnapshot();
    const repeated = await d.readFleetHealthEvents({ cursor: cursorBeforeRetire });
    assert.deepEqual(repeated.events.filter((e) => e.nodeId === "node-retired-2021"), []);
    assert.equal(snapshot.nodes.some((n) => n.nodeId === "node-retired-2021"), false);

    // Pure builder: a removed input node is counted only in summary.removed
    // and generates no node_lost condition.
    const pure = buildFleetSnapshot({
      now: NOW,
      nodes: [
        { nodeId: "node-gone", state: "removed", available: false, heartbeatAt: NOW - 120_000 },
        { nodeId: "node-here", state: "active", available: true, heartbeatAt: NOW },
      ],
    });
    assert.deepEqual(pure.nodes.map((n) => n.nodeId), ["node-here"]);
    assert.equal(pure.summary.nodes, 1);
    assert.equal(pure.summary.removed, 1);
    assert.equal(pure.summary.offline, 0);
  } finally {
    d.close();
  }
});

// -- fleet headroom round-trip (NOT-1728) ------------------------------------

const LINUX_MEMINFO = [
  "MemTotal:       16384000 kB",
  "MemFree:         1048576 kB",
  "MemAvailable:    6291456 kB",
  "SwapTotal:       2097152 kB",
  "SwapFree:        1835008 kB",
  "",
].join("\n");

const MAC_VM_STAT = [
  "Mach Virtual Memory Statistics: (page size of 16384 bytes)",
  "Pages free:                             100000.",
  "Pages active:                           200000.",
  "Pages inactive:                         150000.",
  "Pages speculative:                       50000.",
  "Pages wired down:                        80000.",
  "",
].join("\n");
const MAC_SWAPUSAGE = "vm.swapusage: total = 2048.00M  used = 512.25M  free = 1535.75M  (encrypted)";

test("headroom round-trip: Linux and macOS samples persist through heartbeat and publish in the fleet snapshot with units", async () => {
  const { dispatcher: d, tick, now } = harness();
  try {
    // The published contract example is itself a valid v1 sample.
    const contractExample = JSON.parse(readFileSync(join(root, "contract", "runner.fleet.headroom.v1.json"), "utf8"));
    assert.equal(validateHeadroomSample(contractExample.example.heartbeatSample).ok, true);
    // The published schema (additionalProperties:false) must admit every
    // field a real validated sample and the real fleet projection carry,
    // and its own examples — a strict agent-box validator rejects
    // anything undeclared.
    const declaredKeys = (schema) => new Set(Object.keys(schema.properties ?? {}));
    assert.deepEqual(
      Object.keys(contractExample.example.heartbeatSample).filter((k) => !declaredKeys(contractExample.properties.heartbeatSample).has(k)),
      [],
      "the heartbeat example satisfies its own schema",
    );
    assert.deepEqual(
      Object.keys(contractExample.example.fleetProjection).filter((k) => !declaredKeys(contractExample.properties.fleetProjection).has(k)),
      [],
      "the fleet projection example satisfies its own schema",
    );

    const linuxSample = parseLinuxHeadroomSample({
      meminfoText: LINUX_MEMINFO, load1: 1.8, cpuCount: 4, observedAt: now(),
      runningJobIds: [],
      accounts: [{ clientId: "claude", accountId: ACCOUNT, status: "active", resetAt: null }],
    });
    assert.equal(linuxSample.availableMemoryMiB, 6144, "MemAvailable kB converts to MiB");
    assert.equal(linuxSample.swapUsedMiB, 256, "SwapTotal-SwapFree converts to MiB");
    assert.equal(linuxSample.loadPerCore, 0.45);

    const macSample = parseMacosHeadroomSample({
      vmStatText: MAC_VM_STAT, swapUsageText: MAC_SWAPUSAGE,
      load1: 0.9, cpuCount: 8, observedAt: now(),
      accounts: [{ clientId: "codex", accountId: null, status: "capped", resetAt: NOW + 3_600_000 }],
    });
    assert.equal(macSample.availableMemoryMiB, 4687.5, "free+inactive+speculative pages at 16KiB");
    assert.equal(macSample.swapUsedMiB, 512.25);
    assert.equal(macSample.loadPerCore, 0.1125);

    await d.enrollNode({
      nodeId: "node-linux", capabilities: ["read", "write"], labels: { host: "vps" },
      os: "linux/x64", runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, headroom: linuxSample,
    });
    await d.enrollNode({
      nodeId: "node-mac", capabilities: ["read", "write"], labels: { host: "vps" },
      os: "darwin/arm64", runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, headroom: macSample,
    });

    await d.submit({ principal: OWNER_A, job: makeJob("job-headroom-1") });
    tick();
    const claimed = await d.claimNext({ nodeId: "node-mac" });
    assert.equal(claimed?.jobId, "job-headroom-1", "least loadPerCore (macOS sample) wins the claim");

    // Refresh both samples through real heartbeats carrying the running job.
    const linuxBeat = parseLinuxHeadroomSample({
      meminfoText: LINUX_MEMINFO, load1: 1.8, cpuCount: 4, observedAt: now(),
      runningJobIds: [],
      accounts: [{ clientId: "claude", accountId: ACCOUNT, status: "active", resetAt: null }],
    });
    await d.heartbeatNode({ nodeId: "node-linux", runningJobIds: [], headroom: linuxBeat });
    const macBeat = parseMacosHeadroomSample({
      vmStatText: MAC_VM_STAT, swapUsageText: MAC_SWAPUSAGE,
      load1: 0.9, cpuCount: 8, observedAt: now(),
      runningJobIds: ["job-headroom-1"],
      accounts: [{ clientId: "codex", accountId: null, status: "capped", resetAt: NOW + 3_600_000 }],
    });
    await d.heartbeatNode({ nodeId: "node-mac", runningJobIds: ["job-headroom-1"], headroom: macBeat });

    assert.deepEqual((await d.getNode({ nodeId: "node-linux" })).headroom, linuxBeat);
    assert.deepEqual((await d.getNode({ nodeId: "node-mac" })).headroom, macBeat);

    const snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(validateFleetSnapshot(snapshot), { ok: true, errors: [] });
    const byId = Object.fromEntries(snapshot.nodes.map((n) => [n.nodeId, n.headroom]));
    assert.equal(byId["node-linux"].availableMemoryMiB, 6144);
    assert.equal(byId["node-linux"].swapUsedMiB, 256);
    assert.equal(byId["node-linux"].loadPerCore, 0.45);
    assert.equal(byId["node-linux"].status, "fresh");
    assert.equal(byId["node-linux"].refusalReason, null);
    assert.equal(byId["node-linux"].units.availableMemoryMiB, "MiB");
    assert.equal(byId["node-linux"].units.loadPerCore, "loadavg-1min per logical core");
    assert.equal(byId["node-mac"].availableMemoryMiB, 4687.5);
    assert.equal(byId["node-mac"].swapUsedMiB, 512.25);
    assert.deepEqual(byId["node-mac"].runningJobIds, ["job-headroom-1"]);
    assert.equal(byId["node-mac"].runningJobCount, 1);
    assert.deepEqual(byId["node-mac"].accounts, [
      { clientId: "codex", accountId: null, status: "capped", resetAt: NOW + 3_600_000 },
    ]);
    // Every field a real validated sample and the real fleet projection
    // carry is declared in the published schemas (additionalProperties:
    // false) — a strict agent-box validator rejects anything undeclared.
    for (const sample of [linuxSample, macSample, linuxBeat, macBeat]) {
      assert.deepEqual(
        Object.keys(sample).filter((k) => !declaredKeys(contractExample.properties.heartbeatSample).has(k)),
        [],
        "every validated heartbeat sample field is declared in the contract schema",
      );
    }
    for (const projected of Object.values(byId)) {
      assert.deepEqual(
        Object.keys(projected).filter((k) => !declaredKeys(contractExample.properties.fleetProjection).has(k)),
        [],
        "every fleet projection field is declared in the contract schema",
      );
    }
  } finally { d.close(); }
});

test("headroom invalid/stale readings refuse and recovery restores eligibility", async () => {
  const { dispatcher: d, tick, now } = harness();
  try {
    const good = parseLinuxHeadroomSample({
      meminfoText: LINUX_MEMINFO, load1: 0.4, cpuCount: 4, observedAt: now(),
    });
    await d.enrollNode({
      nodeId: "node-1", capabilities: ["read", "write"], labels: { host: "vps" },
      os: "linux/x64", runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, headroom: good,
    });
    await d.submit({ principal: OWNER_A, job: makeJob("job-headroom-2") });

    // Invalid readings are refused at the heartbeat door and never stored.
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-1", headroom: { ...good, cpuCount: 0, observedAt: now() } }),
      (error) => error.code === "validation",
    );
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-1", headroom: { ...good, load1: -1, observedAt: now() } }),
      (error) => error.code === "validation",
    );
    assert.deepEqual((await d.getNode({ nodeId: "node-1" })).headroom, good, "prior valid sample retained");

    // Stale: past the 30s freshness window the sample implies nothing.
    tick(31_000);
    assert.equal(await d.claimNext({ nodeId: "node-1" }), null, "stale sample cannot claim");
    let snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    let projected = snapshot.nodes.find((n) => n.nodeId === "node-1").headroom;
    assert.equal(projected.status, "stale");
    assert.equal(projected.fresh, false);
    assert.match(projected.refusalReason, /headroom stale/);
    const queued = await d.status({ principal: OWNER_A, jobId: "job-headroom-2" });
    assert.equal(queued.status, "queued");
    // The headroom sample went stale with the clock tick alone; the
    // queued reason `status` displays is the stored reason the sweep
    // maintains (pure reads evaluate nothing, NOT-1839), so one sweep
    // tick refreshes it to the headroom refusal.
    await d.expireStaleNodes();
    const sweptQueued = await d.status({ principal: OWNER_A, jobId: "job-headroom-2" });
    assert.match(sweptQueued.snapshot.reason ?? sweptQueued.reason ?? "", /headroom/);

    // Recovery: a fresh sample restores eligibility and the claim lands once.
    const recovered = parseLinuxHeadroomSample({
      meminfoText: LINUX_MEMINFO, load1: 0.4, cpuCount: 4, observedAt: now(),
    });
    await d.heartbeatNode({ nodeId: "node-1", headroom: recovered });
    snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    projected = snapshot.nodes.find((n) => n.nodeId === "node-1").headroom;
    assert.equal(projected.status, "fresh");
    assert.equal(projected.refusalReason, null);
    assert.equal((await d.claimNext({ nodeId: "node-1" }))?.jobId, "job-headroom-2");
  } finally { d.close(); }
});

test("headroom round-trip through PullNode heartbeat production: OS sampler -> heartbeat -> storage -> fleet snapshot", async () => {
  // One clock shared by the dispatcher and the OS samplers, starting
  // at the real now so the PullNode freshness check (Date.now) and
  // the dispatcher's virtual clock agree, exactly as in production.
  let t = Date.now();
  let n = 0;
  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  seedDeckKey(d, api.GOLDEN_VECTORS.deckEditJob.deckId);
  const tick = (ms = 1_000) => { t += ms; return t; };
  const now = () => t;
  try {
    // Real production wiring with injected OS readers: the OS sampler
    // feeds PullNode.heartbeatNow(), which transports the sample to
    // the dispatcher (storage) and on into the fleet snapshot. No
    // sample is injected into the dispatcher by hand.
    const linuxSampler = createOsHeadroomSampler({
      platform: "linux",
      now,
      readFile: () => LINUX_MEMINFO,
      load1Of: () => 1.8,
      cpuCountOf: () => 4,
    });
    const macSampler = createOsHeadroomSampler({
      platform: "darwin",
      now,
      execFile: (file) => (String(file).includes("vm_stat") ? MAC_VM_STAT : MAC_SWAPUSAGE),
      load1Of: () => 0.9,
      cpuCountOf: () => 8,
    });
    async function pullNodeFor(nodeId, os, sampler, accounts) {
      const token = await d.createEnrolmentToken({ nodeId });
      const pull = createPullNode({
        dispatcher: d,
        nodeId,
        enrolmentToken: token.enrolmentToken,
        enrol: {
          capabilities: ["read", "write"],
          labels: { host: "vps" },
          os,
          runnerVersion: PROTOCOL_VERSION,
          runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
        },
        snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES }),
        headroomSampler: ({ runningJobIds }) => sampler({ runningJobIds, accounts }),
        headroomLimits: { minAvailableMemoryMiB: 512, maxLoadPerCore: 4, maxSwapUsedMiB: 8192 },
      });
      await pull.enrol();
      return pull;
    }
    const linuxAccounts = [{ clientId: "claude", accountId: ACCOUNT, status: "active", resetAt: null }];
    const macAccounts = [{ clientId: "codex", accountId: null, status: "capped", resetAt: NOW + 3_600_000 }];
    const linuxPull = await pullNodeFor("node-linux", "linux/x64", linuxSampler, linuxAccounts);
    const macPull = await pullNodeFor("node-mac", "darwin/arm64", macSampler, macAccounts);

    await linuxPull.heartbeatNow();
    await macPull.heartbeatNow();

    const expectedLinux = parseLinuxHeadroomSample({
      meminfoText: LINUX_MEMINFO, load1: 1.8, cpuCount: 4, observedAt: now(),
      runningJobIds: [], accounts: linuxAccounts,
    });
    const expectedMac = parseMacosHeadroomSample({
      vmStatText: MAC_VM_STAT, swapUsageText: MAC_SWAPUSAGE,
      load1: 0.9, cpuCount: 8, observedAt: now(),
      runningJobIds: [], accounts: macAccounts,
    });
    assert.deepEqual(
      (await d.getNode({ nodeId: "node-linux" })).headroom,
      expectedLinux,
      "PullNode heartbeat carried the real Linux sampler reading into dispatcher storage",
    );
    assert.deepEqual(
      (await d.getNode({ nodeId: "node-mac" })).headroom,
      expectedMac,
      "PullNode heartbeat carried the real macOS sampler reading into dispatcher storage",
    );

    // The macOS node (least load/core) claims through its own PullNode
    // gate; its next heartbeat carries the running job in the sample.
    await d.submit({ principal: OWNER_A, job: makeJob("job-headroom-pull-1") });
    tick();
    const claim = await macPull.claimNext();
    assert.equal(claim?.jobId, "job-headroom-pull-1", "least-loaded macOS node wins through the production claim path");
    await macPull.heartbeatNow();
    await linuxPull.heartbeatNow();

    const snapshot = await d.fleetSnapshot({ principal: OWNER_A });
    assert.deepEqual(validateFleetSnapshot(snapshot), { ok: true, errors: [] });
    const byId = Object.fromEntries(snapshot.nodes.map((n) => [n.nodeId, n.headroom]));
    assert.equal(byId["node-linux"].availableMemoryMiB, 6144, "Linux MemAvailable MiB round-trips");
    assert.equal(byId["node-linux"].swapUsedMiB, 256);
    assert.equal(byId["node-linux"].loadPerCore, 0.45);
    assert.equal(byId["node-linux"].status, "fresh");
    assert.equal(byId["node-linux"].refusalReason, null);
    assert.equal(byId["node-linux"].units.availableMemoryMiB, "MiB");
    assert.deepEqual(byId["node-linux"].runningJobIds, []);
    assert.deepEqual(byId["node-linux"].accounts, linuxAccounts);
    assert.equal(byId["node-mac"].availableMemoryMiB, 4687.5, "macOS free+inactive+speculative MiB round-trips");
    assert.equal(byId["node-mac"].swapUsedMiB, 512.25);
    assert.equal(byId["node-mac"].loadPerCore, 0.1125);
    assert.equal(byId["node-mac"].status, "fresh");
    assert.deepEqual(byId["node-mac"].runningJobIds, ["job-headroom-pull-1"], "fleet jobs match the heartbeat's reported running ids");
    assert.equal(byId["node-mac"].runningJobCount, 1);
    assert.deepEqual(byId["node-mac"].accounts, macAccounts);
  } finally { d.close(); }
});
