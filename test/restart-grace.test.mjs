// NOT-1844: a dispatcher restart shorter than a few lease windows must
// not lose running jobs, and the dispatcher daemon must exit promptly
// on SIGTERM even with an open long-poll wait.
//
// Restart grace: time the dispatcher itself was down (before the new
// dispatcher's start) does not count toward node staleness or lease
// expiry. A node that heartbeats within one stale window (180s) after
// the restart renews its pre-restart lease and finishes normally; a
// node that stays silent is still marked offline/lost, but only by a
// sweep at or after start + 180s, never earlier.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher, STALE_AFTER_MS } from "../src/jobs.js";
import { createGrantStore } from "../src/grants.js";
import { createHttpTransport } from "../src/http.js";
import { EventEmitter } from "node:events";

import { createSubmitClient } from "../src/client.js";
import { discoverLocalCapabilities } from "../src/adapters.js";
import { startDispatcherService } from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

const BIN = join(dirname(fileURLToPath(import.meta.url)), "..", "bin", "agent-runner.js");
const NOW = 1_700_000_000_000;
const OWNER = { ownerId: "owner-a", sessionId: "s1" };
const LEADER_DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const DOWNTIME_MS = 270_000;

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

function makeJob(id) {
  const g = GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: g.workspace.path },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

async function enrolBoundNode(d, nodeId) {
  const token = await d.createEnrolmentToken({ nodeId });
  const enrolled = await d.enrolNodeWithToken({
    enrolmentToken: token.enrolmentToken,
    nodeId,
    capabilities: ["read", "write"],
    capacity: { totalWeight: 10, availableWeight: 10 },
    labels: { pool: "local-vps" },
    os: "linux/x64",
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
  return enrolled;
}

// Build a dispatcher on a real file with one node holding one running
// job, then "stop" it (close) with the job still running. Returns the
// pieces a restarted dispatcher needs to continue the job.
async function runningJobFixture(root, jobId, downtimeMs = DOWNTIME_MS) {
  let t = NOW;
  let n = 0;
  const now = () => t;
  const idGenerator = () => `id-${++n}`;
  const dbPath = join(root, "dispatcher.db");
  const first = createJobDispatcher({ path: dbPath, now, idGenerator });
  seedDeckKey(first, GOLDEN_VECTORS.deckEditJob.deckId);
  const enrolled = await enrolBoundNode(first, "node-vps-1");
  await first.submit({ principal: OWNER, job: makeJob(jobId) });
  const claimed = await first.claimNext({ nodeId: "node-vps-1", credential: enrolled.credential });
  assert.equal(claimed.jobId, jobId);
  assert.equal(claimed.job?.status ?? "running", "running");
  // Stop the "dispatcher": the DB file persists, the job stays running,
  // and the clock advances past both the lease and the stale window.
  first.close();
  t += downtimeMs;
  return {
    dbPath,
    now,
    idGenerator,
    credential: enrolled.credential,
    fence: {
      jobId,
      nodeId: "node-vps-1",
      credential: enrolled.credential,
      attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken,
    },
    leaseExpiresAt: claimed.lease?.expiresAt,
    tick(ms) { t += ms; return t; },
  };
}

// NOT-1973: like `runningJobFixture`, but the dispatcher never
// restarts — it stays the same object and simply does not sweep
// while the clock jumps (a stall). A baseline sweep at claim time
// establishes the last-sweep time the stall gap is measured from.
async function runningJobStallFixture(root, jobId) {
  let t = NOW;
  let n = 0;
  const now = () => t;
  const idGenerator = () => `id-${++n}`;
  const dbPath = join(root, "dispatcher.db");
  const d = createJobDispatcher({ path: dbPath, now, idGenerator });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  const enrolled = await enrolBoundNode(d, "node-vps-1");
  await d.submit({ principal: OWNER, job: makeJob(jobId) });
  const claimed = await d.claimNext({ nodeId: "node-vps-1", credential: enrolled.credential });
  assert.equal(claimed.jobId, jobId);
  const baseline = await d.expireStaleNodes();
  assert.deepEqual(baseline.lostJobIds, []);
  return {
    d,
    now,
    credential: enrolled.credential,
    fence: {
      jobId,
      nodeId: "node-vps-1",
      credential: enrolled.credential,
      attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken,
    },
    leaseExpiresAt: claimed.lease?.expiresAt,
    tick(ms) { t += ms; return t; },
  };
}

test("restart grace: a job running across a 270s dispatcher restart completes after the node's next heartbeat", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-restart-grace-"));
  let second;
  try {
    const fx = await runningJobFixture(root, "job-restart-1");
    // The pre-restart lease expired during the downtime.
    assert.ok(fx.leaseExpiresAt <= fx.now(), "lease expired while the dispatcher was down");

    // Restart on the same database; its first sweep lands inside the
    // grace window. The job must still be running (not lost).
    second = createJobDispatcher({ path: fx.dbPath, now: fx.now, idGenerator: fx.idGenerator });
    const swept = await second.expireStaleNodes();
    assert.deepEqual(swept.lostJobIds, []);
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-1" })).status, "running");
    assert.equal((await second.getNode({ nodeId: "node-vps-1" })).state, "active");

    // The node's next heartbeat (within the grace window) renews the
    // expired lease, and the fenced completion then lands normally.
    fx.tick(15_000);
    const heartbeat = await second.heartbeatNode({
      nodeId: "node-vps-1", credential: fx.credential, runningJobIds: ["job-restart-1"],
    });
    assert.deepEqual(heartbeat.renewedJobIds, ["job-restart-1"]);
    const completed = await second.complete({ ...fx.fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-1" })).status, "completed");

    const { events } = await second.readEvents({ principal: OWNER, jobId: "job-restart-1", afterSeq: 0 });
    const terminals = events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "completed");
    assert.notEqual(terminals[0].payload.status, "lost");
  } finally {
    second?.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("restart grace: a pre-restart lease expiring shortly after startup completes after the node's next heartbeat", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-restart-grace-short-lease-"));
  let second;
  try {
    // Restart 175s into a 180s lease: the lease is still valid at
    // startup and expires 5s after it, while the node's next 15s
    // heartbeat is still well inside the one-stale-window grace.
    const fx = await runningJobFixture(root, "job-restart-short-lease", 175_000);
    const restartAt = fx.now();
    assert.equal(fx.leaseExpiresAt - restartAt, 5_000, "lease expires 5s after the restart");

    second = createJobDispatcher({ path: fx.dbPath, now: fx.now, idGenerator: fx.idGenerator });

    // A sweep after that expiry (but inside the grace window) must
    // not mark the job lost: its current lease term began before
    // this dispatcher started.
    fx.tick(10_000);
    const swept = await second.expireStaleNodes();
    assert.deepEqual(swept.lostJobIds, []);
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-short-lease" })).status, "running");

    // The node's next heartbeat (at start + 15s, inside the grace
    // window) renews the just-expired lease, and the fenced
    // completion then lands normally with no `lost` terminal event.
    fx.tick(5_000);
    const heartbeat = await second.heartbeatNode({
      nodeId: "node-vps-1", credential: fx.credential, runningJobIds: ["job-restart-short-lease"],
    });
    assert.deepEqual(heartbeat.renewedJobIds, ["job-restart-short-lease"]);
    const completed = await second.complete({ ...fx.fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-short-lease" })).status, "completed");

    const { events } = await second.readEvents({ principal: OWNER, jobId: "job-restart-short-lease", afterSeq: 0 });
    const terminals = events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "completed");
  } finally {
    second?.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("restart grace: a node that never heartbeats again is lost at the first sweep at or after start + one stale window, not earlier", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-restart-grace-silent-"));
  let second;
  try {
    const fx = await runningJobFixture(root, "job-restart-2");
    second = createJobDispatcher({ path: fx.dbPath, now: fx.now, idGenerator: fx.idGenerator });
    const restartAt = fx.now();

    // Inside the grace window the silent node/job are untouched.
    fx.tick(STALE_AFTER_MS - 1_000);
    const early = await second.expireStaleNodes();
    assert.deepEqual(early.lostJobIds, []);
    assert.deepEqual(early.offlineNodeIds, []);
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-2" })).status, "running");
    assert.equal((await second.getNode({ nodeId: "node-vps-1" })).state, "active");

    // At exactly one stale window after the new dispatcher's start,
    // the first sweep marks the node offline and the job lost.
    fx.tick(1_000);
    assert.equal(fx.now() - restartAt, STALE_AFTER_MS);
    const swept = await second.expireStaleNodes();
    assert.deepEqual(swept.offlineNodeIds, ["node-vps-1"]);
    assert.deepEqual(swept.lostJobIds, ["job-restart-2"]);
    assert.equal((await second.getNode({ nodeId: "node-vps-1" })).state, "offline");
    assert.equal((await second.status({ principal: OWNER, jobId: "job-restart-2" })).status, "lost");
  } finally {
    second?.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("dispatcher stall grace: a healthy node heartbeating within one fresh window after a long sweep gap keeps its job", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-stall-grace-"));
  let fx;
  try {
    fx = await runningJobStallFixture(root, "job-stall-1");
    const { d } = fx;

    // The dispatcher stalls: no sweep runs for 270s, past both the
    // lease and the stale window. No restart — same dispatcher.
    fx.tick(DOWNTIME_MS);
    assert.ok(fx.leaseExpiresAt <= fx.now(), "lease expired while the dispatcher was stalled");

    // The first sweep after the gap must not lose the job (neither
    // for a stale node nor for the expired lease), nor mark the
    // healthy node offline: the stall does not count as node silence.
    const swept = await d.expireStaleNodes();
    assert.deepEqual(swept.lostJobIds, []);
    assert.deepEqual(swept.offlineNodeIds, []);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-stall-1" })).status, "running");
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "active");

    // The node's next heartbeat (within the one fresh window) renews
    // the expired lease, and the fenced completion lands normally.
    fx.tick(15_000);
    const heartbeat = await d.heartbeatNode({
      nodeId: "node-vps-1", credential: fx.credential, runningJobIds: ["job-stall-1"],
    });
    assert.deepEqual(heartbeat.renewedJobIds, ["job-stall-1"]);
    const completed = await d.complete({ ...fx.fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-stall-1" })).status, "completed");

    const { events } = await d.readEvents({ principal: OWNER, jobId: "job-stall-1", afterSeq: 0 });
    const terminals = events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "completed");
    assert.notEqual(terminals[0].payload.status, "lost");
  } finally {
    fx?.d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("dispatcher stall grace: a node that stays silent after a long sweep gap is lost at the first sweep after the fresh window, not earlier", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-stall-grace-silent-"));
  let fx;
  try {
    fx = await runningJobStallFixture(root, "job-stall-2");
    const { d } = fx;

    // Stall past the stale window, then the first resumed sweep:
    // inside the fresh window the silent node/job are untouched.
    fx.tick(DOWNTIME_MS);
    const resumedAt = fx.now();
    const first = await d.expireStaleNodes();
    assert.deepEqual(first.lostJobIds, []);
    assert.deepEqual(first.offlineNodeIds, []);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-stall-2" })).status, "running");

    // Still inside the fresh window: untouched.
    fx.tick(STALE_AFTER_MS - 1_000);
    const early = await d.expireStaleNodes();
    assert.deepEqual(early.lostJobIds, []);
    assert.deepEqual(early.offlineNodeIds, []);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-stall-2" })).status, "running");
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "active");

    // At exactly one stale window after the resumed sweep, the
    // first sweep marks the node offline and the job lost.
    fx.tick(1_000);
    assert.equal(fx.now() - resumedAt, STALE_AFTER_MS);
    const swept = await d.expireStaleNodes();
    assert.deepEqual(swept.offlineNodeIds, ["node-vps-1"]);
    assert.deepEqual(swept.lostJobIds, ["job-stall-2"]);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "offline");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-stall-2" })).status, "lost");
  } finally {
    fx?.d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

async function waitForHealth(port, child, output) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`dispatcher exited early\n${output()}`);
    try {
      const res = await fetch(`http://127.0.0.1:${port}/healthz`);
      if (res.ok) return;
    } catch { /* not up yet */ }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`dispatcher never became healthy\n${output()}`);
}

test("dispatcher daemon exits within 5s of SIGTERM with an open 60s long-poll, logging no closed-database error", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-sigterm-"));
  const stateDir = join(root, "state");
  mkdirSync(stateDir, { recursive: true });
  const dbPath = join(stateDir, "dispatcher.db");
  const port = await freePort();
  const endpoint = `127.0.0.1:${port}`;

  // Seed the grant registry and standing Deck key the daemon will open.
  const grants = createGrantStore({ path: dbPath });
  const issued = grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
  grants.close();
  seedDeckKey(dbPath, LEADER_DECK);

  const child = spawn(process.execPath, [BIN, "dispatcher", "--bind", endpoint], {
    env: { ...process.env, AGENT_RUNNER_STATE_DIR: stateDir },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => { stdout += d; });
  child.stderr.on("data", (d) => { stderr += d; });
  const output = () => `stdout:\n${stdout}\nstderr:\n${stderr}`;
  const exited = new Promise((resolve) => child.once("close", (code, signal) => resolve({ code, signal })));
  let client;
  let longPoll;
  try {
    await waitForHealth(port, child, output);
    assert.ok(existsSync(dbPath));

    client = createSubmitClient({
      transport: createHttpTransport({ endpoint }),
      ownerId: "leader:personal",
      grantId: issued.grantId ?? "grant-leader-personal-edit-1",
      authReference: issued.reference,
    });
    const queued = await client.submit({
      contractVersion: "2.0.0",
      id: "job-sigterm-1",
      clientId: "claude",
      prompt: "Say done.",
      mode: "edit",
      deckId: LEADER_DECK,
      workspace: { path: "/nonexistent" },
      wakeTarget: "job-sigterm-1",
    }, { wakeTarget: "job-sigterm-1" });
    assert.equal(queued.status, "queued");

    // Open a 60s long-poll events wait parked past the last event.
    longPoll = fetch(`http://${endpoint}/v1/rpc`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        type: "events.wait",
        payload: {
          jobId: "job-sigterm-1",
          auth: {
            ownerId: "leader:personal",
            grantId: issued.grantId ?? "grant-leader-personal-edit-1",
            reference: issued.reference,
          },
          cursor: { jobId: "job-sigterm-1", afterSeq: 1_000_000 },
          timeoutMs: 60_000,
        },
      }),
    });
    // The socket is destroyed by the shutdown; swallow the rejection.
    longPoll.catch(() => {});
    await new Promise((resolve) => setTimeout(resolve, 500));

    const sentAt = Date.now();
    child.kill("SIGTERM");
    const outcome = await Promise.race([
      exited,
      new Promise((resolve) => setTimeout(() => resolve({ timeout: true }), 5_000)),
    ]);
    const elapsedMs = Date.now() - sentAt;
    assert.equal(outcome.timeout, undefined, `dispatcher did not exit within 5s of SIGTERM\n${output()}`);
    assert.equal(outcome.code, 0, `dispatcher exit code: ${JSON.stringify(outcome)}\n${output()}`);
    assert.ok(elapsedMs < 5_000, `dispatcher took ${elapsedMs}ms to exit after SIGTERM`);
    assert.doesNotMatch(`${stdout}\n${stderr}`, /database.*closed|connection is not open|not open/i, output());
  } finally {
    client?.close();
    if (child.exitCode === null) child.kill("SIGKILL");
    await exited.catch(() => {});
    rmSync(root, { recursive: true, force: true });
  }
});

// --- Shutdown vs in-flight callbacks (repair round 3) ---------------------
// `close()` must not close the database beneath a callback delivery that
// is parked inside the hook: when the hook later resolves, the dispatcher
// must not touch the closed database (no closed-database error), and the
// abandoned attempt must stay pending for redelivery after a restart.
// Through the service, `close()` instead settles the in-flight callback
// (bounded) before closing the database, so a callback resolving during
// shutdown is acknowledged and persisted.

// Spawn double whose hook stays in flight until `release(code)`.
function deferredHook() {
  const calls = [];
  let parked = null;
  let queuedCode = null;
  const spawn = (cmd, argv, opts) => {
    calls.push({ cmd, argv: [...argv], shell: opts?.shell });
    const child = new EventEmitter();
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    if (queuedCode !== null) {
      const code = queuedCode;
      queuedCode = null;
      queueMicrotask(() => child.emit("close", code, null));
    } else {
      parked = child;
    }
    return child;
  };
  return {
    calls,
    spawn,
    isParked: () => parked !== null,
    release(code) {
      const child = parked;
      parked = null;
      queueMicrotask(() => child.emit("close", code, null));
    },
    queueNext(code) { queuedCode = code; },
  };
}

async function untilParked(hook) {
  for (let i = 0; i < 100 && !hook.isParked(); i += 1) {
    // eslint-disable-next-line no-await-in-loop
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.ok(hook.isParked(), "callback hook invocation is in flight");
}

// A completed job with one pending callback delivery on `dispatcher`.
async function completedJobWithPendingCallback(d, jobId) {
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  await d.submit({ principal: OWNER, job: makeJob(jobId), wakeTarget: "wake-target-A" });
  await d.enrollNode({
    nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
  const claimed = await d.claimNext({ nodeId: "node-1" });
  await d.complete({
    jobId, nodeId: "node-1", attemptId: claimed.attemptId,
    fencingToken: claimed.fencingToken, status: "completed", exitCode: 0,
  });
  const pending = await d.listCallbacks({ principal: OWNER, jobId });
  assert.equal(pending.length, 1);
  assert.equal(pending[0].status, "pending");
  assert.equal(pending[0].attempts, 0);
}

test("shutdown: a callback resolving after dispatcher close does not touch the closed database and stays pending", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-close-callback-"));
  const dbPath = join(root, "dispatcher.db");
  let t = NOW;
  let n = 0;
  const now = () => t;
  const idGenerator = () => `id-${++n}`;
  const hook = deferredHook();
  const d = createJobDispatcher({
    path: dbPath, now, idGenerator,
    callbackHook: "/hooks/wake", callbackSpawn: hook.spawn,
    callbackBaseMs: 1_000, callbackMaxMs: 30_000,
  });
  let reopened;
  try {
    await completedJobWithPendingCallback(d, "job-close-callback-1");

    // Start a delivery; the hook stays parked inside invokeCallbackHook.
    const inflight = d.dispatchCallbacks();
    await untilParked(hook);

    // Close the dispatcher (database closed) while the hook is still in
    // flight, then let the hook resolve with exit 0 during shutdown.
    d.close();
    hook.release(0);

    // Must settle without a closed-database error; the attempt is
    // abandoned, not persisted, so no outcome is reported for it.
    const outcomes = await inflight;
    assert.deepEqual(outcomes, []);

    // After a restart the delivery is still pending with zero attempts
    // (the abandoned attempt neither acked nor counted) and redelivers.
    const ackHook = deferredHook();
    ackHook.queueNext(0);
    reopened = createJobDispatcher({
      path: dbPath, now, idGenerator,
      callbackHook: "/hooks/wake", callbackSpawn: ackHook.spawn,
      callbackBaseMs: 1_000, callbackMaxMs: 30_000,
    });
    const pending = await reopened.listCallbacks({ principal: OWNER, jobId: "job-close-callback-1" });
    assert.equal(pending[0].status, "pending");
    assert.equal(pending[0].attempts, 0);
    const redelivered = await reopened.dispatchCallbacks();
    assert.equal(redelivered.length, 1);
    assert.equal(redelivered[0].acked, true);
    assert.equal(redelivered[0].attempts, 1);
    const acked = await reopened.listCallbacks({ principal: OWNER, jobId: "job-close-callback-1" });
    assert.equal(acked[0].status, "acked");
  } finally {
    d.close();
    reopened?.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("shutdown: service close settles an in-flight callback before closing the database", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-service-close-callback-"));
  const stateDir = join(root, "state");
  mkdirSync(stateDir, { recursive: true });
  const dbPath = join(stateDir, "dispatcher.db");
  let t = NOW;
  let n = 0;
  const now = () => t;
  const idGenerator = () => `id-${++n}`;

  // Seed one pending callback delivery, then stop that dispatcher.
  const seed = createJobDispatcher({
    path: dbPath, now, idGenerator,
    callbackHook: "/hooks/wake", callbackSpawn: deferredHook().spawn,
  });
  await completedJobWithPendingCallback(seed, "job-service-close-callback-1");
  seed.close();

  const hook = deferredHook();
  const port = await freePort();
  const service = await startDispatcherService({
    bind: `127.0.0.1:${port}`,
    stateDir,
    dbPath,
    wakeHook: "/hooks/wake",
    callbackSpawn: hook.spawn,
    sweepIntervalMs: 60_000,
    now,
    log: () => {},
  });
  let reopened;
  let serviceClosed = false;
  try {
    // In-flight delivery parked inside the hook.
    const inflight = service.dispatcher.dispatchCallbacks();
    await untilParked(hook);

    // Begin service shutdown, then let the hook resolve during it: the
    // close must wait (bounded) for the callback chain to settle and
    // persist the acknowledgement before the database is closed.
    const closing = service.close();
    serviceClosed = true;
    hook.release(0);
    const outcomes = await inflight;
    assert.equal(outcomes.length, 1);
    assert.equal(outcomes[0].acked, true);
    await closing;

    // The acknowledgement survived the shutdown: reopening the same
    // database shows the delivery acked, never to be redelivered.
    reopened = createJobDispatcher({ path: dbPath, now, idGenerator });
    const acked = await reopened.listCallbacks({ principal: OWNER, jobId: "job-service-close-callback-1" });
    assert.equal(acked.length, 1);
    assert.equal(acked[0].status, "acked");
    assert.equal(acked[0].attempts, 1);
  } finally {
    if (!serviceClosed) await service.close();
    reopened?.close();
    rmSync(root, { recursive: true, force: true });
  }
});
