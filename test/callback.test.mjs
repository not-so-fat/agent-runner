// Focused checks for durable terminal callbacks and owner transfer.
//
// Three deterministic cases, doubles and virtual time only, no live service
// calls (the hook is an injected spawn double recording argv; the typed
// client runs over the in-memory fixture transport):
// (1) the hook exits 75, the dispatcher restarts on the same file, the same
//     delivery retries with backoff until exit 0, and the acknowledgement
//     survives another restart without redelivery;
// (2) a transfer during pending delivery retargets the retry to the new
//     wake target, the old owner loses status/cancel, a conflicting
//     (stale expected-owner) transfer fails — at the dispatcher (including
//     a transfer landing while the hook is in flight, whose late exit 0
//     must not ack the retargeted delivery, and a parked wait of the old
//     owner revoked by the transfer) and via the typed client + MCP
//     tools over the fixture (including a cross-grant idempotency
//     collision with the target owner);
// (3) every terminal state (completed, canceled, lost via lease-expiry
//     sweep) commits exactly one outbox delivery transactionally, no hook
//     configured means nothing is invoked, and deduped/late terminal
//     writes never create a second delivery.

import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import { createSubmitClient, OwnerAuthError, OwnerConflictError } from "../src/client.js";
import { createFixtureTransport } from "../src/fixture.js";
import { createMcpHandler } from "../src/mcp.js";
import { callbackArgv, computeCallbackBackoffMs } from "../src/callback.js";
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
const clone = (value) => structuredClone(value);

// Injected spawn double for the configured hook: records argv, exits with
// the queued codes in order (0 once the queue drains).
function fakeHook(exitCodes = []) {
  const calls = [];
  const queue = [...exitCodes];
  const spawn = (cmd, argv, opts) => {
    calls.push({ cmd, argv: [...argv], shell: opts?.shell });
    const code = queue.length > 0 ? queue.shift() : 0;
    const child = new EventEmitter();
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    queueMicrotask(() => child.emit("close", code, null));
    return child;
  };
  return { calls, spawn };
}

// Spawn double whose hook stays in flight until released: an invocation
// parks (no close event) until `release(code)`; `queueNext(code)` makes the
// next invocation exit immediately with that code.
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

// Dispatcher rig sharing one virtual clock and id counter across restarts
// on the same database file.
function rig(dbPath) {
  let t = NOW;
  let n = 0;
  return {
    now: () => t,
    tick(ms = 1_000) { t += ms; return t; },
    set(ms) { t = ms; },
    open({ hook = null, withHook = true } = {}) {
      return createJobDispatcher({
        path: dbPath,
        now: () => t,
        idGenerator: () => `id-${++n}`,
        callbackHook: withHook && hook ? "/hooks/wake" : null,
        callbackSpawn: hook?.spawn,
        callbackBaseMs: 1_000,
        callbackMaxMs: 30_000,
      });
    },
  };
}

function makeJob(id, idempotencyKey, ownerId) {
  const job = clone(GOLDEN_VECTORS.deckEditJob);
  job.id = id;
  job.idempotencyKey = idempotencyKey;
  job.owner = { kind: "deck", id: ownerId };
  job.createdAt = NOW;
  return job;
}

const isCode = (code) => (error) => error instanceof JobError && error.code === code;

async function submitClaimComplete(d, r, { job, wakeTarget, owner }) {
  await d.submit({ principal: owner, job, wakeTarget });
  await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
  r.tick();
  const claimed = await d.claimNext({ nodeId: "node-1" });
  r.tick();
  await d.complete({
    jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId,
    fencingToken: claimed.fencingToken, status: "completed", exitCode: 0,
  });
  return claimed;
}

test("hook exit 75 survives restart; retry acks at exit 0 and stays acked across another restart", async () => {
  // Hook contract units: opaque targets stay one argv entry, backoff doubles.
  assert.deepEqual(callbackArgv("wake target with spaces", "job-1"), ["wake target with spaces", "job-1"]);
  assert.deepEqual(callbackArgv({ ref: "wake://leader/1" }, "job-1"), ['{"ref":"wake://leader/1"}', "job-1"]);
  assert.equal(computeCallbackBackoffMs(1, { baseMs: 1_000 }), 1_000);
  assert.equal(computeCallbackBackoffMs(2, { baseMs: 1_000 }), 2_000);
  assert.equal(computeCallbackBackoffMs(9, { baseMs: 1_000, maxMs: 30_000 }), 30_000);

  const dir = mkdtempSync(join(tmpdir(), "agent-runner-callback-"));
  const dbPath = join(dir, "jobs.sqlite");
  const r = rig(dbPath);
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const job = makeJob("job-cb-restart", "idem-cb-restart", "owner-a");
  try {
    const hook75 = fakeHook([75]);
    const d = r.open({ hook: hook75 });
    const submitted = await d.submit({ principal: owner, job, wakeTarget: "wake-target-A" });
    assert.equal(submitted.status, "queued");
    assert.equal(submitted.wakeTarget, "wake-target-A");
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    r.tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    r.tick();
    await d.complete({
      jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, status: "completed", exitCode: 0,
    });

    const pending = await d.listCallbacks({ principal: owner, jobId: job.id });
    assert.equal(pending.length, 1);
    assert.equal(pending[0].status, "pending");
    assert.equal(pending[0].terminalStatus, "completed");
    assert.equal(pending[0].terminalSeq, 3);
    assert.equal(pending[0].runId, job.id);
    assert.equal(pending[0].wakeTarget, "wake-target-A");
    assert.equal(pending[0].attempts, 0);

    const tFail = r.now();
    const first = await d.dispatchCallbacks();
    assert.equal(first.length, 1);
    assert.equal(first[0].exitCode, 75);
    assert.equal(first[0].acked, false);
    assert.equal(first[0].attempts, 1);
    assert.equal(first[0].nextAttemptAt, tFail + 1_000);
    assert.deepEqual(hook75.calls, [
      { cmd: "/hooks/wake", argv: ["wake-target-A", "job-cb-restart"], shell: false },
    ]);

    // Not due yet at the same virtual instant: no second invocation.
    assert.deepEqual(await d.dispatchCallbacks(), []);
    assert.equal(hook75.calls.length, 1);
    const stillPending = await d.listCallbacks({ principal: owner, jobId: job.id });
    assert.equal(stillPending[0].status, "pending");
    assert.equal(stillPending[0].attempts, 1);
    assert.equal(stillPending[0].lastExitCode, 75);
    d.close();

    // Dispatcher restart on the same file: the same delivery is still
    // pending and retries once due; exit 0 acknowledges it.
    const hook0 = fakeHook([0]);
    const d2 = r.open({ hook: hook0 });
    try {
      assert.deepEqual(await d2.dispatchCallbacks(), [], "retry waits for its backoff instant");
      r.tick(1_000);
      const second = await d2.dispatchCallbacks();
      assert.equal(second.length, 1);
      assert.equal(second[0].exitCode, 0);
      assert.equal(second[0].acked, true);
      assert.equal(second[0].attempts, 2);
      assert.deepEqual(hook0.calls, [
        { cmd: "/hooks/wake", argv: ["wake-target-A", "job-cb-restart"], shell: false },
      ]);
      const acked = await d2.listCallbacks({ principal: owner, jobId: job.id });
      assert.equal(acked.length, 1);
      assert.equal(acked[0].status, "acked");
      assert.equal(acked[0].ackedAt, r.now());
    } finally {
      d2.close();
    }

    // Another restart: the acknowledgement persists — no redelivery.
    const hookNever = fakeHook([]);
    const d3 = r.open({ hook: hookNever });
    try {
      r.tick(60_000);
      assert.deepEqual(await d3.dispatchCallbacks(), []);
      assert.equal(hookNever.calls.length, 0);
      const acked = await d3.listCallbacks({ principal: owner, jobId: job.id });
      assert.equal(acked.length, 1);
      assert.equal(acked[0].status, "acked");
      assert.equal(acked[0].attempts, 2);
      assert.equal((await d3.status({ principal: owner, jobId: job.id })).status, "completed");
    } finally {
      d3.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("transfer during pending delivery retargets the retry; old owner loses access; conflicting transfer fails", async () => {
  const r = rig(":memory:");
  const hook = fakeHook([75, 0]);
  const d = r.open({ hook });
  const ownerA = { ownerId: "owner-a", sessionId: "s1" };
  const ownerB = { ownerId: "owner-b", sessionId: "s2" };
  const job = makeJob("job-cb-transfer", "idem-cb-transfer", "owner-a");
  try {
    await submitClaimComplete(d, r, { job, wakeTarget: "wake-old", owner: ownerA });
    const first = await d.dispatchCallbacks();
    assert.equal(first[0].acked, false);
    assert.deepEqual(hook.calls[0].argv, ["wake-old", "job-cb-transfer"]);

    const moved = await d.transferOwnership({
      principal: ownerA, jobId: job.id,
      newOwnerId: "owner-b", expectedOwnerId: "owner-a", wakeTarget: "wake-new",
    });
    assert.equal(moved.ownerId, "owner-b");
    assert.equal(moved.previousOwnerId, "owner-a");
    assert.equal(moved.wakeTarget, "wake-new");
    assert.equal(moved.retargeted, 1);
    assert.equal(moved.job.owner.id, "owner-b");

    // Old owner loses status/cancel/retarget and sees no deliveries.
    await assert.rejects(d.status({ principal: ownerA, jobId: job.id }), isCode("forbidden"));
    await assert.rejects(d.cancel({ principal: ownerA, jobId: job.id }), isCode("forbidden"));
    await assert.rejects(
      d.retargetCallback({ principal: ownerA, jobId: job.id, wakeTarget: "wake-stolen" }),
      isCode("forbidden"),
    );
    assert.deepEqual(await d.listCallbacks({ principal: ownerA, jobId: job.id }), []);
    assert.deepEqual(await d.list({ principal: ownerA }), []);

    // New owner sees the job and its pending delivery at the new target.
    const held = await d.status({ principal: ownerB, jobId: job.id });
    assert.equal(held.ownerId, "owner-b");
    assert.equal(held.wakeTarget, "wake-new");
    const pending = await d.listCallbacks({ principal: ownerB, jobId: job.id });
    assert.equal(pending.length, 1);
    assert.equal(pending[0].wakeTarget, "wake-new");

    // Conflicting transfers fail: stale expected owner (CAS) and a repeat
    // by the dispossessed old owner (authorization).
    await assert.rejects(
      d.transferOwnership({
        principal: ownerB, jobId: job.id,
        newOwnerId: "owner-c", expectedOwnerId: "owner-a",
      }),
      isCode("owner_conflict"),
    );
    await assert.rejects(
      d.transferOwnership({ principal: ownerA, jobId: job.id, newOwnerId: "owner-b", expectedOwnerId: "owner-a" }),
      isCode("forbidden"),
    );

    // The retry after backoff goes to the new target and acknowledges.
    r.tick(1_000);
    const second = await d.dispatchCallbacks();
    assert.equal(second.length, 1);
    assert.equal(second[0].acked, true);
    assert.deepEqual(hook.calls[1].argv, ["wake-new", "job-cb-transfer"]);
    assert.equal(hook.calls.length, 2);
    const acked = await d.listCallbacks({ principal: ownerB, jobId: job.id });
    assert.equal(acked[0].status, "acked");
    assert.equal(acked[0].wakeTarget, "wake-new");

    // Transfer/retarget append no job events: the stream is unchanged.
    const events = await d.readEvents({ principal: ownerB, jobId: job.id, afterSeq: 0 });
    assert.deepEqual(events.events.map((e) => e.seq), [1, 2, 3]);
  } finally {
    d.close();
  }

  // In-flight boundary: a transfer that lands while the hook is running
  // retargets the pending delivery; the old target's late exit 0 must not
  // acknowledge it — the new owner still receives the delivery.
  const r2 = rig(":memory:");
  const deferred = deferredHook();
  const d2 = r2.open({ hook: deferred });
  const jobInflight = makeJob("job-cb-inflight", "idem-cb-inflight", "owner-a");
  try {
    await submitClaimComplete(d2, r2, { job: jobInflight, wakeTarget: "wake-old", owner: ownerA });
    const inflight = d2.dispatchCallbacks();
    // Pump microtasks until the hook is parked in flight (deterministic:
    // the dispatch chain and spawn double use no timers or real clock).
    for (let i = 0; i < 100 && !deferred.isParked(); i += 1) await Promise.resolve();
    assert.equal(deferred.isParked(), true, "hook invocation is in flight");
    assert.deepEqual(deferred.calls, [
      { cmd: "/hooks/wake", argv: ["wake-old", "job-cb-inflight"], shell: false },
    ]);
    const movedInflight = await d2.transferOwnership({
      principal: ownerA, jobId: jobInflight.id,
      newOwnerId: "owner-b", expectedOwnerId: "owner-a", wakeTarget: "wake-new",
    });
    assert.equal(movedInflight.retargeted, 1);
    await assert.rejects(d2.status({ principal: ownerA, jobId: jobInflight.id }), isCode("forbidden"));
    deferred.release(0);
    const firstInflight = await inflight;
    assert.equal(firstInflight.length, 1);
    assert.equal(firstInflight[0].exitCode, 0);
    assert.equal(
      firstInflight[0].acked, false,
      "old-target exit 0 must not ack the retargeted delivery",
    );
    assert.equal(firstInflight[0].wakeTarget, "wake-old");
    const stillPending = await d2.listCallbacks({ principal: ownerB, jobId: jobInflight.id });
    assert.equal(stillPending.length, 1);
    assert.equal(stillPending[0].status, "pending");
    assert.equal(stillPending[0].wakeTarget, "wake-new");
    assert.equal(stillPending[0].attempts, 0);
    assert.equal(stillPending[0].lastExitCode, null);
    // The next dispatch delivers to the new target and acknowledges.
    deferred.queueNext(0);
    const secondInflight = await d2.dispatchCallbacks();
    assert.equal(secondInflight.length, 1);
    assert.equal(secondInflight[0].acked, true);
    assert.equal(secondInflight[0].wakeTarget, "wake-new");
    assert.deepEqual(deferred.calls[1].argv, ["wake-new", "job-cb-inflight"]);
    const ackedInflight = await d2.listCallbacks({ principal: ownerB, jobId: jobInflight.id });
    assert.equal(ackedInflight[0].status, "acked");
    assert.equal(ackedInflight[0].attempts, 1);

    // Same boundary on the failure path: a late exit 75 to the old target
    // must not count against (or back off) the retargeted delivery.
    const jobInflightFail = makeJob("job-cb-inflight-fail", "idem-cb-inflight-fail", "owner-b");
    await submitClaimComplete(d2, r2, { job: jobInflightFail, wakeTarget: "wake-old", owner: ownerB });
    const inflightFail = d2.dispatchCallbacks();
    for (let i = 0; i < 100 && !deferred.isParked(); i += 1) await Promise.resolve();
    assert.equal(deferred.isParked(), true, "hook invocation is in flight");
    assert.deepEqual(deferred.calls[2].argv, ["wake-old", "job-cb-inflight-fail"]);
    await d2.retargetCallback({ principal: ownerB, jobId: jobInflightFail.id, wakeTarget: "wake-new" });
    deferred.release(75);
    const firstFail = await inflightFail;
    assert.equal(firstFail.length, 1);
    assert.equal(firstFail[0].exitCode, 75);
    assert.equal(firstFail[0].acked, false);
    const pendingFail = await d2.listCallbacks({ principal: ownerB, jobId: jobInflightFail.id });
    assert.equal(pendingFail[0].status, "pending");
    assert.equal(pendingFail[0].wakeTarget, "wake-new");
    assert.equal(pendingFail[0].attempts, 0);
    assert.equal(pendingFail[0].lastExitCode, null);
    deferred.queueNext(0);
    const secondFail = await d2.dispatchCallbacks();
    assert.equal(secondFail.length, 1);
    assert.equal(secondFail[0].acked, true);
    assert.deepEqual(deferred.calls[3].argv, ["wake-new", "job-cb-inflight-fail"]);
    const ackedFail = await d2.listCallbacks({ principal: ownerB, jobId: jobInflightFail.id });
    assert.equal(ackedFail[0].status, "acked");
    assert.equal(ackedFail[0].attempts, 1);

    // Same boundary across an A->B->A round trip: the target value at
    // release time equals the attempted value, but the retargets bumped
    // target_version, so the late exit 0 still must not ack — the
    // delivery retries (to the same value, now at the new version).
    const ownerC = { ownerId: "owner-c", sessionId: "s3" };
    const jobInflightBack = makeJob("job-cb-inflight-back", "idem-cb-inflight-back", "owner-b");
    await submitClaimComplete(d2, r2, { job: jobInflightBack, wakeTarget: "wake-old", owner: ownerB });
    const inflightBack = d2.dispatchCallbacks();
    for (let i = 0; i < 100 && !deferred.isParked(); i += 1) await Promise.resolve();
    assert.equal(deferred.isParked(), true, "hook invocation is in flight");
    assert.deepEqual(deferred.calls[4].argv, ["wake-old", "job-cb-inflight-back"]);
    const beforeBack = await d2.listCallbacks({ principal: ownerB, jobId: jobInflightBack.id });
    assert.equal(beforeBack[0].targetVersion, 0);
    const movedBack1 = await d2.transferOwnership({
      principal: ownerB, jobId: jobInflightBack.id,
      newOwnerId: "owner-c", expectedOwnerId: "owner-b", wakeTarget: "wake-new",
    });
    assert.equal(movedBack1.retargeted, 1);
    const movedBack2 = await d2.transferOwnership({
      principal: ownerC, jobId: jobInflightBack.id,
      newOwnerId: "owner-b", expectedOwnerId: "owner-c", wakeTarget: "wake-old",
    });
    assert.equal(movedBack2.retargeted, 1);
    deferred.release(0);
    const firstBack = await inflightBack;
    assert.equal(firstBack.length, 1);
    assert.equal(firstBack[0].exitCode, 0);
    assert.equal(
      firstBack[0].acked, false,
      "exit 0 after an A->B->A retarget must not ack (version moved)",
    );
    const pendingBack = await d2.listCallbacks({ principal: ownerB, jobId: jobInflightBack.id });
    assert.equal(pendingBack[0].status, "pending");
    assert.equal(pendingBack[0].wakeTarget, "wake-old");
    assert.equal(pendingBack[0].targetVersion, 2);
    assert.equal(pendingBack[0].attempts, 0);
    deferred.queueNext(0);
    const secondBack = await d2.dispatchCallbacks();
    assert.equal(secondBack.length, 1);
    assert.equal(secondBack[0].acked, true);
    assert.deepEqual(deferred.calls[5].argv, ["wake-old", "job-cb-inflight-back"]);
    const ackedBack = await d2.listCallbacks({ principal: ownerB, jobId: jobInflightBack.id });
    assert.equal(ackedBack[0].status, "acked");
    assert.equal(ackedBack[0].attempts, 1);
  } finally {
    d2.close();
  }

  // Pending-wait boundary: owner A's parked wait on the running job must
  // be revoked by the transfer itself (forbidden, immediately), not
  // woken by the worker's later terminal with the terminal event. The
  // new owner's parked wait resolves with that terminal.
  const r3 = rig(":memory:");
  const d3 = r3.open({ withHook: false });
  const jobWait = makeJob("job-cb-wait-transfer", "idem-cb-wait-transfer", "owner-a");
  try {
    await d3.submit({ principal: ownerA, job: jobWait, wakeTarget: "wake-wait" });
    await d3.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    r3.tick();
    const claimedWait = await d3.claimNext({ nodeId: "node-1" });
    let waitOutcome = null;
    const parkedWait = d3.wait({ principal: ownerA, jobId: jobWait.id, afterSeq: 2 });
    parkedWait.then(
      (value) => { waitOutcome = { value }; },
      (error) => { waitOutcome = { error }; },
    );
    for (let i = 0; i < 10; i += 1) await Promise.resolve();
    assert.equal(waitOutcome, null, "owner A's wait is parked on the running job");
    await d3.transferOwnership({
      principal: ownerA, jobId: jobWait.id,
      newOwnerId: "owner-b", expectedOwnerId: "owner-a",
    });
    for (let i = 0; i < 50 && waitOutcome === null; i += 1) await Promise.resolve();
    assert.ok(
      waitOutcome?.error instanceof JobError && waitOutcome.error.code === "forbidden",
      "parked wait is revoked with forbidden as soon as the transfer commits",
    );
    const ownerWait = d3.wait({ principal: ownerB, jobId: jobWait.id, afterSeq: 2 });
    r3.tick();
    await d3.complete({
      jobId: jobWait.id, nodeId: "node-1", attemptId: claimedWait.attemptId,
      fencingToken: claimedWait.fencingToken, status: "completed", exitCode: 0,
    });
    const woken = await ownerWait;
    assert.equal(woken.status, "completed");
    assert.deepEqual(woken.events.map((e) => [e.seq, e.kind]), [[3, "terminal"]]);
  } finally {
    d3.close();
  }

  // The same boundaries through the typed client (and MCP) over the fixture.
  const now = () => NOW;
  const otherGrant = {
    ...clone(GOLDEN_VECTORS.deckEditGrant),
    id: "grant-other-1",
    subject: { kind: "deck", id: "owner-other" },
    reference: "grant-ref-other-1",
  };
  const fx = createFixtureTransport({ now, additionalGrants: [otherGrant] });
  const clientA = createSubmitClient({ transport: fx, now, grant: clone(GOLDEN_VECTORS.deckEditGrant) });
  const clientJob = { ...clone(GOLDEN_VECTORS.deckEditJob), id: "job-cb-client", idempotencyKey: "idem-cb-client" };
  await clientA.submit(clientJob, { wakeTarget: "wake-client-old" });
  const moved = await clientA.transfer(clientJob.id, {
    newOwnerId: "owner-other", wakeTarget: "wake-client-new",
  });
  assert.equal(moved.ownerId, "owner-other");
  assert.equal(moved.previousOwnerId, "owner-deck-1");
  assert.equal(moved.wakeTarget, "wake-client-new");
  assert.equal(moved.runId, "job-cb-client");
  await assert.rejects(clientA.status(clientJob.id), OwnerAuthError);
  await assert.rejects(clientA.cancel(clientJob.id), OwnerAuthError);

  const clientB = createSubmitClient({ transport: fx, now, grant: clone(otherGrant) });
  assert.equal((await clientB.status(clientJob.id)).wakeTarget, "wake-client-new");
  await assert.rejects(
    clientB.transfer(clientJob.id, { newOwnerId: "owner-deck-1", expectedOwnerId: "owner-deck-1" }),
    (error) => error instanceof OwnerConflictError && error.code === "owner_conflict",
  );
  const retargeted = await clientB.retargetCallback(clientJob.id, { wakeTarget: "wake-client-newer" });
  assert.equal(retargeted.wakeTarget, "wake-client-newer");
  assert.equal((await clientB.status(clientJob.id)).wakeTarget, "wake-client-newer");

  const mcp = createMcpHandler({ client: clientB });
  const mcpRetarget = await mcp.handle({
    jsonrpc: "2.0", id: 1, method: "tools/call",
    params: { name: "retarget_job_callback", arguments: { jobId: clientJob.id, wakeTarget: "wake-via-mcp" } },
  });
  assert.equal(mcpRetarget.result.isError, false);
  assert.equal(mcpRetarget.result.structuredContent.wakeTarget, "wake-via-mcp");
  const mcpConflict = await mcp.handle({
    jsonrpc: "2.0", id: 2, method: "tools/call",
    params: {
      name: "transfer_job",
      arguments: { jobId: clientJob.id, newOwnerId: "owner-deck-1", expectedOwnerId: "owner-deck-1" },
    },
  });
  assert.equal(mcpConflict.result.isError, true);
  assert.equal(JSON.parse(mcpConflict.result.content[0].text).error.code, "owner_conflict");

  // Cross-grant idempotency collision: owner-other already holds the same
  // key under its own grant, so transferring A's job with that key to
  // owner-other conflicts (the production boundary is owner+key, grant
  // aside) and A keeps the job and its wake target.
  const collideJobA = {
    ...clone(GOLDEN_VECTORS.deckEditJob),
    id: "job-cb-collide-a", idempotencyKey: "idem-cb-collide",
  };
  const collideJobB = {
    ...clone(GOLDEN_VECTORS.deckEditJob),
    id: "job-cb-collide-b", idempotencyKey: "idem-cb-collide",
    owner: { kind: "deck", id: "owner-other" }, grantId: "grant-other-1",
  };
  await clientA.submit(collideJobA, { wakeTarget: "wake-collide-a" });
  await clientB.submit(collideJobB, { wakeTarget: "wake-collide-b" });
  await assert.rejects(
    clientA.transfer(collideJobA.id, { newOwnerId: "owner-other" }),
    (error) => error instanceof OwnerConflictError && error.code === "owner_conflict",
  );
  assert.equal((await clientA.status(collideJobA.id)).wakeTarget, "wake-collide-a");
  assert.equal((await clientB.status(collideJobB.id)).wakeTarget, "wake-collide-b");
  clientA.close();
  clientB.close();
  await fx.close();
});

test("completed, canceled and lost each commit exactly one delivery; no configured hook invokes nothing", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-callback-states-"));
  const dbPath = join(dir, "jobs.sqlite");
  const r = rig(dbPath);
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const spy = fakeHook([]);
  const d = r.open({ hook: spy, withHook: false });
  try {
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });

    // completed via the fenced worker terminal hook.
    const jobDone = makeJob("job-cb-complete", "idem-cb-complete", "owner-a");
    await submitClaimComplete(d, r, { job: jobDone, wakeTarget: "wake-1", owner });

    // canceled via owner cancel before any claim; wake target defaults to
    // the job callback ref.
    const jobCancel = makeJob("job-cb-cancel", "idem-cb-cancel", "owner-a");
    await d.submit({ principal: owner, job: jobCancel });
    r.tick();
    const canceled = await d.cancel({ principal: owner, jobId: jobCancel.id });
    assert.equal(canceled.status, "canceled");

    // lost via lease-expiry sweep at exactly the lease boundary.
    const jobLost = makeJob("job-cb-lost", "idem-cb-lost", "owner-a");
    await d.submit({ principal: owner, job: jobLost, wakeTarget: "wake-3" });
    r.tick();
    const claimedLost = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimedLost.jobId, jobLost.id);
    r.set(claimedLost.leaseExpiresAt);
    const swept = await d.sweepExpiredLeases();
    assert.deepEqual(swept.map((s) => [s.jobId, s.status]), [["job-cb-lost", "lost"]]);
    assert.equal(swept[0].event.payload.status, "lost");

    const byJob = new Map();
    for (const id of [jobDone.id, jobCancel.id, jobLost.id]) {
      const rows = await d.listCallbacks({ principal: owner, jobId: id });
      assert.equal(rows.length, 1, `exactly one delivery for ${id}`);
      byJob.set(id, rows[0]);
    }
    assert.equal(byJob.get(jobDone.id).terminalStatus, "completed");
    assert.equal(byJob.get(jobDone.id).wakeTarget, "wake-1");
    assert.equal(byJob.get(jobCancel.id).terminalStatus, "canceled");
    assert.equal(byJob.get(jobCancel.id).wakeTarget, GOLDEN_VECTORS.deckEditJob.callback.ref);
    assert.equal(byJob.get(jobLost.id).terminalStatus, "lost");
    assert.equal(byJob.get(jobLost.id).wakeTarget, "wake-3");
    for (const row of byJob.values()) {
      assert.equal(row.status, "pending");
      assert.equal(row.runId, row.jobId);
    }

    // Only the configured hook is ever invoked: none configured, no calls.
    assert.deepEqual(await d.dispatchCallbacks(), []);
    assert.equal(spy.calls.length, 0);

    // Deduplicated cancel and late worker writes create no second delivery.
    const again = await d.cancel({ principal: owner, jobId: jobCancel.id });
    assert.equal(again.deduplicated, true);
    await assert.rejects(
      d.complete({
        jobId: jobLost.id, nodeId: "node-1", attemptId: claimedLost.attemptId,
        fencingToken: claimedLost.fencingToken, status: "completed", exitCode: 0,
      }),
      isCode("already_terminal"),
    );
    for (const id of [jobDone.id, jobCancel.id, jobLost.id]) {
      assert.equal((await d.listCallbacks({ principal: owner, jobId: id })).length, 1);
    }
  } finally {
    d.close();
  }

  // Reopen with a hook: all three pending deliveries acknowledge exactly
  // once each, with wake target and run id as separate argv entries.
  const hook0 = fakeHook([0, 0, 0]);
  const d2 = r.open({ hook: hook0 });
  try {
    const outcomes = await d2.dispatchCallbacks();
    assert.equal(outcomes.length, 3);
    assert.ok(outcomes.every((o) => o.acked && o.exitCode === 0));
    const argvPairs = hook0.calls.map((c) => c.argv).sort();
    assert.deepEqual(argvPairs, [
      ["wake-1", "job-cb-complete"],
      ["wake-3", "job-cb-lost"],
      [GOLDEN_VECTORS.deckEditJob.callback.ref, "job-cb-cancel"],
    ].sort());
    for (const call of hook0.calls) {
      assert.equal(call.cmd, "/hooks/wake");
      assert.equal(call.argv.length, 2);
      assert.equal(call.shell, false);
    }
    assert.equal((await d2.listCallbacks({ principal: owner, status: "acked" })).length, 3);
    assert.deepEqual(await d2.listCallbacks({ principal: owner, status: "pending" }), []);
    assert.deepEqual(await d2.dispatchCallbacks(), [], "acked deliveries never redeliver");
    assert.equal(hook0.calls.length, 3);
  } finally {
    d2.close();
  }
  rmSync(dir, { recursive: true, force: true });
});
