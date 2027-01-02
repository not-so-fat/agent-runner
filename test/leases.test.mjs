// Focused checks for pull-node registration and lease expiry (NOT-1270).
//
// Three deterministic cases, doubles and virtual time only, no live
// service calls: (1) single-use enrolment tokens issue identity-bound
// credentials — issuance requires an authenticated principal, reuse,
// wrong-node and removed-credential calls fail, (2) a draining node
// stops new claims while its current fence finishes, with the 15s
// heartbeat snapshot (OS, labels, free CPU/RAM/slots, load, CLI
// login/account) renewing the 180s lease — and the drain survives a 180s
// offline sweep plus heartbeat until explicitly undrained, (3) at
// exactly 180s without a heartbeat the node goes offline and its job is
// lost exactly once — late completion is rejected, partial logs are
// retained, and the lost job is never auto-retried.

import { test } from "node:test";
import assert from "node:assert/strict";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import {
  HEARTBEAT_INTERVAL_MS,
  LEASE_MS,
  STALE_AFTER_MS,
  createPullNode,
} from "../src/leases.js";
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
const OWNER = { ownerId: "owner-a", sessionId: "s1" };

function harness() {
  let t = NOW;
  let n = 0;
  const dispatcher = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
  return {
    dispatcher,
    tick(ms = 1_000) { t += ms; return t; },
    now: () => t,
  };
}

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

const isCode = (code) => (error) => error instanceof JobError && error.code === code;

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

const flush = () => new Promise((resolve) => setImmediate(resolve));

test("single-use enrolment issues an identity-bound credential; reuse and removed credentials fail", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    await d.submit({ principal: OWNER, job: makeJob("job-lease-1", "idem-lease-1") });

    // Enrolment-token issuance is authenticated: the API route rejects an
    // unauthenticated caller and a direct caller presenting an invalid
    // principal; an authenticated principal issues successfully.
    const unauthenticated = await d.handle({
      method: "POST", path: "/enrolments", body: { nodeId: "node-evil-1" },
    });
    assert.equal(unauthenticated.status, 401);
    assert.equal(unauthenticated.body.error, "unauthenticated");
    await assert.rejects(
      d.createEnrolmentToken({ principal: {}, nodeId: "node-evil-1" }),
      isCode("unauthenticated"),
    );
    const issued = await d.handle({
      method: "POST", path: "/enrolments", principal: OWNER, body: { nodeId: "node-vps-1" },
    });
    assert.equal(issued.status, 201);
    assert.equal(typeof issued.body.enrolmentToken, "string");

    const token1 = await d.createEnrolmentToken({ nodeId: "node-vps-1" });
    const enrolled1 = await d.enrolNodeWithToken({
      enrolmentToken: token1.enrolmentToken,
      nodeId: "node-vps-1",
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { pool: "local-vps" },
      os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const credential1 = enrolled1.credential;
    assert.equal(typeof credential1, "string");
    assert.ok(credential1.length > 0);
    assert.equal(enrolled1.state, "active");
    assert.equal(enrolled1.kind, "local-vps");
    assert.equal(enrolled1.credentialBound, true);
    // The raw credential is returned once and never stored on the record.
    const record1 = await d.getNode({ nodeId: "node-vps-1" });
    assert.equal(record1.credential, undefined);
    assert.ok(!JSON.stringify(record1).includes(credential1));

    // Reusing the consumed enrolment token fails, for any nodeId.
    await assert.rejects(
      d.enrolNodeWithToken({
        enrolmentToken: token1.enrolmentToken, nodeId: "node-vps-1",
        capabilities: ["read", "write"], capacity: { totalWeight: 10, availableWeight: 10 },
      }),
      isCode("enrolment_reused"),
    );
    await assert.rejects(
      d.enrolNodeWithToken({
        enrolmentToken: token1.enrolmentToken, nodeId: "node-vps-2",
        capabilities: ["read", "write"], capacity: { totalWeight: 10, availableWeight: 10 },
      }),
      isCode("enrolment_reused"),
    );
    // A fresh token is bound to its nodeId.
    const token2 = await d.createEnrolmentToken({ nodeId: "node-vps-2" });
    await assert.rejects(
      d.enrolNodeWithToken({
        enrolmentToken: token2.enrolmentToken, nodeId: "node-vps-1",
        capabilities: ["read", "write"], capacity: { totalWeight: 10, availableWeight: 10 },
      }),
      isCode("enrolment_invalid"),
    );
    const enrolled2 = await d.enrolNodeWithToken({
      enrolmentToken: token2.enrolmentToken, nodeId: "node-vps-2",
      capabilities: ["read", "write"], capacity: { totalWeight: 10, availableWeight: 10 },
    });
    const credential2 = enrolled2.credential;
    assert.notEqual(credential2, credential1);

    // Only the bound credential authorizes heartbeat and outbound claim.
    await assert.rejects(d.heartbeatNode({ nodeId: "node-vps-1" }), isCode("unauthorized"));
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-vps-1", credential: credential2 }),
      isCode("unauthorized"),
    );
    assert.equal((await d.heartbeatNode({ nodeId: "node-vps-1", credential: credential1 })).state, "active");
    await assert.rejects(d.claimNext({ nodeId: "node-vps-1", credential: credential2 }), isCode("unauthorized"));
    await assert.rejects(d.claimNext({ nodeId: "node-vps-2", credential: credential1 }), isCode("unauthorized"));
    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential: credential1 });
    assert.equal(claimed.jobId, "job-lease-1");
    assert.equal(claimed.lease.expiresAt - claimed.lease.acquiredAt, LEASE_MS);

    // Removing the node revokes its credential: heartbeat, claim and
    // legacy re-enrolment all fail, and the running job is lost once.
    const removed = await d.removeNode({ nodeId: "node-vps-1", credential: credential1 });
    assert.equal(removed.state, "removed");
    assert.deepEqual(removed.lostJobIds, ["job-lease-1"]);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "removed");
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-vps-1", credential: credential1 }),
      isCode("unauthorized"),
    );
    await assert.rejects(
      d.claimNext({ nodeId: "node-vps-1", credential: credential1 }),
      isCode("unauthorized"),
    );
    await assert.rejects(
      d.enrollNode({ nodeId: "node-vps-1", capabilities: ["read", "write"] }),
      isCode("unauthorized"),
    );
    const lostStatus = await d.status({ principal: OWNER, jobId: "job-lease-1" });
    assert.equal(lostStatus.status, "lost");

    // A removed node can enrol again under a fresh single-use token; the
    // old credential stays invalid.
    const enrolled1b = await enrolBoundNode(d, "node-vps-1");
    assert.equal(enrolled1b.state, "active");
    assert.notEqual(enrolled1b.credential, credential1);
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-vps-1", credential: credential1 }),
      isCode("unauthorized"),
    );

    // An expired enrolment token cannot be used (boundary: now >= expiry).
    const expiring = await d.createEnrolmentToken({ nodeId: "node-vps-9", ttlMs: 1_000 });
    tick(1_000);
    await assert.rejects(
      d.enrolNodeWithToken({
        enrolmentToken: expiring.enrolmentToken, nodeId: "node-vps-9",
        capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
      }),
      isCode("enrolment_expired"),
    );
  } finally {
    d.close();
  }
});

test("drain stops claims and allows the current fence to finish; heartbeat snapshot renews the lease", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    // Fake scheduler: capture the heartbeat loop instead of real timers.
    let scheduled = null;
    let cleared = null;
    const fakeHandle = { id: "fake-timer" };
    const token = await d.createEnrolmentToken({ nodeId: "node-vps-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-vps-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        capacity: { totalWeight: 10, availableWeight: 10 },
        runnerVersion: PROTOCOL_VERSION,
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      },
      snapshot: () => ({
        os: "linux/x64",
        labels: { pool: "local-vps", region: "test" },
        capacity: { totalWeight: 10, availableWeight: 7 },
        freeCpu: 2.5,
        freeRamMb: 4096,
        freeSlots: 2,
        load: 0.75,
        cliLogin: "ci-user",
        cliAccount: "acct-ci",
      }),
      setIntervalFn: (cb, ms) => { scheduled = { cb, ms }; return fakeHandle; },
      clearIntervalFn: (handle) => { cleared = handle; },
    });
    const enrolled = await pull.enrol();
    assert.equal(enrolled.state, "active");
    assert.equal(typeof pull.credential, "string");

    pull.start();
    assert.equal(scheduled.ms, HEARTBEAT_INTERVAL_MS);
    assert.equal(HEARTBEAT_INTERVAL_MS, 15_000);
    scheduled.cb();
    await flush();
    const afterBeat = await d.getNode({ nodeId: "node-vps-1" });
    assert.equal(afterBeat.os, "linux/x64");
    assert.deepEqual(afterBeat.labels, { pool: "local-vps", region: "test" });
    assert.equal(afterBeat.freeCpu, 2.5);
    assert.equal(afterBeat.freeRamMb, 4096);
    assert.equal(afterBeat.freeSlots, 2);
    assert.equal(afterBeat.load, 0.75);
    assert.equal(afterBeat.cliLogin, "ci-user");
    assert.equal(afterBeat.cliAccount, "acct-ci");
    pull.stop();
    assert.equal(cleared, fakeHandle);

    await d.submit({ principal: OWNER, job: makeJob("job-drain-1", "idem-drain-1") });
    await d.submit({ principal: OWNER, job: makeJob("job-drain-2", "idem-drain-2") });

    // Outbound claim acquires a 180s fenced lease for job-drain-1.
    const claimed = await pull.claimNext();
    assert.equal(claimed.jobId, "job-drain-1");
    assert.equal(claimed.lease.expiresAt - claimed.lease.acquiredAt, LEASE_MS);
    assert.deepEqual(pull.runningJobIds, ["job-drain-1"]);

    // The next 15s heartbeat renews the reported job's lease.
    tick(HEARTBEAT_INTERVAL_MS);
    const beaten = await pull.heartbeatNow();
    assert.deepEqual(beaten.renewedJobIds, ["job-drain-1"]);
    const held = await d.status({ principal: OWNER, jobId: "job-drain-1" });
    assert.equal(held.leaseExpiresAt, claimed.lease.expiresAt + HEARTBEAT_INTERVAL_MS);

    // Drain: no new claims, heartbeats keep the drain, current fence ends.
    const drained = await d.drainNode({ nodeId: "node-vps-1", credential: pull.credential });
    assert.equal(drained.state, "draining");
    assert.equal(drained.draining, true);
    await assert.rejects(pull.claimNext(), isCode("node_unavailable"));
    await pull.heartbeatNow();
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "draining");

    const fence = {
      jobId: "job-drain-1", nodeId: "node-vps-1", credential: pull.credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    await d.appendLog({ ...fence, stream: "stdout", text: "finishing under drain\n" });
    const completed = await pull.complete({ ...fence, status: "completed", exitCode: 0 });
    assert.equal(completed.status, "completed");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-drain-1" })).status, "completed");

    // Still draining afterwards: the second job stays queued, unclaimed.
    await assert.rejects(pull.claimNext(), isCode("node_unavailable"));
    assert.equal((await d.status({ principal: OWNER, jobId: "job-drain-2" })).status, "queued");

    // The drain survives 180s of silence: the sweep marks the node offline
    // (flag retained), the heartbeat back revives it as draining — not
    // active — and claims stay refused with the queued job untouched.
    tick(STALE_AFTER_MS);
    const swept = await d.expireStaleNodes();
    assert.deepEqual(swept.offlineNodeIds, ["node-vps-1"]);
    assert.deepEqual(swept.lostJobIds, []);
    const offline = await d.getNode({ nodeId: "node-vps-1" });
    assert.equal(offline.state, "offline");
    assert.equal(offline.draining, true);
    await pull.heartbeatNow();
    const revived = await d.getNode({ nodeId: "node-vps-1" });
    assert.equal(revived.state, "draining");
    assert.equal(revived.draining, true);
    await assert.rejects(pull.claimNext(), isCode("node_unavailable"));
    assert.equal((await d.status({ principal: OWNER, jobId: "job-drain-2" })).status, "queued");

    // Only an explicit undrain clears it; claims then resume.
    const undrained = await d.undrainNode({ nodeId: "node-vps-1", credential: pull.credential });
    assert.equal(undrained.state, "active");
    assert.equal(undrained.draining, false);
    const claimed2 = await pull.claimNext();
    assert.equal(claimed2.jobId, "job-drain-2");
  } finally {
    d.close();
  }
});

test("at 180s without heartbeat the node goes offline and its job is lost exactly once, never retried", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    assert.equal(STALE_AFTER_MS, 180_000);
    assert.equal(LEASE_MS, 180_000);
    const enrolled1 = await enrolBoundNode(d, "node-vps-1");
    const enrolled2 = await enrolBoundNode(d, "node-vps-2");
    await d.submit({ principal: OWNER, job: makeJob("job-lost-1", "idem-lost-1") });

    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential: enrolled1.credential });
    assert.equal(claimed.jobId, "job-lost-1");
    const fence = {
      jobId: "job-lost-1", nodeId: "node-vps-1", credential: enrolled1.credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    await d.appendLog({ ...fence, stream: "stdout", text: "partial output\n" });

    // Last heartbeat at t0; leases renew to t0 + 180s.
    tick(HEARTBEAT_INTERVAL_MS);
    await d.heartbeatNode({
      nodeId: "node-vps-1", credential: enrolled1.credential, runningJobIds: ["job-lost-1"],
    });

    // Move past the dispatcher's one-stale-window restart grace, then
    // heartbeat node-vps-1 again (inside its still-valid lease) so its
    // silence below is measured from a fresh heartbeat (node-vps-2
    // never beats after enrolment).
    tick(STALE_AFTER_MS - HEARTBEAT_INTERVAL_MS);
    await d.heartbeatNode({
      nodeId: "node-vps-1", credential: enrolled1.credential, runningJobIds: ["job-lost-1"],
    });

    // 179s of node-vps-1 silence: still online, job still running.
    tick(STALE_AFTER_MS - 1_000);
    const early = await d.expireStaleNodes();
    assert.deepEqual(early.offlineNodeIds, ["node-vps-2"]);
    assert.deepEqual(early.lostJobIds, []);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "active");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-lost-1" })).status, "running");

    // Exactly 180s of silence: offline + lost, at the boundary.
    tick(1_000);
    const swept = await d.expireStaleNodes();
    assert.deepEqual(swept.offlineNodeIds, ["node-vps-1"]);
    assert.deepEqual(swept.lostJobIds, ["job-lost-1"]);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "offline");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-lost-1" })).status, "lost");

    // Exactly once: a repeat sweep appends nothing and loses nothing.
    const again = await d.expireStaleNodes();
    assert.deepEqual(again.offlineNodeIds, []);
    assert.deepEqual(again.lostJobIds, []);
    const events = await d.readEvents({ principal: OWNER, jobId: "job-lost-1", afterSeq: 0 });
    assert.deepEqual(events.events.map((e) => e.seq), [1, 2, 3, 4]);
    const terminals = events.events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "lost");
    assert.equal(terminals[0].payload.reason, "node heartbeat expired");
    // Partial logs are retained ahead of the terminal record.
    assert.equal(events.events[2].kind, "log");
    assert.equal(events.events[2].payload.text, "partial output\n");

    // Late worker writes under the old fence are rejected.
    await assert.rejects(d.complete({ ...fence, status: "completed", exitCode: 0 }), isCode("already_terminal"));
    await assert.rejects(
      d.appendLog({ ...fence, stream: "stdout", text: "late\n" }),
      isCode("already_terminal"),
    );

    // Never auto-retried: a revived second node claims nothing (the lost
    // job is not requeued), resume refuses, and the terminal stands.
    await d.heartbeatNode({ nodeId: "node-vps-2", credential: enrolled2.credential });
    assert.equal(await d.claimNext({ nodeId: "node-vps-2", credential: enrolled2.credential }), null);
    await assert.rejects(d.resume({ principal: OWNER, jobId: "job-lost-1" }), isCode("already_terminal"));
    assert.equal((await d.status({ principal: OWNER, jobId: "job-lost-1" })).status, "lost");
  } finally {
    d.close();
  }
});


test("Cursor claim waiting for a workspace lock survives beyond the original lease", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const nodeId = "node-vps-1";
    const { credential } = await enrolBoundNode(d, nodeId);
    const reserved = [];
    const pull = createPullNode({
      dispatcher: d, nodeId, credential,
      snapshot: () => ({ runningJobIds: reserved }),
    });
    for (const id of ["cursor-holder", "cursor-waiter"]) {
      await d.submit({ principal: OWNER, job: { ...makeJob(id), clientId: "cursor" } });
      assert.equal((await pull.claimNext()).jobId, id);
    }
    // Only the lock holder has reached the unit launcher's budget.reserve.
    reserved.push("cursor-holder");
    for (let elapsed = 0; elapsed <= LEASE_MS; elapsed += HEARTBEAT_INTERVAL_MS) {
      tick(HEARTBEAT_INTERVAL_MS);
      await pull.heartbeatNow();
      await d.expireStaleNodes();
    }
    assert.equal((await d.status({ principal: OWNER, jobId: "cursor-waiter" })).status, "running");
    reserved.push("cursor-waiter");
    assert.deepEqual((await pull.heartbeatNow()).renewedJobIds, reserved);
  } finally {
    d.close();
  }
});

test("a node silent for 90s keeps its running job; silence beyond 180s loses it (NOT-2007)", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const { credential } = await enrolBoundNode(d, "node-vps-1");
    await d.submit({ principal: OWNER, job: makeJob("job-slow-node-1", "idem-slow-node-1") });
    const claimed = await d.claimNext({ nodeId: "node-vps-1", credential });
    assert.equal(claimed.jobId, "job-slow-node-1");
    assert.equal(claimed.lease.expiresAt - claimed.lease.acquiredAt, 180_000);

    tick(HEARTBEAT_INTERVAL_MS);
    await d.heartbeatNode({ nodeId: "node-vps-1", credential, runningJobIds: ["job-slow-node-1"] });
    // Past the dispatcher's restart grace, heartbeat again inside the
    // still-valid lease so the silence below starts from a fresh beat.
    tick(STALE_AFTER_MS - HEARTBEAT_INTERVAL_MS);
    await d.heartbeatNode({ nodeId: "node-vps-1", credential, runningJobIds: ["job-slow-node-1"] });

    // 90s of silence (the busy-node / slow-dispatcher incident window):
    // the node stays active and the job keeps running.
    tick(90_000);
    const at90 = await d.expireStaleNodes();
    assert.deepEqual(at90.offlineNodeIds, []);
    assert.deepEqual(at90.lostJobIds, []);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "active");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-slow-node-1" })).status, "running");

    // Beyond 180s of silence the job is lost.
    tick(90_001);
    const at180plus = await d.expireStaleNodes();
    assert.deepEqual(at180plus.offlineNodeIds, ["node-vps-1"]);
    assert.deepEqual(at180plus.lostJobIds, ["job-slow-node-1"]);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-slow-node-1" })).status, "lost");
  } finally {
    d.close();
  }
});

test("heartbeat log line: failed and over-5s heartbeats log time, duration, blocked and error; a normal one does not (NOT-2007)", async () => {
  const T0 = 1_700_000_000_000;
  let nowT = T0;
  let mode = "ok";
  const lines = [];
  const dispatcher = {
    async heartbeatNode() {
      if (mode === "slow") nowT += 6_000;
      if (mode === "fail") { nowT += 20; throw new Error("boom"); }
      return { state: "active" };
    },
    async claimNext() { return null; },
  };
  let tickFn = null;
  const pull = createPullNode({
    dispatcher, nodeId: "node-log-1", credential: "cred-log",
    heartbeatIntervalMs: 15_000,
    setIntervalFn: (fn) => { tickFn = fn; return { unref() {} }; },
    clearIntervalFn: () => {},
    snapshot: () => {
      if (mode === "prep-fail") { nowT += 20; return { runningJobIds: 42 }; }
      if (mode === "getter-fail") {
        nowT += 30;
        return { get os() { throw new Error("snapshot-boom"); } };
      }
      return {};
    },
    log: (line) => lines.push(line),
    now: () => nowT,
  });
  const iso = (ms) => new Date(ms).toISOString();
  try {
    pull.start();
    const due1 = T0 + 15_000;
    const due2 = due1 + 15_000;
    const due3 = due2 + 15_000;
    const due4 = due3 + 15_000;
    const due5 = due4 + 15_000;
    const due6 = due5 + 15_000;

    // Normal heartbeat: no log line.
    nowT = due1; mode = "ok"; tickFn(); await flush(); await flush();
    assert.deepEqual(lines, []);

    // Slow heartbeat (6s): one line with due time, duration and blocked.
    nowT = due2; mode = "slow"; tickFn(); await flush(); await flush();
    assert.equal(lines.length, 1);
    assert.match(lines[0], new RegExp(`heartbeat slow at ${iso(due2)} durationMs=6000 blockedMs=0`));
    assert.doesNotMatch(lines[0], /error=/);

    // Failed heartbeat: one line carrying the error.
    nowT = due3; mode = "fail"; tickFn(); await flush(); await flush();
    assert.equal(lines.length, 2);
    assert.match(lines[1], new RegExp(`heartbeat failed at ${iso(due3)} durationMs=20 blockedMs=0 error=boom`));

    // Late start (main thread blocked 7s past the due time): measured
    // from when it was due, so it logs with the blocked duration.
    nowT = due4 + 7_000; mode = "ok"; tickFn(); await flush(); await flush();
    assert.equal(lines.length, 3);
    assert.match(lines[2], new RegExp(`heartbeat slow at ${iso(due4)} durationMs=7000 blockedMs=7000`));

    // Failure while preparing the snapshot (runningJobIds spread of a
    // non-iterable): the failure line is still logged, with the error.
    nowT = due5; mode = "prep-fail"; tickFn(); await flush(); await flush();
    assert.equal(lines.length, 4);
    assert.match(lines[3], new RegExp(`heartbeat failed at ${iso(due5)} durationMs=20 blockedMs=20 error=.*not iterable`));

    // Failure inside pickSnapshot (a throwing snapshot getter): also
    // logged as a failed heartbeat, never a bare rejection.
    nowT = due6; mode = "getter-fail"; tickFn(); await flush(); await flush();
    assert.equal(lines.length, 5);
    assert.match(lines[4], new RegExp(`heartbeat failed at ${iso(due6)} durationMs=30 blockedMs=30 error=snapshot-boom`));
  } finally {
    pull.stop();
  }
});
