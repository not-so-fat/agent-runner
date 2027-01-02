// Focused checks for the durable fenced job queue (src/jobs.js).
//
// Deterministic cases, doubles and virtual time only, no live service
// calls: (1) repeat submit across a restart yields the one queued ID, claim
// selection is serialized, and cursor wait delivers just later events,
// (2) an expired lease and an incomplete fence fail stale_fence, and cancel
// commits one terminal record despite a late worker write,
// (3) owner boundaries: another session of the owner can read/cancel, a
// different owner fails, and resume targets only the recorded node or
// returns node_unavailable,
// (4) a cancel that commits between resume's pre-check and its transaction
// is not resurrected: resume rechecks the row loaded inside the transaction.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  GOLDEN_VECTORS,
  PROTOCOL_VERSION,
  validateEvent,
  validateEventSequence,
  validateJobStatus,
} from "../src/protocol.js";
import { EventEmitter } from "node:events";

import { createJobDispatcher, JobError } from "../src/jobs.js";
import { startDispatcherService } from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { discoverLocalCapabilities } from "../src/adapters.js";

// Compatible node report: eligibility's first gate is unconditional,
// so fixture nodes enrol with a capability report and the current
// runnerVersion (all runtimes signed in via env keys).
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

function harness(path = ":memory:", options = {}) {
  let t = NOW;
  let n = 0;
  const dispatcher = createJobDispatcher({
    path,
    now: () => t,
    idGenerator: () => `id-${++n}`,
    ...options,
  });
  seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
  return {
    dispatcher,
    tick(ms = 1_000) { t += ms; return t; },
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

test("repeat submit across restart yields one queued ID; cursor wait delivers just later events", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-jobs-"));
  const dbPath = join(dir, "jobs.sqlite");
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const job = makeJob("job-restart-1", "idem-restart-1", "owner-a");
  try {
    const first = harness(dbPath);
    const submitted = await first.dispatcher.submit({
      principal: owner, job, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
    });
    assert.equal(submitted.id, "job-restart-1");
    assert.equal(submitted.jobId, submitted.id);
    assert.equal(submitted.status, "queued");
    assert.equal(submitted.deduplicated, false);
    assert.equal(submitted.originalNodeId, null);
    assert.deepEqual(validateJobStatus(submitted.snapshot), { ok: true, errors: [] });

    const repeated = await first.dispatcher.submit({ principal: owner, job });
    assert.equal(repeated.id, submitted.id);
    assert.equal(repeated.deduplicated, true);
    assert.equal((await first.dispatcher.list({ principal: owner })).length, 1);
    await first.dispatcher.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    first.dispatcher.close();

    // Restart on the same SQLite file: the same owner/key still resolves to
    // the one queued job — no second row, no new ID.
    const second = harness(dbPath);
    try {
      const afterRestart = await second.dispatcher.submit({ principal: owner, job });
      assert.equal(afterRestart.id, "job-restart-1");
      assert.equal(afterRestart.deduplicated, true);
      assert.equal(afterRestart.status, "queued");
      assert.equal((await second.dispatcher.list({ principal: owner })).length, 1);

      // Executor selection is serialized: two concurrent claims, one job.
      const [claimA, claimB] = await Promise.all([
        second.dispatcher.claimNext({ nodeId: "node-1" }),
        second.dispatcher.claimNext({ nodeId: "node-1" }),
      ]);
      const claims = [claimA, claimB].filter(Boolean);
      assert.equal(claims.length, 1);
      const claimed = claims[0];
      assert.equal(claimed.originalNodeId, "node-1");
      assert.equal(claimed.nodeId, "node-1");
      assert.equal(claimed.status, "running");
      assert.equal(claimed.fencingToken, 2);
      assert.equal(claimed.claim.lease.fencingToken, 2);
      assert.equal(await second.dispatcher.claimNext({ nodeId: "node-1" }), null);

      // Cursor reads/wait replay nothing at or before the cursor.
      const replay = await second.dispatcher.readEvents({ principal: owner, jobId: job.id, afterSeq: 1 });
      assert.deepEqual(replay.events.map((e) => e.seq), [2]);

      second.tick();
      const waiting = second.dispatcher.wait({ principal: owner, jobId: job.id, afterSeq: 2 });
      await second.dispatcher.appendLog({
        jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken, stream: "stdout", text: "hello\n",
      });
      const waited = await waiting;
      assert.deepEqual(waited.events.map((e) => e.seq), [3]);
      assert.equal(waited.events[0].kind, "log");
      assert.equal(waited.events[0].payload.text, "hello\n");

      second.tick();
      await second.dispatcher.appendArtifact({
        jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken, artifactRef: "artifact-restart-1",
      });
      const later = await second.dispatcher.wait({ principal: owner, jobId: job.id, cursor: waited.cursor });
      assert.deepEqual(later.events.map((e) => e.seq), [4]);
      assert.equal(later.events[0].kind, "artifact");

      // A timed wait past the last event resolves empty (job still running).
      const none = await second.dispatcher.wait({ principal: owner, jobId: job.id, cursor: later.cursor, timeoutMs: 25 });
      assert.deepEqual(none.events, []);
      assert.equal(none.status, "running");

      // Repeated timed waits on a still-running job each resolve empty; the
      // timeout path removes its own waiter (the private `#waiters` set is
      // not directly assertable), and a fresh waiter still receives the
      // next notified event afterwards.
      for (let i = 0; i < 5; i++) {
        const timedOut = await second.dispatcher.wait({ principal: owner, jobId: job.id, cursor: later.cursor, timeoutMs: 10 });
        assert.deepEqual(timedOut.events, []);
        assert.equal(timedOut.status, "running");
      }

      // Malformed cursors are validation failures (400 via the loopback
      // handler), never a bare TypeError escaping `handle`.
      for (const bad of ["not-a-cursor", "v2.abc", "v1.!!!"]) {
        await assert.rejects(second.dispatcher.readEvents({ principal: owner, jobId: job.id, cursor: bad }), isCode("validation"));
        await assert.rejects(
          second.dispatcher.wait({ principal: owner, jobId: job.id, cursor: bad, timeoutMs: 5 }),
          isCode("validation"),
        );
        const badViaHandle = await second.dispatcher.handle({
          method: "GET", path: `/jobs/${job.id}/events`,
          query: { cursor: bad, wait: "1", timeoutMs: "5" }, principal: owner,
        });
        assert.equal(badViaHandle.status, 400);
        assert.equal(badViaHandle.body.error, "validation");
      }

      second.tick();
      const afterTimeouts = second.dispatcher.wait({ principal: owner, jobId: job.id, afterSeq: 4 });
      await second.dispatcher.appendLog({
        jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken, stream: "stdout", text: "after-timeouts\n",
      });
      const delivered = await afterTimeouts;
      assert.deepEqual(delivered.events.map((e) => e.seq), [5]);
      assert.equal(delivered.events[0].payload.text, "after-timeouts\n");

      const all = await second.dispatcher.readEvents({ principal: owner, jobId: job.id, afterSeq: 0 });
      assert.deepEqual(all.events.map((e) => e.seq), [1, 2, 3, 4, 5]);
      assert.deepEqual(validateEventSequence(all.events), { ok: true, errors: [] });
      for (const event of all.events) assert.deepEqual(validateEvent(event), { ok: true, errors: [] });
    } finally {
      second.dispatcher.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("cancel commits one terminal record despite a late worker write", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const owner = { ownerId: "owner-a", sessionId: "s1" };
    const job = makeJob("job-cancel-1", "idem-cancel-1", "owner-a");
    await d.submit({ principal: owner, job });
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    const fence = {
      jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };

    // A writer with the wrong fence fails before cancel too.
    await assert.rejects(d.appendLog({ ...fence, fencingToken: 99, stream: "stdout", text: "stale\n" }), isCode("stale_fence"));

    // The persisted lease bounds match the lease the claim handed out.
    assert.equal(claimed.leaseAcquiredAt, claimed.lease.acquiredAt);
    assert.equal(claimed.leaseExpiresAt, claimed.lease.expiresAt);

    // The full fence is required: omitting the node, the attempt or the
    // token fails stale_fence before any mutation, even though every
    // presented part matches the current holder.
    await assert.rejects(
      d.complete({ jobId: job.id, attemptId: claimed.attemptId, fencingToken: claimed.fencingToken, status: "completed", exitCode: 0 }),
      isCode("stale_fence"),
    );
    await assert.rejects(
      d.appendLog({ jobId: job.id, nodeId: "node-1", fencingToken: claimed.fencingToken, stream: "stdout", text: "no-attempt\n" }),
      isCode("stale_fence"),
    );
    await assert.rejects(
      d.appendArtifact({ jobId: job.id, nodeId: "node-1", attemptId: claimed.attemptId, artifactRef: "artifact-no-token" }),
      isCode("stale_fence"),
    );

    // At lease expiry (`now >= expiresAt`, the protocol boundary) the old
    // holder is fenced out even with token, node and attempt all matching:
    // no event is appended and no terminal record is committed.
    tick(180_000); // exactly to the claim's expiresAt (default lease 180_000 ms)
    await assert.rejects(d.appendLog({ ...fence, stream: "stdout", text: "too-late\n" }), isCode("stale_fence"));
    await assert.rejects(d.complete({ ...fence, status: "completed", exitCode: 0 }), isCode("stale_fence"));
    assert.equal((await d.status({ principal: owner, jobId: job.id })).status, "running");

    tick();
    const canceled = await d.cancel({ principal: owner, jobId: job.id, reason: "canceled by owner" });
    assert.equal(canceled.status, "canceled");
    assert.equal(canceled.event.kind, "terminal");
    assert.equal(canceled.event.payload.status, "canceled");

    // Late worker writes with the pre-cancel fence cannot overwrite it.
    await assert.rejects(d.appendLog({ ...fence, stream: "stdout", text: "late\n" }), isCode("already_terminal"));
    await assert.rejects(d.complete({ ...fence, status: "completed", exitCode: 0 }), isCode("already_terminal"));

    // Exactly one terminal record exists, and a repeat cancel adds none.
    tick();
    const again = await d.cancel({ principal: owner, jobId: job.id });
    assert.equal(again.deduplicated, true);
    assert.equal(again.status, "canceled");
    const all = await d.readEvents({ principal: owner, jobId: job.id, afterSeq: 0 });
    const terminals = all.events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "canceled");
    assert.deepEqual(all.events.map((e) => e.seq), [1, 2, 3]);

    const snapshot = (await d.status({ principal: owner, jobId: job.id })).snapshot;
    assert.equal(snapshot.status, "canceled");
    assert.deepEqual(validateJobStatus(snapshot), { ok: true, errors: [] });
  } finally {
    d.close();
  }
});

test("another session of the owner can read/cancel, a different owner fails, resume targets only the recorded node", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const session1 = { ownerId: "owner-a", sessionId: "s1" };
    const session2 = { ownerId: "owner-a", sessionId: "s2" };
    const stranger = { ownerId: "owner-b", sessionId: "s9" };
    const job = makeJob("job-owner-1", "idem-owner-1", "owner-a");
    await d.submit({ principal: session1, job });
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    await d.enrollNode({ nodeId: "node-2", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });

    // Another session of the same owner reads fine; a different owner fails.
    assert.equal((await d.status({ principal: session2, jobId: job.id })).status, "queued");
    assert.equal((await d.list({ principal: session2 })).length, 1);
    assert.deepEqual((await d.readEvents({ principal: session2, jobId: job.id })).events.map((e) => e.seq), [1]);
    await assert.rejects(d.status({ principal: stranger, jobId: job.id }), isCode("forbidden"));
    await assert.rejects(d.readEvents({ principal: stranger, jobId: job.id }), isCode("forbidden"));
    await assert.rejects(d.cancel({ principal: stranger, jobId: job.id }), isCode("forbidden"));
    await assert.rejects(d.resume({ principal: stranger, jobId: job.id }), isCode("forbidden"));
    assert.deepEqual(await d.list({ principal: stranger }), []);
    assert.deepEqual(
      await d.handle({ method: "GET", path: `/jobs/${job.id}`, principal: stranger }),
      { status: 403, body: { error: "forbidden", message: `owner owner-b may not access job ${job.id}` } },
    );

    // Claim records node-1 as the original node.
    tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed.originalNodeId, "node-1");

    // Recorded node down: resume returns node_unavailable (direct and via
    // the loopback handler) even though node-2 is available, and the job
    // stays assigned to node-1.
    await d.setNodeAvailable("node-1", false);
    await assert.rejects(d.resume({ principal: session2, jobId: job.id }), isCode("node_unavailable"));
    const unavailable = await d.handle({ method: "POST", path: `/jobs/${job.id}/resume`, principal: session2 });
    assert.equal(unavailable.status, 409);
    assert.equal(unavailable.body.error, "node_unavailable");
    const held = await d.status({ principal: session1, jobId: job.id });
    assert.equal(held.nodeId, "node-1");
    assert.equal(held.status, "running");

    // Recorded node back: resume targets only node-1 under a fresh fence.
    await d.setNodeAvailable("node-1", true);
    tick();
    const resumed = await d.resume({ principal: session2, jobId: job.id });
    assert.equal(resumed.nodeId, "node-1");
    assert.equal(resumed.originalNodeId, "node-1");
    assert.equal(resumed.currentNodeId, "node-1");
    assert.equal(resumed.fencingToken, claimed.fencingToken + 1);
    assert.notEqual(resumed.attemptId, claimed.attemptId);
    // Resume persists fresh lease bounds for the new holder.
    assert.ok(resumed.leaseExpiresAt > claimed.leaseExpiresAt);

    // The other session of the owner can cancel; the stranger still cannot.
    tick();
    const canceled = await d.cancel({ principal: session2, jobId: job.id });
    assert.equal(canceled.status, "canceled");
    await assert.rejects(d.cancel({ principal: stranger, jobId: job.id }), isCode("forbidden"));
  } finally {
    d.close();
  }
});

test("resume does not resurrect a job canceled between its pre-check and transaction", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const owner = { ownerId: "owner-a", sessionId: "s1" };
    const job = makeJob("job-resume-race-1", "idem-resume-race-1", "owner-a");
    await d.submit({ principal: owner, job });
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed.status, "running");
    assert.equal(claimed.originalNodeId, "node-1");

    // Simulate the concurrent cancel deterministically: resume() snapshots
    // the running row, then reads the principal's owner id before opening
    // its transaction. This getter commits the cancel at exactly that
    // point — after resume's snapshot, before its BEGIN IMMEDIATE — the
    // same interleaving two connections can produce.
    let raced = null;
    let fired = false;
    const racingPrincipal = {
      get ownerId() {
        if (!fired) {
          fired = true;
          raced = d.cancel({ principal: owner, jobId: job.id, reason: "canceled concurrently" });
        }
        return "owner-a";
      },
    };
    await assert.rejects(d.resume({ principal: racingPrincipal, jobId: job.id }), isCode("already_terminal"));
    assert.equal(fired, true);
    const canceled = await raced;
    assert.equal(canceled.status, "canceled");

    // The terminal record stands: no status event after it, the cancel's
    // fencing token is untouched, and exactly one terminal exists.
    const held = await d.status({ principal: owner, jobId: job.id });
    assert.equal(held.status, "canceled");
    assert.equal(held.fencingToken, canceled.fencingToken);
    const all = await d.readEvents({ principal: owner, jobId: job.id, afterSeq: 0 });
    assert.deepEqual(all.events.map((e) => e.seq), [1, 2, 3]);
    assert.equal(all.events.filter((e) => e.kind === "terminal").length, 1);
    assert.equal(all.events[2].kind, "terminal");
    assert.equal(all.events[2].payload.status, "canceled");
  } finally {
    d.close();
  }
});

test("releaseClaim returns a claimed job to queued with the wait reason, no terminal/callback, and it can be reclaimed", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  const reason = "awaiting memory: slice headroom 2000000000 bytes below the 2147483648-byte floor";
  try {
    await d.submit({ principal: owner, job: makeJob("job-rel-1", "idem-rel-1", "owner-a") });
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed.status, "running");

    // A stale fence cannot release the claim.
    await assert.rejects(
      d.releaseClaim({
        jobId: claimed.jobId, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken + 9, reason,
      }),
      isCode("stale_fence"),
    );

    tick();
    const released = await d.releaseClaim({
      jobId: claimed.jobId, nodeId: "node-1", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, reason,
    });
    assert.equal(released.status, "queued");
    assert.equal(released.snapshot.status, "queued");
    assert.match(released.snapshot.reason, /awaiting memory: slice headroom 2000000000 bytes below the 2147483648-byte floor/);
    assert.deepEqual(validateJobStatus(released.snapshot), { ok: true, errors: [] });
    assert.equal(released.nodeId, null);
    assert.equal(released.leaseId, null);

    const events = (await d.readEvents({ principal: owner, jobId: claimed.jobId })).events;
    assert.deepEqual(
      events.map((e) => `${e.kind}:${e.payload.status}`),
      ["status:queued", "status:running", "status:queued"],
    );
    assert.equal(events.filter((e) => e.kind === "terminal").length, 0, "no terminal event on release");
    assert.deepEqual(await d.listCallbacks({ principal: owner }), [], "no wake queued on release");

    // A late worker write under the released fence fails stale.
    await assert.rejects(
      d.appendLog({
        jobId: claimed.jobId, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken, stream: "stdout", text: "late\n",
      }),
      isCode("stale_fence"),
    );

    // The same job is reclaimable (queue order kept) and completable.
    const reclaimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(reclaimed.jobId, claimed.jobId);
    assert.ok(reclaimed.fencingToken > claimed.fencingToken);
    tick();
    const done = await d.complete({
      jobId: reclaimed.jobId, nodeId: "node-1", attemptId: reclaimed.attemptId,
      fencingToken: reclaimed.fencingToken, status: "completed", exitCode: 0,
    });
    assert.equal(done.status, "completed");

    // A terminal job cannot be released back to queued.
    await assert.rejects(
      d.releaseClaim({
        jobId: reclaimed.jobId, nodeId: "node-1", attemptId: reclaimed.attemptId,
        fencingToken: reclaimed.fencingToken, reason,
      }),
      isCode("already_terminal"),
    );
  } finally {
    d.close();
  }
});

test("upgrade removes legacy node columns and job limits without losing queued work", async () => {
  const { DatabaseSync } = await import("node:sqlite");
  const dir = mkdtempSync(join(tmpdir(), "runner-upgrade-"));
  const path = join(dir, "jobs.sqlite");
  const principal = { ownerId: "owner-a", sessionId: "s1" };
  const job = makeJob("job-old", "idem-old", principal.ownerId);
  try {
    const first = harness(path).dispatcher;
    await first.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    await first.submit({ principal, job });
    first.close();
    const db = new DatabaseSync(path);
    const stored = JSON.parse(db.prepare("SELECT job_json FROM jobs").get().job_json);
    assert.equal("weight" in stored, false);
    assert.equal("constraints" in stored, false, "stored job carries no retired constraints field");
    db.exec("ALTER TABLE nodes ADD COLUMN total_weight REAL; ALTER TABLE nodes ADD COLUMN available_weight REAL");
    db.prepare("UPDATE jobs SET job_json = ?").run(JSON.stringify(stored));
    db.close();
    const next = harness(path).dispatcher;
    try {
      const claim = await next.claimNext({ nodeId: "node-1" });
      assert.equal(claim.jobId, job.id);
      assert.deepEqual(claim.job, stored);
    } finally { next.close(); }
    const reopened = new DatabaseSync(path);
    assert.ok(reopened.prepare("PRAGMA table_info(nodes)").all().every(({ name }) => !name.endsWith("_weight")));
    reopened.close();
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

// -- least-busy claim assignment (NOT-1451) ---------------------------------

function portableJob(id, placement = { remote: true }) {
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: "edit",
    deckId: GOLDEN_VECTORS.deckEditJob.deckId,
    workspace: {
      repository: "not-so-fat/agent-runner",
      ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    },
    prompt: "Run on any capable node.",
    wakeTarget: `wake-${id}`,
    placement,
  };
}

async function enrollVpsAndMac(d) {
  await d.enrollNode({
    nodeId: "node-vps", capabilities: ["read", "write"], labels: { host: "vps" },
    runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
  await d.enrollNode({
    nodeId: "node-mac", capabilities: ["read", "write"], labels: { host: "mac" },
    runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
}

test("least busy first: a busier VPS node skips a portable job its idle Mac node can run", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    // Two VPS-pinned fillers give the VPS node two running jobs (a
    // portable filler could not be claimed by the VPS first: the idle
    // Mac would win it, which is the behaviour under test).
    for (const id of ["filler-vps-1", "filler-vps-2"]) {
      await d.submit({ principal: owner, job: portableJob(id, { host: "vps" }) });
      tick();
      const filler = await d.claimNext({ nodeId: "node-vps" });
      assert.equal(filler.jobId, id, `${id} runs on the VPS node`);
    }
    const target = portableJob("portable-least-busy");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "the VPS node (2 running) skips to the idle Mac node");
    const claimed = await d.claimNext({ nodeId: "node-mac" });
    assert.equal(claimed.jobId, target.id, "the Mac node (0 running) gets the job");
  } finally { d.close(); }
});

test("tie-break: with equal headroom ranking the stable node ID gets the job (no host preference)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    const target = portableJob("portable-tie");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "equal ranking: the higher node ID yields, whatever the host");
    const claimed = await d.claimNext({ nodeId: "node-mac" });
    assert.equal(claimed.jobId, target.id, "equal ranking: the lowest node ID wins");
  } finally { d.close(); }
});

test("tie-break: with equal counts on the dispatcher host the lowest node ID gets the job", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    for (const nodeId of ["node-b", "node-a"]) {
      await d.enrollNode({
        nodeId, capabilities: ["read", "write"], labels: { host: "vps" },
        runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      });
    }
    const target = portableJob("portable-tie-id", { host: "vps" });
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "equal counts: the higher node ID yields");
    const claimed = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed.jobId, target.id, "equal counts: the lowest node ID wins");
  } finally { d.close(); }
});

test("least busy first: with the Mac node offline the VPS node gets the portable job at once", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    const target = portableJob("portable-mac-offline");
    await d.submit({ principal: owner, job: target });
    await d.setNodeAvailable("node-mac", false);
    tick();
    const claimed = await d.claimNext({ nodeId: "node-vps" });
    assert.equal(claimed.jobId, target.id, "an offline Mac node does not hold the job back");
  } finally { d.close(); }
});

test("least busy first: queue age never bypasses ranking at 30s or 10min — the idle peer still wins", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    const target = portableJob("portable-aged");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "fresh job: the idle Mac node wins the tie");
    tick(30_000);
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "queued 30000 ms: still no elapsed-time bypass");
    tick(570_000);
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "queued 600000 ms: the least-loaded peer still wins");
    const claimed = await d.claimNext({ nodeId: "node-mac" });
    assert.equal(claimed.jobId, target.id, "the winning peer claims the aged job");
  } finally { d.close(); }
});

// -- headroom admission & placement (NOT-1728) ------------------------------

function headroomSample(observedAt, overrides = {}) {
  return {
    contract: "runner.fleet.headroom.v1",
    observedAt,
    load1: 0.8,
    cpuCount: 4,
    availableMemoryMiB: 4096,
    swapUsedMiB: 0,
    runningJobIds: [],
    accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
    ...overrides,
  };
}

async function enrollHeadroomNode(d, nodeId, host, sample) {
  await d.enrollNode({
    nodeId, capabilities: ["read", "write"], labels: { host },
    runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    headroom: sample,
  });
}

test("headroom placement: least loaded eligible peer wins immediately in both load directions and poll orders, aged 30s and 10min, offline/incompatible peers ignored", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    // Mac lightly loaded (0.4/8 = 0.05/core), VPS busy (7.2/4 = 1.8/core).
    await enrollHeadroomNode(d, "node-mac", "mac", headroomSample(now, { load1: 0.4, cpuCount: 8, availableMemoryMiB: 16384 }));
    await enrollHeadroomNode(d, "node-vps", "vps", headroomSample(now, { load1: 7.2, cpuCount: 4, availableMemoryMiB: 2048 }));
    // An offline node and an incompatible node with the lightest samples
    // must never hold or win the job.
    await enrollHeadroomNode(d, "node-off", "mac", headroomSample(now, { load1: 0, cpuCount: 16, availableMemoryMiB: 32768 }));
    await d.setNodeAvailable("node-off", false);
    await d.enrollNode({
      nodeId: "node-incompat", capabilities: ["read", "write"], labels: { host: "mac" },
      headroom: headroomSample(now, { load1: 0, cpuCount: 16, availableMemoryMiB: 32768 }),
    });

    // Direction 1: poll the VPS first, at fresh age and again after the
    // old 30s bypass window — the Mac (least loaded) wins every time.
    const job1 = portableJob("headroom-job-1");
    await d.submit({ principal: owner, job: job1 });
    now = tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "busy VPS yields to the least-loaded Mac");
    assert.equal((await d.claimNext({ nodeId: "node-mac" }))?.jobId, job1.id, "Mac wins immediately");

    // Reverse the loads: VPS becomes the idle peer (0.2/4 = 0.05/core),
    // Mac saturates (14.4/8 = 1.8/core). Poll order reversed too.
    now = tick();
    await d.heartbeatNode({ nodeId: "node-vps", headroom: headroomSample(now, { load1: 0.2, cpuCount: 4, availableMemoryMiB: 2048 }) });
    await d.heartbeatNode({ nodeId: "node-mac", headroom: headroomSample(now, { load1: 14.4, cpuCount: 8, availableMemoryMiB: 16384 }) });
    const job2 = portableJob("headroom-job-2");
    await d.submit({ principal: owner, job: job2 });
    now = tick();
    assert.equal(await d.claimNext({ nodeId: "node-mac" }), null, "now-busy Mac yields");
    assert.equal((await d.claimNext({ nodeId: "node-vps" }))?.jobId, job2.id, "idle VPS wins immediately — a healthy VPS can win");

    // Aged queue: submit, wait 30s, refresh samples, poll the loser
    // first — still no bypass. Then 10 minutes the same.
    const job3 = portableJob("headroom-job-3");
    await d.submit({ principal: owner, job: job3 });
    now = tick(30_000);
    await d.heartbeatNode({ nodeId: "node-vps", headroom: headroomSample(now, { load1: 0.2, cpuCount: 4 }) });
    await d.heartbeatNode({ nodeId: "node-mac", headroom: headroomSample(now, { load1: 14.4, cpuCount: 8 }) });
    assert.equal(await d.claimNext({ nodeId: "node-mac" }), null, "at 30s queued the least-loaded VPS still wins");
    now = tick(570_000);
    await d.heartbeatNode({ nodeId: "node-vps", headroom: headroomSample(now, { load1: 0.2, cpuCount: 4 }) });
    await d.heartbeatNode({ nodeId: "node-mac", headroom: headroomSample(now, { load1: 14.4, cpuCount: 8 }) });
    assert.equal(await d.claimNext({ nodeId: "node-mac" }), null, "at 10min queued the least-loaded VPS still wins");
    assert.equal((await d.claimNext({ nodeId: "node-vps" }))?.jobId, job3.id, "aged job runs once on the winner");
  } finally { d.close(); }
});

test("headroom boundaries: equality admits on memory/load/swap, epsilon beyond refuses with the job queued and no attempt burned, recovery launches once", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    // Exactly at every light-default boundary: 512 MiB available,
    // loadPerCore 4 (16/4), swap 8192 MiB. Equality admits.
    await enrollHeadroomNode(d, "node-1", "vps", headroomSample(now, {
      load1: 16, cpuCount: 4, availableMemoryMiB: 512, swapUsedMiB: 8192,
    }));
    const job = portableJob("headroom-boundary", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed?.jobId, job.id, "boundary equality admits");
    // Release it back (as a local refusal would), then cross each
    // boundary in turn: the job stays queued, never claimed again.
    await d.releaseClaim({
      jobId: claimed.jobId, nodeId: "node-1", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, reason: "awaiting headroom: test release",
    });
    const runningEventsBefore = (await d.readEvents({ principal: owner, jobId: job.id }))
      .events.filter((e) => e.payload?.status === "running").length;
    for (const beyond of [
      { availableMemoryMiB: 511 },
      { load1: 16.04 }, // 4.01/core
      { swapUsedMiB: 8193 },
    ]) {
      now = tick();
      await d.heartbeatNode({
        nodeId: "node-1",
        headroom: headroomSample(now, {
          load1: 16, cpuCount: 4, availableMemoryMiB: 512, swapUsedMiB: 8192, ...beyond,
        }),
      });
      assert.equal(await d.claimNext({ nodeId: "node-1" }), null, `beyond boundary refuses: ${JSON.stringify(beyond)}`);
      const status = await d.status({ principal: owner, jobId: job.id });
      assert.equal(status.status, "queued", "job stays queued while every node is full");
    }
    const runningEventsAfter = (await d.readEvents({ principal: owner, jobId: job.id }))
      .events.filter((e) => e.payload?.status === "running").length;
    assert.equal(runningEventsAfter, runningEventsBefore, "refusals burned no claim attempts");

    // Recovery: a fresh healthy sample launches the same ID once.
    now = tick();
    await d.heartbeatNode({ nodeId: "node-1", headroom: headroomSample(now, { load1: 0.4, cpuCount: 4, availableMemoryMiB: 4096, swapUsedMiB: 0 }) });
    const recovered = await d.claimNext({ nodeId: "node-1" });
    assert.equal(recovered?.jobId, job.id, "same job ID launches on recovery");
  } finally { d.close(); }
});

test("headroom stricter VPS profile: a sample's own per-node limits refuse what light defaults admit", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-vps", "vps", headroomSample(now, {
      load1: 0.8, cpuCount: 4, availableMemoryMiB: 768, swapUsedMiB: 512,
      limits: { minAvailableMemoryMiB: 1024, maxLoadPerCore: 1.5, maxSwapUsedMiB: 1024 },
    }));
    const job = portableJob("headroom-vps-profile", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "768 MiB passes the light floor but not the node's stricter VPS limits");
    const status = await d.status({ principal: owner, jobId: job.id });
    assert.equal(status.status, "queued");
    assert.match(status.reason ?? status.snapshot?.reason ?? "", /headroom/);
  } finally { d.close(); }
});

test("headroom: a refused unpinned job runs on a healthy peer exactly once (first-claim stamp does not pin it)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 3.6, cpuCount: 4 }));
    const job = portableJob("headroom-unpinned-refused", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    const claimed = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed?.jobId, job.id, "least-loaded node-a claims first");
    assert.equal(claimed.originalNodeId, "node-a", "first claim stamps the claiming node");
    // Last-second local pressure refuses before spawn and releases the
    // claim. The stamp is not a pin for an ordinary portable job: the
    // same job must run on the peer that now has headroom.
    await d.releaseClaim({
      jobId: claimed.jobId, nodeId: "node-a", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, reason: "awaiting headroom: available memory 128 MiB below minimum 512 MiB",
    });
    now = tick();
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 16, cpuCount: 4, availableMemoryMiB: 128 }) });
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    const peerClaim = await d.claimNext({ nodeId: "node-b" });
    assert.equal(peerClaim?.jobId, job.id, "refused unpinned job migrates to the healthy peer");
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "and runs exactly once");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "the saturated node cannot also take it");
  } finally { d.close(); }
});

test("headroom: a refused job carrying a resumeSessionId (the ordinary deck-job shape) still runs on a healthy peer", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 3.6, cpuCount: 4 }));
    // Most submitted deck jobs carry a resumeSessionId. Eligibility
    // never reads it as a node pin and this job has never run
    // anywhere, so a pre-launch pressure refusal must not pin it to
    // the refusing node either.
    const job = { ...portableJob("headroom-resumeid-refused", { host: "vps" }), resumeSessionId: "session-deck-1" };
    await d.submit({ principal: owner, job });
    now = tick();
    const claimed = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed?.jobId, job.id, "least-loaded node-a claims first");
    await d.releaseClaim({
      jobId: claimed.jobId, nodeId: "node-a", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, reason: "awaiting headroom: available memory 128 MiB below minimum 512 MiB",
    });
    now = tick();
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 16, cpuCount: 4, availableMemoryMiB: 128 }) });
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    const peerClaim = await d.claimNext({ nodeId: "node-b" });
    assert.equal(peerClaim?.jobId, job.id, "refused resumeSessionId job runs on the healthy peer");
    assert.equal(peerClaim.originalNodeId, "node-b", "the peer claim re-stamps the running node");
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "and runs exactly once");
  } finally { d.close(); }
});

test("headroom: repeated pressure refusals on one node never pin the job there (no session ever ran)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 3.6, cpuCount: 4 }));
    const job = portableJob("headroom-repeat-refused", { host: "vps" });
    await d.submit({ principal: owner, job });
    // node-a claims and refuses before spawn twice in a row.
    for (let i = 0; i < 2; i += 1) {
      now = tick();
      const claimed = await d.claimNext({ nodeId: "node-a" });
      assert.equal(claimed?.jobId, job.id, `node-a claims attempt ${i + 1}`);
      await d.releaseClaim({
        ...fenceOf(claimed, "node-a"), reason: "awaiting headroom: available memory 128 MiB below minimum 512 MiB",
      });
    }
    now = tick();
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 16, cpuCount: 4, availableMemoryMiB: 128 }) });
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    const peerClaim = await d.claimNext({ nodeId: "node-b" });
    assert.equal(peerClaim?.jobId, job.id, "the twice-refused job runs on the healthy peer");
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "and runs exactly once");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "the saturated node cannot also take it");
  } finally { d.close(); }
});

test("headroom: a linked retry after an infra failure is not pinned to either node after a pressure refusal", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.8, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-c", "vps", headroomSample(now, { load1: 2.0, cpuCount: 4 }));
    // First linked attempt runs on node-b and ends in an infra failure.
    const first = linkedAttemptJob("headroom-linked-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    now = tick();
    const claimed1 = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claimed1?.jobId, first.id);
    now = tick();
    await completeOn(d, claimed1, "node-b", deckBindFailure);
    // The fresh linked retry yields node-b, so node-a claims it, then
    // refuses at launch for pressure and releases it.
    const retry = linkedAttemptJob("headroom-linked-retry", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    now = tick();
    const claimed2 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed2?.jobId, retry.id, "node-a claims the linked retry");
    await d.releaseClaim({
      ...fenceOf(claimed2, "node-a"), reason: "awaiting headroom: available memory 128 MiB below minimum 512 MiB",
    });
    now = tick();
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 16, cpuCount: 4, availableMemoryMiB: 128 }) });
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    await d.heartbeatNode({ nodeId: "node-c", headroom: headroomSample(now, { load1: 0.4, cpuCount: 4 }) });
    // Within the yield window node-b (the failed node) still yields to
    // the healthy node-c; the refusing node-a holds no pin.
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "the failed node still yields to a healthy peer");
    const peerClaim = await d.claimNext({ nodeId: "node-c" });
    assert.equal(peerClaim?.jobId, retry.id, "the refused linked retry runs on the healthy non-failed peer");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "and only once");
  } finally { d.close(); }
});

test("headroom: a resumed session stays pinned to its node after a pressure refusal", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 3.6, cpuCount: 4 }));
    const job = portableJob("headroom-resumed-pinned", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    const claimed = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed?.jobId, job.id);
    now = tick();
    const resumed = await d.resume({ principal: owner, jobId: job.id });
    assert.equal(resumed.nodeId, "node-a");
    await d.releaseClaim({
      ...fenceOf(resumed, "node-a"), reason: "awaiting headroom: available memory 128 MiB below minimum 512 MiB",
    });
    now = tick();
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 16, cpuCount: 4, availableMemoryMiB: 128 }) });
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "a resumed session never migrates");
    await d.heartbeatNode({ nodeId: "node-a", headroom: headroomSample(now, { load1: 0.4, cpuCount: 4 }) });
    assert.equal((await d.claimNext({ nodeId: "node-a" }))?.jobId, job.id, "its node reclaims it on recovery");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "and it runs exactly once");
  } finally { d.close(); }
});

test("headroom: a job that streamed session output stays pinned to its node after a pressure refusal", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-a", "vps", headroomSample(now, { load1: 0.4, cpuCount: 4 }));
    await enrollHeadroomNode(d, "node-b", "vps", headroomSample(now, { load1: 3.6, cpuCount: 4 }));
    const job = portableJob("headroom-logged-pinned", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    const claimed = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed?.jobId, job.id);
    await d.appendLog({ ...fenceOf(claimed, "node-a"), stream: "stdout", text: "session started" });
    await d.releaseClaim({
      ...fenceOf(claimed, "node-a"), reason: "awaiting memory: test release after output",
    });
    now = tick();
    await d.heartbeatNode({ nodeId: "node-b", headroom: headroomSample(now, { load1: 0, cpuCount: 4 }) });
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "a job with session output never migrates");
    assert.equal((await d.claimNext({ nodeId: "node-a" }))?.jobId, job.id, "its node reclaims it");
  } finally { d.close(); }
});

test("headroom admission: with explicit limits an unmeasured node cannot claim (sampled peer full or absent)", async () => {
  const { dispatcher: d, tick } = harness(":memory:", {
    headroomLimits: { minAvailableMemoryMiB: 512, maxLoadPerCore: 4, maxSwapUsedMiB: 8192 },
  });
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await d.enrollNode({
      nodeId: "node-unmeasured", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    await enrollHeadroomNode(d, "node-full", "vps", headroomSample(now, {
      load1: 17.7, cpuCount: 4, availableMemoryMiB: 128, swapUsedMiB: 9000,
    }));
    const job = portableJob("headroom-unmeasured-job", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    assert.equal(await d.claimNext({ nodeId: "node-full" }), null, "saturated sampled peer is refused");
    assert.equal(
      await d.claimNext({ nodeId: "node-unmeasured" }),
      null,
      "a node with no sample cannot claim while headroom admission is required",
    );
    const status = await d.status({ principal: owner, jobId: job.id });
    assert.equal(status.status, "queued", "job stays queued while no eligible node has room");
    assert.match(status.snapshot.reason ?? status.reason ?? "", /headroom unknown/);
    // Recovery: the unmeasured node reports a fresh healthy sample and
    // the same job ID launches on it exactly once.
    await d.heartbeatNode({
      nodeId: "node-unmeasured",
      headroom: headroomSample(now, { load1: 0.4, cpuCount: 4, availableMemoryMiB: 4096 }),
    });
    assert.equal((await d.claimNext({ nodeId: "node-unmeasured" }))?.jobId, job.id, "same ID launches once the node measures headroom");
    assert.equal(await d.claimNext({ nodeId: "node-unmeasured" }), null, "and not twice");
  } finally { d.close(); }
});

test("headroom admission: in a mixed fleet an unmeasured node cannot take work from a saturated sampled peer", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  let now = NOW;
  try {
    await enrollHeadroomNode(d, "node-full", "vps", headroomSample(now, {
      load1: 17.7, cpuCount: 4, availableMemoryMiB: 128, swapUsedMiB: 9000,
    }));
    await d.enrollNode({
      nodeId: "node-unmeasured", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const job = portableJob("headroom-mixed-job", { host: "vps" });
    await d.submit({ principal: owner, job });
    now = tick();
    assert.equal(
      await d.claimNext({ nodeId: "node-unmeasured" }),
      null,
      "once any peer reports samples, an unmeasured node implies no spare capacity",
    );
    const status = await d.status({ principal: owner, jobId: job.id });
    assert.equal(status.status, "queued");
  } finally { d.close(); }
});

// -- infrastructure-failure yield on a fresh linked retry (NOT-1318) --------
//
// Failure mapping (the only Runner-recorded outcomes that make the last
// failed node yield on the next linked attempt):
//   COUNT  `lost` with reason `node removed` / `node heartbeat expired` /
//          `lease expired` (the sweep and removal producers in jobs.js);
//          `failed` with structured failure code `deck_bind_failed`;
//          `failed` with code `adapter_exit` and a crash signal
//          (`SIGSEGV` below) from the adapter close-signal producers;
//          `failed` with code `adapter_exit` and signal `SIGKILL` — the
//          OOM kill shape (a canceled kill ends `canceled`, never this).
//   NEVER  a completed/canceled attempt, a task failure (`worker_failed`
//          or a generic `adapter_exit` nonzero exit), a usage cap
//          (`usage_limited`), an ambiguous `SIGTERM` kill, a bare exit
//          137 with no structured signal, or a log substring alone
//          (tails mentioning `deck_bind_failed` under a generic code).

const LINK = { issueId: "NOT-1318", role: "builder" };

function linkedAttemptJob(id, attemptId, overrides = {}) {
  const { audit: auditExtra, ...rest } = overrides;
  return {
    ...portableJob(id, { host: "vps" }),
    ...rest,
    audit: { issueId: LINK.issueId, role: LINK.role, attemptId, ...auditExtra },
  };
}

async function enrollVpsPair(d, { bCompatible = true } = {}) {
  await d.enrollNode({
    nodeId: "node-a", capabilities: ["read", "write"], labels: { host: "vps" },
    runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
  await d.enrollNode(bCompatible
    ? {
      nodeId: "node-b", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    }
    : { nodeId: "node-b", capabilities: ["read", "write"], labels: { host: "vps" } });
}

function fenceOf(claimed, nodeId) {
  return {
    jobId: claimed.jobId, nodeId, attemptId: claimed.attemptId,
    fencingToken: claimed.fencingToken,
  };
}

async function completeOn(d, claimed, nodeId, body) {
  return d.complete({ ...fenceOf(claimed, nodeId), ...body });
}

const deckBindFailure = {
  status: "failed", exitCode: 1, reason: "deck_bind_failed: bind refused",
  failure: { code: "deck_bind_failed", reason: "deck_bind_failed: bind refused", exitCode: 1 },
};
const taskFailure = {
  status: "failed", exitCode: 1, reason: "worker_failed: task did not finish",
  failure: { code: "worker_failed", reason: "worker_failed: task did not finish", exitCode: 1 },
};

// End the first attempt (claimed on node-a) in one mapped way. Returns the
// credential node-a needs afterwards, when re-enrolment bound a fresh one.
const infraEndings = {
  "deck_bind_failed": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", deckBindFailure);
  },
  "adapter crash (SIGSEGV)": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 139,
      reason: "adapter exited 139 (signal SIGSEGV): crash",
      failure: {
        code: "adapter_exit", reason: "adapter exited 139 (signal SIGSEGV): crash",
        exitCode: 139, signal: "SIGSEGV",
      },
    });
  },
  "adapter OOM kill (SIGKILL)": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 137,
      reason: "adapter exited 137 (signal SIGKILL): killed",
      failure: {
        code: "adapter_exit", reason: "adapter exited 137 (signal SIGKILL): killed",
        exitCode: 137, signal: "SIGKILL",
      },
    });
  },
  "lost by heartbeat expiry": async ({ d, tick }) => {
    tick(180_000);
    await d.expireStaleNodes();
    await d.heartbeatNode({ nodeId: "node-a" });
    await d.heartbeatNode({ nodeId: "node-b" });
  },
  "lost by lease expiry": async ({ d, tick }) => {
    tick(181_000);
    await d.sweepExpiredLeases();
  },
  "lost by node removal": async ({ d, claimed }) => {
    await d.removeNode({ nodeId: "node-a" });
    assert.equal(claimed.jobId, claimed.jobId); // claim shape sanity
    const token = await d.createEnrolmentToken({ nodeId: "node-a" });
    const enrolled = await d.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken, nodeId: "node-a",
      capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    return enrolled.credential;
  },
};

for (const [name, ending] of Object.entries(infraEndings)) {
  test(`fresh linked retry yields after ${name}: busier node-b claims, node-a stays eligible, old job stays terminal`, async () => {
    const { dispatcher: d, tick } = harness();
    const owner = { ownerId: "owner-a" };
    try {
      await enrollVpsPair(d);
      const first = linkedAttemptJob("retry-first", "attempt-1");
      await d.submit({ principal: owner, job: first });
      tick();
      const claimed1 = await d.claimNext({ nodeId: "node-a" });
      assert.equal(claimed1.jobId, first.id, "node-a is normally preferred (tie-break)");
      const credentialA = await ending({ d, tick, owner, claimed: claimed1, first });

      // node-b busier: one running filler job (claimed while node-a is down).
      await d.submit({ principal: owner, job: portableJob("retry-filler-b", { host: "vps" }) });
      tick();
      await d.setNodeAvailable("node-a", false);
      const filler = await d.claimNext({ nodeId: "node-b" });
      assert.equal(filler.jobId, "retry-filler-b");
      await d.setNodeAvailable("node-a", true);
      tick();

      const retry = linkedAttemptJob("retry-second", "attempt-2");
      const submitted = await d.submit({ principal: owner, job: retry });
      assert.equal(submitted.status, "queued");
      assert.match(submitted.snapshot.reason, /eligible on node/, "submit/status still report an eligible node (node-a is not blacklisted)");
      tick();
      assert.equal(
        await d.claimNext({ nodeId: "node-a", credential: credentialA }), null,
        `node-a yields to busier node-b after ${name}`,
      );
      const claimed2 = await d.claimNext({ nodeId: "node-b" });
      assert.equal(claimed2.jobId, retry.id, "node-b claims the fresh linked retry");
      const old = await d.status({ principal: owner, jobId: first.id });
      assert.ok(["failed", "lost"].includes(old.status), `old job stays terminal (${old.status})`);
    } finally { d.close(); }
  });
}

test("fresh linked retry: audit node hints are never read — only Runner's recorded node yields", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    // The audit smuggles a node hint naming node-b; Runner must ignore it.
    const first = linkedAttemptJob("hint-first", "attempt-1", { audit: { nodeId: "node-b" } });
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed1.jobId, first.id);
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const retry = linkedAttemptJob("hint-second", "attempt-2", { audit: { nodeId: "node-b" } });
    await d.submit({ principal: owner, job: retry });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "the recorded failed node (node-a) yields, not the audit hint");
    assert.equal((await d.claimNext({ nodeId: "node-b" })).jobId, retry.id);
  } finally { d.close(); }
});

// Non-infrastructure endings and broken linkage keep normal ranking:
// node-a (normally preferred) claims the fresh retry at once.
const normalEndings = {
  "task failure (worker_failed)": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", taskFailure);
  },
  "generic adapter nonzero exit": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 1, reason: "adapter exited 1: boom",
      failure: { code: "adapter_exit", reason: "adapter exited 1: boom", exitCode: 1 },
    });
  },
  "ambiguous SIGTERM kill": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 143, reason: "adapter exited 143 (signal SIGTERM): terminated",
      failure: {
        code: "adapter_exit", reason: "adapter exited 143 (signal SIGTERM): terminated",
        exitCode: 143, signal: "SIGTERM",
      },
    });
  },
  "bare exit 137 with a deck_bind_failed log substring": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 137, reason: "adapter exited 137: died",
      failure: {
        code: "adapter_exit", reason: "adapter exited 137: died", exitCode: 137,
        stdoutTail: "deck_bind_failed mentioned in a log line\n",
      },
    });
  },
  "usage cap (usage_limited)": async ({ d, tick, claimed }) => {
    const at = tick();
    await completeOn(d, claimed, "node-a", {
      status: "failed", exitCode: 1, reason: "usage_limited: quota exhausted",
      failure: {
        code: "usage_limited", reason: "usage_limited: quota exhausted", exitCode: 1,
        resetAt: at + 5_000,
      },
    });
    tick(6_000); // let the cap lapse so eligibility no longer excludes node-a
  },
  "unknown failure": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", { status: "failed", exitCode: 1, reason: "boom" });
  },
  "success": async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", { status: "completed", exitCode: 0 });
  },
  "cancellation": async ({ d, owner, first }) => {
    await d.cancel({ principal: owner, jobId: first.id, reason: "canceled by owner" });
  },
};

async function assertNormalRanking({ ending, firstJob, retryJob, retryPrincipal }) {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = firstJob ?? linkedAttemptJob("normal-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed1.jobId, first.id, "node-a claims the first attempt");
    await ending({ d, tick, owner, claimed: claimed1, first });
    const retry = retryJob ?? linkedAttemptJob("normal-second", "attempt-2");
    await d.submit({ principal: retryPrincipal ?? owner, job: retry });
    tick();
    const claimed2 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed2?.jobId, retry.id, "normal ranking: node-a claims at once");
  } finally { d.close(); }
}

for (const [name, ending] of Object.entries(normalEndings)) {
  test(`normal ranking preserved after ${name}`, async () => {
    await assertNormalRanking({ ending });
  });
}

test("normal ranking preserved with missing or incomplete audit metadata on the retry", async () => {
  const ending = normalEndings["task failure (worker_failed)"];
  await assertNormalRanking({
    ending,
    retryJob: portableJob("normal-second-noaudit", { host: "vps" }),
  });
  await assertNormalRanking({
    ending,
    retryJob: { ...portableJob("normal-second-noattempt", { host: "vps" }), audit: { ...LINK } },
  });
  await assertNormalRanking({
    ending,
    retryJob: linkedAttemptJob("normal-second-empty", ""),
  });
  await assertNormalRanking({
    ending,
    firstJob: portableJob("normal-first-noaudit", { host: "vps" }),
  });
});

test("normal ranking preserved for a different owner, issue or role, and for the same attempt id", async () => {
  const ending = async ({ d, tick, claimed }) => {
    tick();
    await completeOn(d, claimed, "node-a", deckBindFailure);
  };
  await assertNormalRanking({
    ending,
    retryPrincipal: { ownerId: "owner-b" },
  });
  await assertNormalRanking({
    ending,
    retryJob: linkedAttemptJob("normal-second-issue", "attempt-2", { audit: { issueId: "NOT-9999" } }),
  });
  await assertNormalRanking({
    ending,
    retryJob: linkedAttemptJob("normal-second-role", "attempt-2", { audit: { role: "reviewer" } }),
  });
  await assertNormalRanking({
    ending,
    retryJob: linkedAttemptJob("normal-second-sameattempt", "attempt-1"),
  });
});

test("normal ranking preserved on a first linked attempt (no predecessor)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const job = linkedAttemptJob("first-ever", "attempt-1");
    await d.submit({ principal: owner, job });
    tick();
    assert.equal((await d.claimNext({ nodeId: "node-a" })).jobId, job.id);
  } finally { d.close(); }
});

test("no yield when the predecessor terminated only after the retry was submitted", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("late-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    const retry = linkedAttemptJob("late-second", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    tick();
    assert.equal((await d.claimNext({ nodeId: "node-a" })).jobId, retry.id, "terminal outcome must precede the retry submission");
  } finally { d.close(); }
});

test("fallback: node-a claims at once when node-b is offline, draining or incompatible", async () => {
  for (const mode of ["offline", "draining", "incompatible"]) {
    const { dispatcher: d, tick } = harness();
    const owner = { ownerId: "owner-a" };
    try {
      await enrollVpsPair(d, { bCompatible: mode !== "incompatible" });
      const first = linkedAttemptJob(`fb-first-${mode}`, "attempt-1");
      await d.submit({ principal: owner, job: first });
      tick();
      const claimed1 = await d.claimNext({ nodeId: "node-a" });
      tick();
      await completeOn(d, claimed1, "node-a", deckBindFailure);
      if (mode === "offline") await d.setNodeAvailable("node-b", false);
      if (mode === "draining") await d.drainNode({ nodeId: "node-b" });
      const retry = linkedAttemptJob(`fb-second-${mode}`, "attempt-2");
      await d.submit({ principal: owner, job: retry });
      tick();
      assert.equal(
        (await d.claimNext({ nodeId: "node-a" }))?.jobId, retry.id,
        `no eligible alternative (${mode}): node-a claims immediately`,
      );
    } finally { d.close(); }
  }
});

test("fallback boundary: a silent eligible rival holds node-a until 30000 ms, then node-a claims", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("aged-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const retry = linkedAttemptJob("aged-second", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    tick(29_999);
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "at 29999 ms node-a still yields");
    tick(1);
    assert.equal((await d.claimNext({ nodeId: "node-a" }))?.jobId, retry.id, "at 30000 ms the yield window lapses");
  } finally { d.close(); }
});

test("two alternatives retain normal ordering behind the yielded node", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    await d.enrollNode({
      nodeId: "node-c", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const first = linkedAttemptJob("twoalt-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    // node-b busier (one running filler), node-c idle.
    await d.submit({ principal: owner, job: portableJob("twoalt-filler", { host: "vps" }) });
    tick();
    await d.setNodeAvailable("node-a", false);
    await d.setNodeAvailable("node-c", false);
    assert.equal((await d.claimNext({ nodeId: "node-b" })).jobId, "twoalt-filler");
    await d.setNodeAvailable("node-a", true);
    await d.setNodeAvailable("node-c", true);
    tick();
    const retry = linkedAttemptJob("twoalt-second", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "failed node yields");
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "busier alternative yields to the idle one");
    assert.equal((await d.claimNext({ nodeId: "node-c" })).jobId, retry.id);
  } finally { d.close(); }
});

test("after node-a then node-b fail, only node-b yields on the next attempt", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("seq-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const second = linkedAttemptJob("seq-second", "attempt-2");
    await d.submit({ principal: owner, job: second });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null);
    const claimed2 = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claimed2.jobId, second.id);
    tick();
    await completeOn(d, claimed2, "node-b", deckBindFailure);
    const third = linkedAttemptJob("seq-third", "attempt-3");
    await d.submit({ principal: owner, job: third });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "only the latest failed node yields");
    assert.equal((await d.claimNext({ nodeId: "node-a" }))?.jobId, third.id);
  } finally { d.close(); }
});

test("a newer task failure clears the yield preference (never searches past it)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("clear-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const second = linkedAttemptJob("clear-second", "attempt-2");
    await d.submit({ principal: owner, job: second });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null);
    const claimed2 = await d.claimNext({ nodeId: "node-b" });
    tick();
    await completeOn(d, claimed2, "node-b", taskFailure);
    const third = linkedAttemptJob("clear-third", "attempt-3");
    await d.submit({ principal: owner, job: third });
    tick();
    assert.equal(
      (await d.claimNext({ nodeId: "node-a" }))?.jobId, third.id,
      "normal ranking restored: the older node-a failure is not searched past the newer task failure",
    );
  } finally { d.close(); }
});

test("fallback by affinity: a pre-spawn release with no session clears the first-claim stamp, so the failed node still yields (NOT-1728)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("aff-free-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const retry = linkedAttemptJob("aff-free-second", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    tick();
    await d.setNodeAvailable("node-b", false);
    const claimed2 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed2.jobId, retry.id);
    tick();
    await d.releaseClaim({
      ...fenceOf(claimed2, "node-a"),
      reason: "awaiting memory: slice headroom below the floor",
    });
    await d.setNodeAvailable("node-b", true);
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "the failed node yields to node-b again");
    assert.equal((await d.claimNext({ nodeId: "node-b" }))?.jobId, retry.id, "node-b takes the unpinned retry");
  } finally { d.close(); }
});

test("fallback by affinity: a released job pinned to node-a never moves to node-b", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("aff-first", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const retry = linkedAttemptJob("aff-second", "attempt-2");
    await d.submit({ principal: owner, job: retry });
    tick();
    // Claim on node-a while node-b is down; the session streams output
    // there, then the claim is released back to queued: the row's
    // recorded node pins it (resume affinity — a session ran there).
    await d.setNodeAvailable("node-b", false);
    const claimed2 = await d.claimNext({ nodeId: "node-a" });
    assert.equal(claimed2.jobId, retry.id);
    await d.appendLog({ ...fenceOf(claimed2, "node-a"), stream: "stdout", text: "session started" });
    tick();
    await d.releaseClaim({
      ...fenceOf(claimed2, "node-a"),
      reason: "awaiting memory: slice headroom below the floor",
    });
    await d.setNodeAvailable("node-b", true);
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-b" }), null, "affinity excludes node-b");
    assert.equal(
      (await d.claimNext({ nodeId: "node-a" }))?.jobId, retry.id,
      "the pinned node claims at once despite the yield preference",
    );
    tick();
    const resumed = await d.resume({ principal: owner, jobId: retry.id });
    assert.equal(resumed.nodeId, "node-a", "a pinned resume targets only the recorded node");
  } finally { d.close(); }
});

test("repeating the same job id still deduplicates (no fresh row for a retry)", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const first = linkedAttemptJob("dup-job", "attempt-1");
    await d.submit({ principal: owner, job: first });
    tick();
    const claimed1 = await d.claimNext({ nodeId: "node-a" });
    tick();
    await completeOn(d, claimed1, "node-a", deckBindFailure);
    const again = await d.submit({ principal: owner, job: linkedAttemptJob("dup-job", "attempt-2") });
    assert.equal(again.deduplicated, true);
    assert.equal(again.status, "failed", "the old job stays terminal");
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "no second row was queued");
    assert.equal((await d.list({ principal: owner })).length, 1);
  } finally { d.close(); }
});

test("no new contract field is accepted to steer placement (excludeNodes rejected)", async () => {
  const { dispatcher: d } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    await assert.rejects(
      d.submit({
        principal: owner,
        job: { ...linkedAttemptJob("steer-job", "attempt-1"), excludeNodes: ["node-a"] },
      }),
      (error) => /excludeNodes/.test(error?.message ?? ""),
    );
  } finally { d.close(); }
});

// -- placement.node pin (NOT-1806) -------------------------------------------

function pinnedJob(id) {
  return portableJob(id, { node: "node-b", remote: true });
}

test("placement.node: a job pinned to busier node-b is never claimed by less busy node-a, B claims it, and status/list/capacity carry the pin", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    // Load node-b with one running (pinned) filler so node-a is less busy.
    await d.submit({ principal: owner, job: pinnedJob("pin-filler-b") });
    tick();
    assert.equal((await d.claimNext({ nodeId: "node-b" }))?.jobId, "pin-filler-b");
    tick();
    const target = pinnedJob("pin-target-b");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a never claims a job pinned to node-b");
    tick(600_000);
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a still never claims it at any queue age");
    const claimed = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claimed?.jobId, target.id, "node-b claims its pinned job");
    const st = await d.status({ principal: owner, jobId: target.id });
    assert.equal(st.currentNodeId, "node-b", "status shows node B");
    assert.equal(st.job.placement.node, "node-b", "status preserves placement.node");
    const listed = (await d.list({ principal: owner })).find((r) => r.jobId === target.id);
    assert.equal(listed.job.placement.node, "node-b", "list preserves placement.node");
    const cap = await d.capacity({ job: { clientId: "claude", placement: { node: "node-b", remote: true } } });
    assert.equal(cap.chosenNodeId, "node-b", "capacity reports the pinned node's verdict");
    assert.equal(cap.nodes.find((n) => n.nodeId === "node-b").eligible, true);
    assert.equal(cap.nodes.find((n) => n.nodeId === "node-a").eligible, false);
  } finally { d.close(); }
});

test("placement.node: signed-out, unknown and removed pins are refused unschedulable by name with only usable reasons, and nothing is stored", async () => {
  const { dispatcher: d } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await d.enrollNode({
      nodeId: "node-a", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const signedOut = structuredClone(ALL_RUNTIME_CAPABILITIES);
    signedOut.clients.claude = {
      ...signedOut.clients.claude, auth: false, available: false, providers: [], provider: null,
      state: "no", reason: "no: claude auth status exited 1",
    };
    await d.enrollNode({
      nodeId: "node-b", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: signedOut,
    });
    await assert.rejects(
      d.submit({ principal: owner, job: pinnedJob("pin-signed-out-1") }),
      (error) => error.code === "unschedulable"
        && error.message.includes("node-b")
        && error.message.includes("claude: no:")
        && !error.message.includes("node-a"),
      "the refusal names node-b's sign-in reason only, with no per-node line for node-a",
    );
    assert.equal((await d.list({ principal: owner })).length, 0, "nothing stored for a signed-out pin");
    await assert.rejects(
      d.submit({ principal: owner, job: portableJob("pin-unknown-1", { node: "node-ghost", remote: true }) }),
      (error) => error.code === "unschedulable"
        && error.message.includes("node-ghost")
        && error.message.includes("node-a")
        && error.message.includes("node-b"),
    );
    assert.equal((await d.list({ principal: owner })).length, 0, "nothing stored for an unknown node");
    await d.removeNode({ nodeId: "node-b" });
    await assert.rejects(
      d.submit({ principal: owner, job: portableJob("pin-removed-1", { node: "node-b", remote: true }) }),
      (error) => error.code === "unschedulable"
        && error.message.includes("node-b")
        && error.message.includes("node-a"),
    );
    assert.equal((await d.list({ principal: owner })).length, 0, "nothing stored for a removed node");
  } finally { d.close(); }
});

test("placement.node: while the pinned node is offline (then draining) the job waits naming that node, A never claims it, and B claims it on return within 10 minutes", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    await d.setNodeAvailable("node-b", false);
    const offlineJob = pinnedJob("pin-offline-return-1");
    const submitted = await d.submit({ principal: owner, job: offlineJob });
    assert.equal(submitted.status, "queued", "submit is accepted while the pinned node is offline");
    const waiting = await d.status({ principal: owner, jobId: offlineJob.id });
    assert.match(waiting.snapshot.reason, /^waiting:/);
    assert.ok(waiting.snapshot.reason.includes("node-b"), waiting.snapshot.reason);
    assert.ok(waiting.snapshot.reason.includes("offline"), waiting.snapshot.reason);
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a never claims it while node-b is offline");
    tick(5 * 60_000);
    await d.heartbeatNode({ nodeId: "node-b", runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, runnerVersion: PROTOCOL_VERSION });
    assert.equal((await d.claimNext({ nodeId: "node-b" }))?.jobId, offlineJob.id, "node-b claims it when it heartbeats back");

    const drainingJob = pinnedJob("pin-draining-return-1");
    await d.submit({ principal: owner, job: drainingJob });
    tick();
    await d.drainNode({ nodeId: "node-b" });
    const draining = await d.status({ principal: owner, jobId: drainingJob.id });
    assert.match(draining.snapshot.reason, /^waiting:/);
    assert.ok(draining.snapshot.reason.includes("node-b"), draining.snapshot.reason);
    assert.ok(draining.snapshot.reason.includes("draining"), draining.snapshot.reason);
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a never claims it while node-b drains");
    await d.undrainNode({ nodeId: "node-b" });
    assert.equal((await d.claimNext({ nodeId: "node-b" }))?.jobId, drainingJob.id, "node-b claims it once undrained");
  } finally { d.close(); }
});

test("placement.node: 10 continuous minutes offline ends the job failed unschedulable naming the node with exactly one wake, and a return at minute 9 restarts the clock", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    await d.setNodeAvailable("node-b", false);
    const job = pinnedJob("pin-offline-expiry-1");
    await d.submit({ principal: owner, job });
    const first = await d.status({ principal: owner, jobId: job.id });
    assert.match(first.snapshot.reason, /^waiting:/);
    tick(9 * 60_000);
    // Node returns at minute 9, then drops again: the 10 minutes restart.
    await d.heartbeatNode({ nodeId: "node-b", runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, runnerVersion: PROTOCOL_VERSION });
    await d.status({ principal: owner, jobId: job.id });
    await d.setNodeAvailable("node-b", false);
    const restarted = await d.status({ principal: owner, jobId: job.id });
    assert.equal(restarted.status, "queued");
    tick(9 * 60_000);
    const stillQueued = await d.status({ principal: owner, jobId: job.id });
    assert.equal(stillQueued.status, "queued", "9 minutes after the restart the job still waits (the clock restarted)");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a never ran it");
    tick(2 * 60_000);
    // Reads are pure (NOT-1839): a status read alone does not expire
    // the pinned job — only the periodic service sweep does.
    const notSwept = await d.status({ principal: owner, jobId: job.id });
    assert.equal(notSwept.status, "queued", "status read does not sweep pinned-offline expiry");
    await d.expireStaleNodes();
    const ended = await d.status({ principal: owner, jobId: job.id });
    assert.equal(ended.status, "failed", "10 continuous minutes offline ends the pinned job");
    assert.ok(ended.reason.includes("unschedulable"), ended.reason);
    assert.ok(ended.reason.includes("node-b"), ended.reason);
    assert.ok(ended.reason.includes("offline"), ended.reason);
    const callbacks = await d.listCallbacks({ principal: owner, jobId: job.id });
    assert.equal(callbacks.length, 1, "exactly one owner wake is recorded");
    // (node-a never ran it: the claimNext assertions above, made before
    // the sweep tick that also marks the long-silent nodes offline.)
  } finally { d.close(); }
});

test("placement.node: releaseClaim returns keep the pin (A never claims, reason names B), and a usage-capped B waits with its reset time past the offline limit", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsPair(d);
    const job = pinnedJob("pin-release-1");
    await d.submit({ principal: owner, job });
    tick();
    const claim1 = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claim1?.jobId, job.id);
    await d.releaseClaim({ ...fenceOf(claim1, "node-b"), reason: "awaiting memory: slice headroom below the floor" });
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "after a memory release node-a still never claims it");
    const afterMemory = await d.status({ principal: owner, jobId: job.id });
    assert.ok(afterMemory.snapshot.reason.includes("node-b"), `reason names the pinned node: ${afterMemory.snapshot.reason}`);
    const claim2 = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claim2?.jobId, job.id, "node-b reclaims it after the release");
    await d.releaseClaim({ ...fenceOf(claim2, "node-b"), reason: "awaiting usage limit: provider quota exhausted" });
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "after a usage-limit release node-a still never claims it");
    const afterUsage = await d.status({ principal: owner, jobId: job.id });
    assert.ok(afterUsage.snapshot.reason.includes("node-b"), `reason names the pinned node: ${afterUsage.snapshot.reason}`);

    // Usage-capped on the pinned node: waits with the reset time, and the
    // 10-minute offline limit does not fail it.
    const cappedUntil = tick(0) + 60 * 60_000;
    const capped = structuredClone(ALL_RUNTIME_CAPABILITIES);
    capped.clients.claude = { ...capped.clients.claude, state: "unknown", reason: "unknown: capped", cappedUntil };
    await d.heartbeatNode({ nodeId: "node-b", runtimeCapabilities: capped, runnerVersion: PROTOCOL_VERSION });
    const cappedJob = pinnedJob("pin-capped-1");
    await d.submit({ principal: owner, job: cappedJob });
    const cappedStatus = await d.status({ principal: owner, jobId: cappedJob.id });
    assert.ok(cappedStatus.snapshot.reason.includes("node-b"), cappedStatus.snapshot.reason);
    assert.ok(cappedStatus.snapshot.reason.includes(new Date(cappedUntil).toISOString()), `queued reason carries the reset time: ${cappedStatus.snapshot.reason}`);
    tick(11 * 60_000);
    const after11 = await d.status({ principal: owner, jobId: cappedJob.id });
    assert.equal(after11.status, "queued", "a usage-capped pinned job is not failed by the 10-minute offline limit");
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "node-a never claims the capped pinned job");
  } finally { d.close(); }
});

// -- input files (NOT-1456) ---------------------------------------------------

import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";

const sha256Of = (buf) => createHash("sha256").update(buf).digest("hex");
const INPUT_REPORT = { ...ALL_RUNTIME_CAPABILITIES, inputFiles: true };

async function stageBytes(d, principal, buf) {
  const sha256 = sha256Of(buf);
  for (let offset = 0; offset < buf.length; offset += 4194304) {
    // eslint-disable-next-line no-await-in-loop
    await d.stageInputFile({
      principal, sha256, sizeBytes: buf.length, offset,
      dataBase64: buf.subarray(offset, offset + 4194304).toString("base64"),
    });
  }
  return { path: "a/b.bin", sha256, sizeBytes: buf.length };
}

function inputJob(id, files) {
  return { ...portableJob(id), inputFiles: [files] };
}

test("input files: a 9 MiB file staged in three calls is accepted and readInputFile under the claim returns its bytes", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: INPUT_REPORT });
    const buf = Buffer.alloc(9 * 1024 * 1024);
    for (let i = 0; i < buf.length; i += 1) buf[i] = i % 251;
    const sha256 = sha256Of(buf);
    let last;
    for (const offset of [0, 4194304, 8388608]) {
      // eslint-disable-next-line no-await-in-loop
      last = await d.stageInputFile({
        principal: owner, sha256, sizeBytes: buf.length, offset,
        dataBase64: buf.subarray(offset, offset + 4194304).toString("base64"),
      });
    }
    assert.equal(last.complete, true);
    assert.equal(last.heldBytes, buf.length);
    // Already held: returns at once without bytes.
    const again = await d.stageInputFile({ principal: owner, sha256, sizeBytes: buf.length, offset: buf.length, dataBase64: "" });
    assert.equal(again.complete, true);

    const entry = { path: "a/b.bin", sha256, sizeBytes: buf.length };
    const submitted = await d.submit({ principal: owner, job: inputJob("job-input-9mib", entry) });
    assert.equal(submitted.status, "queued");
    tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed.jobId, "job-input-9mib");
    const fence = { jobId: claimed.jobId, nodeId: "node-1", attemptId: claimed.attemptId, fencingToken: claimed.fencingToken };
    const chunks = [];
    let eof = false;
    for (let offset = 0; !eof;) {
      // eslint-disable-next-line no-await-in-loop
      const piece = await d.readInputFile({ ...fence, sha256, offset, length: 4194304 });
      const bytes = Buffer.from(piece.dataBase64, "base64");
      chunks.push(bytes);
      eof = piece.eof;
      offset += bytes.length;
      if (!eof && bytes.length === 0) break;
    }
    assert.equal(sha256Of(Buffer.concat(chunks)), sha256);
  } finally { d.close(); }
});

test("input files: unstaged, other-owner and wrong-size submits are refused input_file_missing with no job row", async () => {
  const { dispatcher: d } = harness();
  const ownerA = { ownerId: "owner-a" };
  const ownerB = { ownerId: "owner-b" };
  try {
    const buf = Buffer.from("staged by a");
    const entry = { path: "a/b.bin", sha256: sha256Of(buf), sizeBytes: buf.length };
    await assert.rejects(
      d.submit({ principal: ownerA, job: inputJob("job-input-unstaged", entry) }),
      (error) => error.code === "input_file_missing" && error.message.includes("a/b.bin"),
    );
    assert.deepEqual(await d.list({ principal: ownerA }), []);

    await stageBytes(d, ownerA, buf);
    await assert.rejects(
      d.submit({ principal: ownerB, job: inputJob("job-input-other-owner", entry) }),
      (error) => error.code === "input_file_missing" && error.message.includes("a/b.bin"),
    );
    assert.deepEqual(await d.list({ principal: ownerB }), []);

    await assert.rejects(
      d.submit({ principal: ownerA, job: inputJob("job-input-wrong-size", { ...entry, sizeBytes: buf.length + 1 }) }),
      (error) => error.code === "input_file_missing" && error.message.includes("a/b.bin"),
    );
    assert.deepEqual(await d.list({ principal: ownerA }), [], "no job row after any missing refusal");
  } finally { d.close(); }
});

test("input files: final-piece mismatch discards, wrong offset preserves held bytes, repeating the last piece is a no-op", async () => {
  const { dispatcher: d } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    const good = Buffer.from("final piece mismatch!");
    const wrong = Buffer.from("final piece mismatch?");
    await assert.rejects(
      d.stageInputFile({ principal: owner, sha256: sha256Of(good), sizeBytes: good.length, offset: 0, dataBase64: wrong.toString("base64") }),
      (error) => error.code === "input_file_integrity_mismatch",
    );
    await assert.rejects(
      d.submit({ principal: owner, job: inputJob("job-input-integrity", { path: "a/b.bin", sha256: sha256Of(good), sizeBytes: good.length }) }),
      (error) => error.code === "input_file_missing",
    );

    const buf = Buffer.from("hello world piece two");
    const sha256 = sha256Of(buf);
    const first = buf.subarray(0, 6);
    const staged = await d.stageInputFile({ principal: owner, sha256, sizeBytes: buf.length, offset: 0, dataBase64: first.toString("base64") });
    assert.equal(staged.heldBytes, 6);
    const repeated = await d.stageInputFile({ principal: owner, sha256, sizeBytes: buf.length, offset: 0, dataBase64: first.toString("base64") });
    assert.equal(repeated.heldBytes, 6, "repeating the last accepted piece changes nothing");
    await assert.rejects(
      d.stageInputFile({ principal: owner, sha256, sizeBytes: buf.length, offset: 99, dataBase64: Buffer.from("x").toString("base64") }),
      (error) => error.code === "input_file_offset_mismatch",
    );
    const done = await d.stageInputFile({
      principal: owner, sha256, sizeBytes: buf.length, offset: 6,
      dataBase64: buf.subarray(6).toString("base64"),
    });
    assert.equal(done.complete, true, "held bytes were unchanged by the wrong-offset piece");
    assert.equal(done.heldBytes, buf.length);
  } finally { d.close(); }
});

test("input files: readInputFile refuses stale fence, wrong credential and terminal jobs with the fence errors", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    const token = await d.createEnrolmentToken({ nodeId: "node-cred" });
    const enrolled = await d.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken, nodeId: "node-cred",
      capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: INPUT_REPORT,
    });
    const buf = Buffer.from("fenced bytes");
    const entry = await stageBytes(d, owner, buf);
    await d.submit({ principal: owner, job: inputJob("job-input-fence", entry) });
    tick();
    const claimed = await d.claimNext({ nodeId: "node-cred", credential: enrolled.credential });
    assert.equal(claimed.jobId, "job-input-fence");
    const fence = { jobId: claimed.jobId, nodeId: "node-cred", credential: enrolled.credential, attemptId: claimed.attemptId, fencingToken: claimed.fencingToken };
    const ok = await d.readInputFile({ ...fence, sha256: entry.sha256, offset: 0, length: 4 });
    assert.equal(Buffer.from(ok.dataBase64, "base64").toString(), "fenc");

    await assert.rejects(
      d.readInputFile({ ...fence, fencingToken: claimed.fencingToken - 1, sha256: entry.sha256, offset: 0, length: 4 }),
      isCode("stale_fence"),
    );
    await assert.rejects(
      d.readInputFile({ ...fence, credential: "wrong-credential", sha256: entry.sha256, offset: 0, length: 4 }),
      isCode("unauthorized"),
    );

    tick();
    await d.complete({ ...fence, status: "completed", exitCode: 0 });
    await assert.rejects(
      d.readInputFile({ ...fence, sha256: entry.sha256, offset: 0, length: 4 }),
      isCode("already_terminal"),
    );
  } finally { d.close(); }
});

test("input files: deleted at every terminal status; unbound staged files expire after 24 hours", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-input-files-"));
  const dbPath = join(dir, "jobs.sqlite");
  const owner = { ownerId: "owner-a" };
  const h = harness(dbPath);
  const d = h.dispatcher;
  const fileFor = (sha256) => join(dir, "input-files", sha256);
  try {
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: INPUT_REPORT });
    const runToTerminal = async (id, mode) => {
      const buf = Buffer.from(`bytes for ${mode}`);
      const entry = await stageBytes(d, owner, buf);
      assert.equal(existsSync(fileFor(entry.sha256)), true, `${mode}: staged file present`);
      // eslint-disable-next-line no-await-in-loop
      await d.submit({ principal: owner, job: inputJob(id, entry) });
      if (mode === "canceled") {
        // eslint-disable-next-line no-await-in-loop
        await d.cancel({ principal: owner, jobId: id });
      } else {
        h.tick();
        // eslint-disable-next-line no-await-in-loop
        const claimed = await d.claimNext({ nodeId: "node-1" });
        assert.equal(claimed.jobId, id);
        const fence = { jobId: id, nodeId: "node-1", attemptId: claimed.attemptId, fencingToken: claimed.fencingToken };
        if (mode === "completed") {
          // eslint-disable-next-line no-await-in-loop
          await d.complete({ ...fence, status: "completed", exitCode: 0 });
        } else if (mode === "failed") {
          // eslint-disable-next-line no-await-in-loop
          await d.complete({ ...fence, status: "failed", reason: "boom" });
        } else {
          h.tick(190_000);
          // eslint-disable-next-line no-await-in-loop
          await d.expireStaleNodes();
          assert.equal((await d.status({ principal: owner, jobId: id })).status, "lost");
        }
      }
      assert.equal(existsSync(fileFor(entry.sha256)), false, `${mode}: input file gone`);
    };
    await runToTerminal("job-input-done", "completed");
    await runToTerminal("job-input-failed", "failed");
    await runToTerminal("job-input-canceled", "canceled");
    await runToTerminal("job-input-lost", "lost");

    const buf = Buffer.from("never bound");
    const entry = await stageBytes(d, owner, buf);
    const stagedAt = h.tick(0);
    assert.equal(existsSync(fileFor(entry.sha256)), true);
    h.tick(23 * 3600_000);
    await d.expireStaleNodes();
    assert.equal(existsSync(fileFor(entry.sha256)), true, "still present at 23 hours");
    h.tick(3600_000);
    assert.equal(h.tick(0) - stagedAt, 24 * 3600_000);
    // Reads are pure (NOT-1839): a list read does not sweep stale
    // inputs; the periodic service sweep (`expireStaleNodes`) does.
    await d.list({ principal: owner });
    assert.equal(existsSync(fileFor(entry.sha256)), true, "list read does not sweep stale input files");
    await d.expireStaleNodes();
    assert.equal(existsSync(fileFor(entry.sha256)), false, "gone once 24 hours pass and the service sweep ticks");
  } finally {
    d.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("input files: a job with input files is accepted and claimed by a node whose discovered report carries inputFiles:true", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    // The node's live capability report (discoverLocalCapabilities)
    // now advertises input-file delivery, so eligibility accepts the
    // job instead of refusing it unschedulable.
    assert.equal(ALL_RUNTIME_CAPABILITIES.inputFiles, true);
    await d.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
    const buf = Buffer.from("deliverable bytes");
    const entry = await stageBytes(d, owner, buf);
    const submitted = await d.submit({ principal: owner, job: inputJob("job-input-capable-node", entry) });
    assert.equal(submitted.status, "queued");
    tick();
    const claimed = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claimed.jobId, "job-input-capable-node", "the capable node claims the input-file job");
  } finally { d.close(); }
});

// -- admin retire (NOT-1639) ---------------------------------------------------

test("admin retire: busy node refuses without force, force loses its jobs exactly once, old credential dies across restart, replacement and self-removal auth intact", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-jobs-retire-"));
  const dbPath = join(dir, "jobs.sqlite");
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const enrolBound = async (d, nodeId) => {
    const token = await d.createEnrolmentToken({ nodeId });
    return d.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken, nodeId,
      capabilities: ["read", "write"], labels: { host: "vps" },
      os: "linux/x64", freeCpu: 4, freeRamMb: 4096, freeSlots: 3, load: 0.2,
      cliLogin: "runner", cliAccount: "acct-retire",
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
  };
  let oldCredential; let newCredential; let selfCredential;
  try {
    const first = harness(dbPath);
    const d = first.dispatcher;
    oldCredential = (await enrolBound(d, "node-retire-old")).credential;
    selfCredential = (await enrolBound(d, "node-retire-self")).credential;
    assert.equal(typeof oldCredential, "string");

    // Node self-removal still requires the node's own credential.
    await assert.rejects(d.removeNode({ nodeId: "node-retire-self", credential: "wrong-credential" }), isCode("unauthorized"));
    assert.equal((await d.getNode({ nodeId: "node-retire-self" })).state, "active", "failed self-removal leaves the node intact");
    assert.equal((await d.removeNode({ nodeId: "node-retire-self", credential: selfCredential })).state, "removed");

    await d.submit({ principal: owner, job: makeJob("job-retire-1"), grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
    assert.equal((await d.claimNext({ nodeId: "node-retire-old", credential: oldCredential })).jobId, "job-retire-1");
    // The replacement enrols after the old node's job is claimed (claim
    // selection is fleet-wide least-busy, so enrolment order matters here).
    newCredential = (await enrolBound(d, "node-retire-new")).credential;
    await d.submit({ principal: owner, job: makeJob("job-retire-2"), grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
    assert.equal((await d.claimNext({ nodeId: "node-retire-new", credential: newCredential })).jobId, "job-retire-2");

    // Default retire of a busy node: nonzero reason, everything intact.
    await assert.rejects(
      d.adminRetireNode({ nodeId: "node-retire-old" }),
      (error) => error.code === "node_busy" && /running/.test(error.message) && error.message.includes("job-retire-1"),
    );
    const intact = await d.getNode({ nodeId: "node-retire-old" });
    assert.equal(intact.state, "active");
    assert.equal(intact.credentialBound, true);
    assert.equal((await d.status({ principal: owner, jobId: "job-retire-1" })).status, "running");
    assert.equal((await d.heartbeatNode({ nodeId: "node-retire-old", credential: oldCredential })).state, "active");

    // --force: existing removal lost-job handling, exactly once, this node only.
    const retired = await d.adminRetireNode({ nodeId: "node-retire-old", force: true });
    assert.equal(retired.nodeId, "node-retire-old");
    assert.equal(retired.state, "removed");
    assert.equal(retired.credentialBound, false, "credential cleared");
    // Peer-binding clearing is proven on a genuinely peer-bound fixture
    // in the next test; node-retire-old enrols as a local node, so its
    // peerBound was already false before retirement and proves nothing.
    assert.deepEqual(retired.lostJobIds, ["job-retire-1"]);
    assert.equal((await d.status({ principal: owner, jobId: "job-retire-1" })).status, "lost");
    assert.equal((await d.status({ principal: owner, jobId: "job-retire-2" })).status, "running", "the other node's job is untouched");
    assert.equal((await d.getNode({ nodeId: "node-retire-new" })).state, "active");

    // Repeat retire is a successful no-op: no duplicate transition, jobs or audit.
    const repeat = await d.adminRetireNode({ nodeId: "node-retire-old", force: true });
    assert.equal(repeat.state, "removed");
    assert.equal(repeat.alreadyRemoved, true);
    assert.deepEqual(repeat.lostJobIds, []);
    assert.equal((await d.status({ principal: owner, jobId: "job-retire-1" })).status, "lost");
    const audits = await d.listAdminAuditEvents();
    assert.equal(audits.length, 1, "exactly one durable retire audit event");
    assert.equal(audits[0].nodeId, "node-retire-old");
    assert.equal(audits[0].force, true);
    assert.equal(audits[0].outcome, "removed");
    assert.match(audits[0].action, /retire/);
    assert.equal(Number.isFinite(audits[0].ts), true);
    assert.equal(JSON.stringify(audits).includes(oldCredential), false, "audit never carries a credential");
    d.close();

    // After a dispatcher restart the old credential is dead everywhere;
    // the replacement worker still authenticates.
    const second = harness(dbPath);
    let d2 = second.dispatcher;
    try {
      assert.equal((await d2.getNode({ nodeId: "node-retire-old" })).state, "removed", "removed record retained");
      assert.equal((await d2.getNode({ nodeId: "node-retire-old" })).credentialBound, false);
      await assert.rejects(d2.heartbeatNode({ nodeId: "node-retire-old", credential: oldCredential }), isCode("unauthorized"));
      await assert.rejects(d2.claimNext({ nodeId: "node-retire-old", credential: oldCredential }), isCode("unauthorized"));
      await assert.rejects(d2.enrollNode({ nodeId: "node-retire-old", capabilities: ["read", "write"] }), isCode("unauthorized"));
      await assert.rejects(
        d2.enrolNodeWithToken({ enrolmentToken: oldCredential, nodeId: "node-retire-old", capabilities: ["read", "write"] }),
        (error) => error.code === "enrolment_invalid" || error.code === "unauthorized",
      );
      assert.equal((await d2.heartbeatNode({ nodeId: "node-retire-new", credential: newCredential })).state, "active", "replacement still authenticates");
      assert.equal((await d2.listAdminAuditEvents()).length, 1, "audit survives restart without duplication");
      assert.equal((await d2.fleetSnapshot()).summary.removed, 2, "both self-removed and retired nodes count once as removed");
    } finally { d2.close(); }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("admin retire: genuinely peer-bound (tailnet-mac) fixture is peer-bound before retirement and unbound after", async () => {
  // Peer binding exists only on a tailnet-mac enrolment: a peer-bound
  // enrolment token plus the verified peer identity and a worker MCP
  // endpoint, on a dispatcher explicitly configured with a tailnet
  // bind. A local enrolment (like node-retire-old above) starts with
  // peerBound=false, so only a fixture like this can prove retirement
  // actually clears a real binding.
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-jobs-retire-peer-"));
  const dbPath = join(dir, "jobs.sqlite");
  const peerId = "peer-mac-retire-1";
  const mcpEndpoint = "https://mac-retire.tailnet.example.test/mcp";
  const tailnet = { bind: "100.64.1.2:8443", serverId: "dispatcher-vps-1", allowRemote: true };
  const peerHarness = (path) => {
    let t = NOW;
    let n = 0;
    const dispatcher = createJobDispatcher({
      path,
      now: () => t,
      idGenerator: () => `id-${++n}`,
      tailnet,
    });
    seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
    return { dispatcher, tick(ms = 1_000) { t += ms; return t; } };
  };
  let peerCredential;
  try {
    const first = peerHarness(dbPath);
    const d = first.dispatcher;
    const token = await d.createEnrolmentToken({ nodeId: "node-retire-peer", peerId });
    const enrolled = await d.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId: "node-retire-peer",
      kind: "tailnet-mac",
      peerId,
      mcpEndpoint,
      capabilities: ["read", "write"],
      labels: { host: "mac" },
      os: "darwin/arm64",
      freeCpu: 4, freeRamMb: 8192, freeSlots: 2, load: 0.1,
      cliLogin: "mac-user", cliAccount: "acct-retire",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    peerCredential = enrolled.credential;
    assert.equal(typeof peerCredential, "string");
    // Bound before retirement — the precondition the local-node fixture
    // in the previous test could not provide.
    assert.equal(enrolled.peerBound, true, "tailnet-mac enrolment is peer-bound");
    assert.equal(enrolled.peerId, peerId);
    const before = await d.getNode({ nodeId: "node-retire-peer" });
    assert.equal(before.peerBound, true, "peer-bound before retirement");
    assert.equal(before.credentialBound, true);
    assert.equal((await d.heartbeatNode({ nodeId: "node-retire-peer", credential: peerCredential, peerId })).state, "active", "peer-bound credential authenticates before retirement");

    const retired = await d.adminRetireNode({ nodeId: "node-retire-peer" });
    assert.equal(retired.state, "removed");
    assert.equal(retired.peerBound, false, "peer binding cleared by retirement");
    assert.equal(retired.credentialBound, false, "credential cleared by retirement");
    const after = await d.getNode({ nodeId: "node-retire-peer" });
    assert.equal(after.state, "removed", "removed record retained");
    assert.equal(after.peerBound, false, "peer binding stays cleared");
    assert.equal(after.credentialBound, false);
    await assert.rejects(
      d.heartbeatNode({ nodeId: "node-retire-peer", credential: peerCredential, peerId }),
      isCode("unauthorized"),
      "old peer-bound credential is dead after retirement",
    );
    d.close();

    // The cleared binding and the dead credential survive a restart.
    const second = peerHarness(dbPath);
    const d2 = second.dispatcher;
    try {
      const reopened = await d2.getNode({ nodeId: "node-retire-peer" });
      assert.equal(reopened.state, "removed");
      assert.equal(reopened.peerBound, false, "peer binding remains cleared across restart");
      assert.equal(reopened.credentialBound, false);
      await assert.rejects(
        d2.heartbeatNode({ nodeId: "node-retire-peer", credential: peerCredential, peerId }),
        isCode("unauthorized"),
      );
    } finally { d2.close(); }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// --- Retention (NOT-1995): finished jobs are deleted after the limit ---
//
// These tests drive only entry points that already existed before the
// retention change (the dispatcher daemon service and its sweep, plus
// the dispatcher's submit/claim/complete/status/list/readEvents/
// listCallbacks/heartbeatNode methods), so that on a tree without the
// retention change they fail on their assertions — the daemon sweep
// simply never deletes the old job — instead of failing to import or
// call a new symbol.

const DAY_MS = 86_400_000;

// A callback spawn double that always acknowledges (exit 0).
function ackSpawn() {
  return (cmd, argv) => {
    const child = new EventEmitter();
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    queueMicrotask(() => child.emit("close", 0, null));
    return child;
  };
}

// Acknowledge every delivery except job-old-pending, whose hook always
// fails (exit 1) so its callback stays pending across sweeps.
function selectiveAckSpawn() {
  return (cmd, argv) => {
    const child = new EventEmitter();
    const code = String(argv?.join(" ")).includes("job-old-pending") ? 1 : 0;
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    queueMicrotask(() => child.emit("close", code, null));
    return child;
  };
}

function retentionHeadroom(t) {
  return {
    contract: "runner.fleet.headroom.v1", observedAt: t, load1: 0.8, cpuCount: 4,
    availableMemoryMiB: 4096, swapUsedMiB: 0, runningJobIds: [],
    accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
  };
}

async function waitUntilGone(d, owner, jobId, timeoutMs = 3_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      // eslint-disable-next-line no-await-in-loop
      await d.status({ principal: owner, jobId });
    } catch (error) {
      if (isCode("not_found")(error)) return true;
      throw error;
    }
    // eslint-disable-next-line no-await-in-loop
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  return false;
}

test("daemon sweep deletes acked terminal jobs past 8 days with their rows and events, keeps pending/held/deferred/newer/active jobs", async () => {
  const { DatabaseSync } = await import("node:sqlite");
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-retention-"));
  const stateDir = join(dir, "state");
  const dbPath = join(stateDir, "dispatcher.db");
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const PRUNE_AT = NOW + 9 * DAY_MS;
  let t = NOW;
  let service = null;
  const savedRetentionEnv = process.env.AGENT_RUNNER_RETENTION_DAYS;
  try {
    delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    // Phase 1: seed the jobs with the daemon sweep effectively off, so
    // nothing prunes (or expires) them while they are being built.
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 3_600_000,
      wakeHook: "/hooks/wake",
      callbackSpawn: selectiveAckSpawn(),
    });
    let d = service.dispatcher;
    seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
    await d.enrollNode({
      nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, headroom: retentionHeadroom(t),
    });
    async function finishJob(id) {
      await d.submit({ principal: owner, job: makeJob(id) });
      const claimed = await d.claimNext({ nodeId: "node-1" });
      assert.equal(claimed.jobId, id);
      return claimed;
    }
    async function completeJob(id, claimed) {
      t += 1_000;
      return d.complete({
        jobId: id, nodeId: "node-1", attemptId: claimed.attemptId,
        fencingToken: claimed.fencingToken, status: "completed", exitCode: 0,
      });
    }
    async function freshHeadroom() {
      await d.heartbeatNode({ nodeId: "node-1", headroom: retentionHeadroom(t) });
    }
    const ackedClaim = await finishJob("job-old-acked");
    await completeJob("job-old-acked", ackedClaim);
    const pendingClaim = await finishJob("job-old-pending");
    await completeJob("job-old-pending", pendingClaim);
    const heldClaim = await finishJob("job-old-held");
    await completeJob("job-old-held", heldClaim);
    // Seed the held callback directly: a held row with no durable
    // deferred-publication descriptor is never dispatched or recovered.
    const rawHeld = new DatabaseSync(dbPath);
    try {
      rawHeld.prepare("UPDATE callback_outbox SET status = 'held' WHERE job_id = ?").run("job-old-held");
    } finally {
      rawHeld.close();
    }
    const deferredClaim = await finishJob("job-old-deferred");
    await completeJob("job-old-deferred", deferredClaim);
    await d.dispatchCallbacks({});
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-acked" }))[0].status, "acked");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-deferred" }))[0].status, "acked");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-pending" }))[0].status, "pending");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-held" }))[0].status, "held");
    // An outstanding deferred publication keeps its (acked) job alive.
    const rawDeferred = new DatabaseSync(dbPath);
    try {
      rawDeferred.prepare(
        "INSERT INTO deferred_publications (job_id, descriptors_json, created_at, updated_at) VALUES (?, ?, ?, ?)",
      ).run("job-old-deferred", JSON.stringify([{ jobId: "job-old-deferred" }]), NOW, NOW);
    } finally {
      rawDeferred.close();
    }
    await d.submit({ principal: owner, job: makeJob("job-old-running") });
    assert.equal((await d.claimNext({ nodeId: "node-1" })).jobId, "job-old-running");
    // Boundary jobs around the default limit at PRUNE_AT: one finished
    // just over 8 days before it, one just under.
    t = PRUNE_AT - 8 * DAY_MS - 3_000;
    await freshHeadroom();
    const outsideClaim = await finishJob("job-just-outside");
    await completeJob("job-just-outside", outsideClaim);
    await d.dispatchCallbacks({});
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-just-outside" }))[0].status, "acked");
    t = PRUNE_AT - 8 * DAY_MS + 1_000;
    await freshHeadroom();
    const insideClaim = await finishJob("job-just-inside");
    await completeJob("job-just-inside", insideClaim);
    await d.dispatchCallbacks({});
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-just-inside" }))[0].status, "acked");
    await d.submit({ principal: owner, job: makeJob("job-old-queued") });
    // Make the active jobs genuinely old: claim/submit stamps carry the
    // boundary-seeding time, so age their rows to the old cohort.
    const rawAge = new DatabaseSync(dbPath);
    try {
      rawAge.prepare(
        "UPDATE jobs SET updated_at = ?, lease_expires_at = ? WHERE job_id IN (?, ?)",
      ).run(NOW, NOW + 60_000, "job-old-running", "job-old-queued");
    } finally {
      rawAge.close();
    }
    const keptIds = ["job-old-deferred", "job-old-pending", "job-old-held", "job-just-inside", "job-old-running", "job-old-queued"];
    const keptSeqs = {};
    for (const id of keptIds) {
      keptSeqs[id] = (await d.readEvents({ principal: owner, jobId: id, afterSeq: 0 })).events.length;
      assert.ok(keptSeqs[id] > 0, `${id} has events before the sweep`);
    }
    assert.ok((await d.readEvents({ principal: owner, jobId: "job-old-acked", afterSeq: 0 })).events.length > 0);

    // Phase 2: restart the daemon at PRUNE_AT with a fast sweep and let
    // the sweep itself do the retention work.
    t = PRUNE_AT;
    await service.close();
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 10,
      wakeHook: "/hooks/wake",
      callbackSpawn: selectiveAckSpawn(),
    });
    d = service.dispatcher;

    // The kept kinds are verified first: they must survive the sweep.
    assert.equal((await d.status({ principal: owner, jobId: "job-old-deferred" })).status, "completed");
    assert.equal((await d.status({ principal: owner, jobId: "job-old-pending" })).status, "completed");
    assert.equal((await d.status({ principal: owner, jobId: "job-old-held" })).status, "completed");
    assert.equal((await d.status({ principal: owner, jobId: "job-just-inside" })).status, "completed");
    assert.equal((await d.status({ principal: owner, jobId: "job-old-running" })).status, "running");
    assert.equal((await d.status({ principal: owner, jobId: "job-old-queued" })).status, "queued");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-pending" }))[0].status, "pending");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-held" }))[0].status, "held");

    // Now the deletion itself: the acked old job and the job finished
    // just over 8 days ago are gone, within the default 8-day limit.
    assert.ok(
      await waitUntilGone(d, owner, "job-old-acked"),
      "daemon sweep deleted the acked terminal job finished more than 8 days ago",
    );
    assert.ok(
      await waitUntilGone(d, owner, "job-just-outside"),
      "daemon sweep deleted the terminal job finished just over 8 days ago",
    );
    await assert.rejects(d.status({ principal: owner, jobId: "job-old-acked" }), isCode("not_found"));
    await assert.rejects(d.readEvents({ principal: owner, jobId: "job-old-acked", afterSeq: 0 }), isCode("not_found"));
    const rawAfter = new DatabaseSync(dbPath);
    try {
      for (const goneId of ["job-old-acked", "job-just-outside"]) {
        for (const [table, column] of [["jobs", "job_id"], ["events", "job_id"], ["callback_outbox", "job_id"], ["deferred_publications", "job_id"], ["job_input_files", "job_id"]]) {
          const row = rawAfter.prepare(`SELECT COUNT(*) AS n FROM ${table} WHERE ${column} = ?`).get(goneId);
          assert.equal(row.n, 0, `no ${table} rows remain for the deleted job ${goneId}`);
        }
      }
      for (const id of keptIds) {
        const row = rawAfter.prepare("SELECT COUNT(*) AS n FROM events WHERE job_id = ?").get(id);
        assert.equal(row.n, keptSeqs[id], `${id} keeps its events (raw rows)`);
      }
      const deferredRow = rawAfter.prepare("SELECT COUNT(*) AS n FROM deferred_publications WHERE job_id = ?").get("job-old-deferred");
      assert.equal(deferredRow.n, 1, "the deferred publication row remains");
    } finally {
      rawAfter.close();
    }
    for (const id of keptIds) {
      assert.equal(
        (await d.readEvents({ principal: owner, jobId: id, afterSeq: 0 })).events.length,
        keptSeqs[id],
        `${id} keeps its events after the sweep`,
      );
    }
    assert.deepEqual((await d.list({ principal: owner })).map((j) => j.jobId).sort(), [...keptIds].sort());

    // Phase 3: a reopened database does not resurrect the deleted
    // job's callback (its outbox row was deleted with the job).
    await service.close();
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 3_600_000,
      wakeHook: "/hooks/wake",
      callbackSpawn: selectiveAckSpawn(),
    });
    d = service.dispatcher;
    await assert.rejects(d.status({ principal: owner, jobId: "job-old-acked" }), isCode("not_found"));
    assert.deepEqual(await d.listCallbacks({ principal: owner, jobId: "job-old-acked" }), []);
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-pending" }))[0].status, "pending");
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-old-held" }))[0].status, "held");
  } finally {
    if (savedRetentionEnv === undefined) delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    else process.env.AGENT_RUNNER_RETENTION_DAYS = savedRetentionEnv;
    if (service) await service.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("AGENT_RUNNER_RETENTION_DAYS=0 deletes nothing; the default daemon then deletes the same job", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-retention-zero-"));
  const stateDir = join(dir, "state");
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  let t = NOW;
  let service = null;
  const savedRetentionEnv = process.env.AGENT_RUNNER_RETENTION_DAYS;
  try {
    process.env.AGENT_RUNNER_RETENTION_DAYS = "0";
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 10,
      wakeHook: "/hooks/wake",
      callbackSpawn: ackSpawn(),
    });
    let d = service.dispatcher;
    seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
    await d.enrollNode({
      nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, headroom: retentionHeadroom(t),
    });
    await d.submit({ principal: owner, job: makeJob("job-retention-zero") });
    const claimed = await d.claimNext({ nodeId: "node-1" });
    t += 1_000;
    await d.complete({
      jobId: "job-retention-zero", nodeId: "node-1", attemptId: claimed.attemptId,
      fencingToken: claimed.fencingToken, status: "completed", exitCode: 0,
    });
    await d.dispatchCallbacks({});
    assert.equal((await d.listCallbacks({ principal: owner, jobId: "job-retention-zero" }))[0].status, "acked");
    // Thirty days pass and several sweeps run: with retention off the
    // finished job must still be there.
    t += 30 * DAY_MS;
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(
      (await d.status({ principal: owner, jobId: "job-retention-zero" })).status,
      "completed",
      "AGENT_RUNNER_RETENTION_DAYS=0 keeps a finished job 30 days old",
    );
    await service.close();
    delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 10,
      wakeHook: "/hooks/wake",
      callbackSpawn: ackSpawn(),
    });
    d = service.dispatcher;
    assert.ok(
      await waitUntilGone(d, owner, "job-retention-zero"),
      "with the default setting the daemon sweep deleted a job finished more than 8 days ago",
    );
  } finally {
    if (savedRetentionEnv === undefined) delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    else process.env.AGENT_RUNNER_RETENTION_DAYS = savedRetentionEnv;
    if (service) await service.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("invalid AGENT_RUNNER_RETENTION_DAYS fails daemon startup naming the setting", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-retention-invalid-"));
  const stateDir = join(dir, "state");
  let service = null;
  const savedRetentionEnv = process.env.AGENT_RUNNER_RETENTION_DAYS;
  try {
    process.env.AGENT_RUNNER_RETENTION_DAYS = "soon";
    await assert.rejects(
      async () => {
        service = await startDispatcherService({
          bind: "127.0.0.1:0",
          stateDir,
          log: () => {},
          now: () => NOW,
          sweepIntervalMs: 10,
          wakeHook: "/hooks/wake",
          callbackSpawn: ackSpawn(),
        });
      },
      /AGENT_RUNNER_RETENTION_DAYS/,
      "daemon startup fails naming AGENT_RUNNER_RETENTION_DAYS",
    );
  } finally {
    if (savedRetentionEnv === undefined) delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    else process.env.AGENT_RUNNER_RETENTION_DAYS = savedRetentionEnv;
    if (service) await service.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
