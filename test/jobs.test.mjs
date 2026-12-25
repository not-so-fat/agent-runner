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
import { createJobDispatcher, JobError } from "../src/jobs.js";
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

function harness(path = ":memory:") {
  let t = NOW;
  let n = 0;
  const dispatcher = createJobDispatcher({
    path,
    now: () => t,
    idGenerator: () => `id-${++n}`,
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
    tick(120_000); // exactly to the claim's expiresAt (default lease 120_000 ms)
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

test("tie-break: with equal running counts the non-dispatcher-host node gets the job", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    const target = portableJob("portable-tie");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "equal counts: the dispatcher-host node yields");
    const claimed = await d.claimNext({ nodeId: "node-mac" });
    assert.equal(claimed.jobId, target.id, "equal counts: the non-dispatcher-host node wins");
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

test("least busy first: after 30000 ms queued the comparison is skipped and the VPS node gets the job", async () => {
  const { dispatcher: d, tick } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    await enrollVpsAndMac(d);
    const target = portableJob("portable-aged");
    await d.submit({ principal: owner, job: target });
    tick();
    assert.equal(await d.claimNext({ nodeId: "node-vps" }), null, "fresh job: the idle Mac node wins the tie");
    tick(30_000);
    const claimed = await d.claimNext({ nodeId: "node-vps" });
    assert.equal(claimed.jobId, target.id, "queued 30000 ms: the VPS node no longer yields");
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
          h.tick(120_000);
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
    await d.list({ principal: owner });
    assert.equal(existsSync(fileFor(entry.sha256)), true, "still present at 23 hours");
    h.tick(3600_000);
    assert.equal(h.tick(0) - stagedAt, 24 * 3600_000);
    await d.list({ principal: owner });
    assert.equal(existsSync(fileFor(entry.sha256)), false, "gone once 24 hours pass");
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
