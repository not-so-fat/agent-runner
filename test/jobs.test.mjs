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
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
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

const sha256Of = (bytes) => createHash("sha256").update(bytes).digest("hex");

function repoJobWithInputs(id, inputFiles) {
  const g = GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: {
      repository: "not-so-fat/agent-runner",
      ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    inputFiles,
  };
}

async function enrollInputNode(d, nodeId = "node-1") {
  const token = await d.createEnrolmentToken({ nodeId });
  const enrolled = await d.enrolNodeWithToken({
    enrolmentToken: token.enrolmentToken,
    nodeId,
    capabilities: ["read", "write"],
    labels: { host: "vps" },
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: { ...ALL_RUNTIME_CAPABILITIES, inputFiles: true },
  });
  return enrolled.credential;
}

function listFilesRecursive(dir) {
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
    entry.isDirectory() ? listFilesRecursive(join(dir, entry.name)) : [join(dir, entry.name)]);
}

async function stageBytes(d, ownerId, bytes, sha256 = sha256Of(bytes)) {
  const CHUNK = 4_194_304;
  let last = null;
  for (let offset = 0; offset < bytes.length; offset += CHUNK) {
    const piece = bytes.subarray(offset, Math.min(bytes.length, offset + CHUNK));
    // eslint-disable-next-line no-await-in-loop
    last = await d.stageInputFile({
      principal: { ownerId }, sha256, sizeBytes: bytes.length, offset,
      dataBase64: piece.toString("base64"),
    });
  }
  return last;
}

test("input files: a 9 MiB file staged in three calls is bound at submit and read back under the claim with its declared SHA-256", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-inputs-"));
  const dbPath = join(dir, "jobs.sqlite");
  const { dispatcher: d } = harness(dbPath);
  const owner = { ownerId: "owner-a" };
  try {
    const bytes = Buffer.alloc(9 * 1024 * 1024);
    for (let i = 0; i < bytes.length; i += 1) bytes[i] = i % 251;
    const sha256 = sha256Of(bytes);
    const staged = await stageBytes(d, "owner-a", bytes, sha256);
    assert.equal(staged.complete, true);
    assert.equal(staged.bytesReceived, bytes.length);

    // Re-staging a held file returns at once, without bytes.
    const again = await d.stageInputFile({
      principal: owner, sha256, sizeBytes: bytes.length, offset: 0,
      dataBase64: Buffer.from("x").toString("base64"),
    });
    assert.equal(again.alreadyHeld, true);
    assert.equal(again.complete, true);

    const credential = await enrollInputNode(d);
    const job = repoJobWithInputs("job-inputs-big", [
      { path: "ticket/big.bin", sha256, sizeBytes: bytes.length },
    ]);
    const submitted = await d.submit({ principal: owner, job });
    assert.equal(submitted.status, "queued");
    assert.deepEqual(submitted.job.inputFiles, job.inputFiles);

    const claimed = await d.claimNext({ nodeId: "node-1", credential });
    assert.ok(claimed, "the input-file job is claimable by a node reporting inputFiles");
    const fence = {
      jobId: job.id, nodeId: "node-1", credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const parts = [];
    let eof = false;
    for (let offset = 0; !eof; offset += parts.at(-1).length) {
      // eslint-disable-next-line no-await-in-loop
      const read = await d.readInputFile({ ...fence, sha256, offset, length: 4_194_304 });
      parts.push(Buffer.from(read.dataBase64, "base64"));
      eof = read.eof;
    }
    assert.equal(parts.length, 3, "9 MiB reads in three 4 MiB-capped calls");
    assert.equal(sha256Of(Buffer.concat(parts)), sha256);

    await d.complete({ ...fence, status: "completed", exitCode: 0 });
    assert.deepEqual(listFilesRecursive(join(dir, "input-files")), [], "the job's files are gone after completion");
  } finally {
    d.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("input files: unstaged, other-owner and wrong-size declarations are refused input_file_missing with no job row", async () => {
  const { dispatcher: d } = harness();
  const ownerA = { ownerId: "owner-a" };
  try {
    await enrollInputNode(d);
    const isMissing = (path) => (error) => error instanceof JobError
      && error.code === "input_file_missing"
      && error.message.includes(path);

    // Never staged at all.
    const unstagedSha = sha256Of(Buffer.from("never staged"));
    await assert.rejects(
      d.submit({
        principal: ownerA,
        job: repoJobWithInputs("job-inputs-unstaged", [
          { path: "a/unstaged.bin", sha256: unstagedSha, sizeBytes: 12 },
        ]),
      }),
      isMissing("a/unstaged.bin"),
    );

    // Staged by a different owner.
    const otherBytes = Buffer.from("staged by owner-b");
    const otherSha = sha256Of(otherBytes);
    await stageBytes(d, "owner-b", otherBytes, otherSha);
    await assert.rejects(
      d.submit({
        principal: ownerA,
        job: repoJobWithInputs("job-inputs-other-owner", [
          { path: "a/other.bin", sha256: otherSha, sizeBytes: otherBytes.length },
        ]),
      }),
      isMissing("a/other.bin"),
    );

    // Staged by this owner, but the job declares a different sizeBytes.
    const mine = Buffer.from("hello world");
    const mineSha = sha256Of(mine);
    await stageBytes(d, "owner-a", mine, mineSha);
    await assert.rejects(
      d.submit({
        principal: ownerA,
        job: repoJobWithInputs("job-inputs-wrong-size", [
          { path: "a/wrong-size.bin", sha256: mineSha, sizeBytes: mine.length + 1 },
        ]),
      }),
      isMissing("a/wrong-size.bin"),
    );

    assert.deepEqual(await d.list({ principal: ownerA }), [], "no job row was written for any refused submit");
  } finally {
    d.close();
  }
});

test("input files: final-piece integrity mismatch discards the file; wrong offset refuses and held bytes are unchanged; repeating the last piece is a no-op", async () => {
  const { dispatcher: d } = harness();
  const principal = { ownerId: "owner-a" };
  try {
    const content = Buffer.from("abcdefghij");
    const sha256 = sha256Of(content);
    const piece = (bytes, offset, declaredSha = sha256, sizeBytes = content.length) => d.stageInputFile({
      principal, sha256: declaredSha, sizeBytes, offset, dataBase64: bytes.toString("base64"),
    });

    const first = await piece(content.subarray(0, 5), 0);
    assert.equal(first.bytesReceived, 5);
    assert.equal(first.complete, false);

    // Repeating the last accepted piece verbatim changes nothing.
    const repeated = await piece(content.subarray(0, 5), 0);
    assert.equal(repeated.repeated, true);
    assert.equal(repeated.bytesReceived, 5);

    // A piece at the wrong offset is refused and held bytes unchanged:
    // the correct next piece still completes the file afterwards.
    await assert.rejects(piece(content.subarray(5), 3), isCode("input_file_offset_mismatch"));
    const done = await piece(content.subarray(5), 5);
    assert.equal(done.complete, true);
    assert.equal(done.bytesReceived, content.length);

    // A final piece whose bytes do not match the declared sha256 is
    // refused input_file_integrity_mismatch and the file is not held:
    // staging the correct bytes from offset 0 then succeeds.
    const wrongSha = sha256Of(Buffer.from("ZZZZ"));
    await assert.rejects(
      piece(Buffer.from("aaaa"), 0, wrongSha, 4),
      isCode("input_file_integrity_mismatch"),
    );
    const restaged = await piece(Buffer.from("ZZZZ"), 0, wrongSha, 4);
    assert.equal(restaged.complete, true);
  } finally {
    d.close();
  }
});

test("input files: readInputFile refuses stale fence, wrong credential and terminal jobs with the fence errors", async () => {
  const { dispatcher: d } = harness();
  const owner = { ownerId: "owner-a" };
  try {
    const bytes = Buffer.from("fenced input bytes");
    const sha256 = sha256Of(bytes);
    await stageBytes(d, "owner-a", bytes, sha256);
    const credential = await enrollInputNode(d);
    const job = repoJobWithInputs("job-inputs-fence", [
      { path: "ticket/fenced.txt", sha256, sizeBytes: bytes.length },
    ]);
    await d.submit({ principal: owner, job });
    const claimed = await d.claimNext({ nodeId: "node-1", credential });
    const fence = {
      jobId: job.id, nodeId: "node-1",
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const read = (extra) => d.readInputFile({ ...fence, credential, sha256, offset: 0, length: 1024, ...extra });

    assert.equal(Buffer.from((await read({})).dataBase64, "base64").toString(), "fenced input bytes");
    await assert.rejects(read({ fencingToken: claimed.fencingToken + 9 }), isCode("stale_fence"));
    await assert.rejects(read({ credential: "wrong-credential" }), isCode("unauthorized"));

    await d.complete({ ...fence, credential, status: "completed", exitCode: 0 });
    await assert.rejects(read({}), isCode("already_terminal"));
  } finally {
    d.close();
  }
});

test("input files: a job's files are deleted when it fails, is canceled or is lost", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-inputs-terminal-"));
  const dbPath = join(dir, "jobs.sqlite");
  const { dispatcher: d, tick } = harness(dbPath);
  const owner = { ownerId: "owner-a" };
  const inputRoot = join(dir, "input-files");
  try {
    const credential = await enrollInputNode(d);
    const stageAndSubmit = async (id, label) => {
      const bytes = Buffer.from(`bytes for ${label}`);
      const sha256 = sha256Of(bytes);
      await stageBytes(d, "owner-a", bytes, sha256);
      const job = repoJobWithInputs(id, [{ path: `ticket/${label}.txt`, sha256, sizeBytes: bytes.length }]);
      await d.submit({ principal: owner, job });
      assert.ok(listFilesRecursive(inputRoot).length > 0, `${label}: bytes held before terminal`);
      return job;
    };

    // Canceled while queued.
    const canceledJob = await stageAndSubmit("job-inputs-canceled", "canceled");
    await d.cancel({ principal: owner, jobId: canceledJob.id });
    assert.deepEqual(listFilesRecursive(inputRoot), [], "canceled: files gone");

    // Failed by the worker.
    const failedJob = await stageAndSubmit("job-inputs-failed", "failed");
    const failedClaim = await d.claimNext({ nodeId: "node-1", credential });
    await d.complete({
      jobId: failedJob.id, nodeId: "node-1", credential,
      attemptId: failedClaim.attemptId, fencingToken: failedClaim.fencingToken,
      status: "failed", reason: "boom", exitCode: 1,
    });
    assert.deepEqual(listFilesRecursive(inputRoot), [], "failed: files gone");

    // Lost when the lease expires unrefreshed.
    const lostJob = await stageAndSubmit("job-inputs-lost", "lost");
    const lostClaim = await d.claimNext({ nodeId: "node-1", credential });
    assert.equal(lostClaim.jobId, lostJob.id);
    tick(180_000);
    await d.expireStaleNodes();
    assert.equal((await d.status({ principal: owner, jobId: lostJob.id })).status, "lost");
    assert.deepEqual(listFilesRecursive(inputRoot), [], "lost: files gone");
  } finally {
    d.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("input files: a staged file never bound is present at 23 hours and gone once 24 hours pass", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-inputs-expiry-"));
  const dbPath = join(dir, "jobs.sqlite");
  const { dispatcher: d, tick } = harness(dbPath);
  const principal = { ownerId: "owner-a" };
  try {
    const bytes = Buffer.from("never bound");
    await stageBytes(d, "owner-a", bytes);
    const inputRoot = join(dir, "input-files");
    assert.equal(listFilesRecursive(inputRoot).length, 1);

    tick(23 * 3_600_000);
    assert.deepEqual(await d.list({ principal }), [], "sweep runs at the head of list");
    assert.equal(listFilesRecursive(inputRoot).length, 1, "still present at 23 hours");

    tick(3_600_000);
    await d.list({ principal });
    assert.deepEqual(listFilesRecursive(inputRoot), [], "gone once 24 hours have passed");
  } finally {
    d.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
