// Regression test for NOT-1843: the dispatcher's heap/RSS must stay flat
// under VPS-shaped read volume (thousands of log events per job, repeated
// status/events reads including reads from seq 0).
//
// Before the fix, #eventsAfter materialised and JSON.parse'd every event
// after the cursor on every read. A seq-0 read on a 2,000-event job built a
// ~3.4 MB object graph per call; at ~2.6 reads/s the V8 allocator retained
// ever more 256 KB heap pages for the churn (live heap after a forced GC
// stayed flat, but RSS climbed past 300 MB within 10,000 reads and reached
// 1.2 GB in ~20 minutes on the VPS). Reads are now paged, so per-read
// allocation is bounded and RSS plateaus.
//
// Run: node --expose-gc --test test/heap-bounded.test.mjs

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import { startDispatcherService } from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { discoverLocalCapabilities } from "../src/adapters.js";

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

const JOBS = 20;
const EVENTS_PER_JOB = 2_000;
const READS = 10_000;
const TEXT = "x".repeat(1_600); // ~1.7 KB per log event_json, VPS-shaped.
const MB = 1024 * 1024;

function heapAfterGc() {
  if (typeof global.gc === "function") {
    global.gc();
    global.gc();
  }
  return process.memoryUsage();
}

test("retained heap and RSS stay bounded under repeated seq-0 reads at VPS volume", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-heap-"));
  let t = 1_700_000_000_000;
  let n = 0;
  const dispatcher = createJobDispatcher({
    path: join(dir, "dispatcher.db"),
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  try {
    seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
    await dispatcher.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const owner = { ownerId: "owner-a", sessionId: "s1" };
    const g = GOLDEN_VECTORS.deckEditJob;
    const jobIds = [];
    for (let j = 0; j < JOBS; j += 1) {
      const id = `job-heap-${j}`;
      const job = {
        contractVersion: "2.0.0",
        id,
        clientId: "claude",
        mode: g.mode,
        deckId: g.deckId.replace(/^deck-/, ""),
        workspace: { path: g.workspace.path },
        prompt: g.prompt,
        wakeTarget: g.wakeTarget,
      };
      await dispatcher.submit({ principal: owner, job, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
      const claim = await dispatcher.claimNext({ nodeId: "node-1" });
      assert.equal(claim.jobId, id);
      for (let i = 0; i < EVENTS_PER_JOB; i += 1) {
        t += 1;
        await dispatcher.appendLog({
          jobId: id,
          nodeId: "node-1",
          attemptId: claim.attemptId,
          fencingToken: claim.fencingToken,
          stream: "stdout",
          text: `${id}:${i}:${TEXT}`,
        });
      }
      jobIds.push(id);
    }

    const afterLoad = heapAfterGc();
    const quarterMarks = [];
    let maxEventsPerRead = 0;
    for (let read = 1; read <= READS; read += 1) {
      const jobId = jobIds[read % JOBS];
      const result = await dispatcher.readEvents({ principal: owner, jobId, afterSeq: 0 });
      assert.ok(result.events.length > 0, "seq-0 read returns events");
      maxEventsPerRead = Math.max(maxEventsPerRead, result.events.length);
      if (read % 10 === 0) await dispatcher.status({ principal: owner, jobId });
      if (read % (READS / 4) === 0) quarterMarks.push(heapAfterGc());
    }
    const firstQuarter = quarterMarks[0];
    const lastQuarter = quarterMarks.at(-1);
    assert.ok(firstQuarter && lastQuarter, "measured every quarter");

    const heapGrowthMB = (lastQuarter.heapUsed - firstQuarter.heapUsed) / MB;
    const rssMB = lastQuarter.rss / MB;
    assert.ok(
      heapGrowthMB < 20,
      `heapUsed after GC grew ${heapGrowthMB.toFixed(1)} MB between first and last quarter of ${READS} reads (limit 20 MB; after-load RSS was ${(afterLoad.rss / MB).toFixed(1)} MB)`,
    );
    assert.ok(
      maxEventsPerRead <= 300,
      `one seq-0 read materialised ${maxEventsPerRead} events (bounded page limit 300); RSS after ${READS} reads was ${rssMB.toFixed(1)} MB`,
    );
    assert.ok(
      rssMB < 300,
      `process RSS ${rssMB.toFixed(1)} MB after ${READS} reads exceeds 300 MB (after-load RSS was ${(afterLoad.rss / MB).toFixed(1)} MB)`,
    );
  } finally {
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("paged event reads drain every event in order with advancing cursors", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-heap-page-"));
  let t = 1_700_000_000_000;
  let n = 0;
  const dispatcher = createJobDispatcher({
    path: join(dir, "dispatcher.db"),
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  try {
    seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
    await dispatcher.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const owner = { ownerId: "owner-a", sessionId: "s1" };
    const g = GOLDEN_VECTORS.deckEditJob;
    const job = {
      contractVersion: "2.0.0",
      id: "job-page-1",
      clientId: "claude",
      mode: g.mode,
      deckId: g.deckId.replace(/^deck-/, ""),
      workspace: { path: g.workspace.path },
      prompt: g.prompt,
      wakeTarget: g.wakeTarget,
    };
    await dispatcher.submit({ principal: owner, job, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
    const claim = await dispatcher.claimNext({ nodeId: "node-1" });
    const appended = 450;
    for (let i = 0; i < appended; i += 1) {
      t += 1;
      await dispatcher.appendLog({
        jobId: job.id,
        nodeId: "node-1",
        attemptId: claim.attemptId,
        fencingToken: claim.fencingToken,
        stream: "stdout",
        text: `line-${i}`,
      });
    }

    // Follow cursors to exhaustion: every event arrives exactly once, in
    // seq order, regardless of the per-read page bound.
    const { snapshot } = await dispatcher.status({ principal: owner, jobId: job.id });
    const seqs = [];
    let cursor;
    for (;;) {
      const page = await dispatcher.readEvents({ principal: owner, jobId: job.id, cursor });
      seqs.push(...page.events.map((e) => e.seq));
      cursor = page.cursor;
      if (page.events.length === 0) break;
    }
    assert.deepEqual(seqs, Array.from({ length: snapshot.seq }, (_, i) => i + 1));
    assert.equal(seqs.length, appended + 2);
  } finally {
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("oversized events are bounded by encoded bytes in the query, before materialisation", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-heap-large-"));
  let t = 1_700_000_000_000;
  let n = 0;
  const dispatcher = createJobDispatcher({
    path: join(dir, "dispatcher.db"),
    now: () => t,
    idGenerator: () => `id-${++n}`,
  });
  try {
    seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
    await dispatcher.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    const owner = { ownerId: "owner-a", sessionId: "s1" };
    const g = GOLDEN_VECTORS.deckEditJob;
    async function makeJob(id) {
      const job = {
        contractVersion: "2.0.0",
        id,
        clientId: "claude",
        mode: g.mode,
        deckId: g.deckId.replace(/^deck-/, ""),
        workspace: { path: g.workspace.path },
        prompt: g.prompt,
        wakeTarget: g.wakeTarget,
      };
      await dispatcher.submit({ principal: owner, job, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
      return dispatcher.claimNext({ nodeId: "node-1" });
    }
    async function append(claim, jobId, text) {
      t += 1;
      await dispatcher.appendLog({
        jobId, nodeId: "node-1", attemptId: claim.attemptId, fencingToken: claim.fencingToken,
        stream: "stdout", text,
      });
    }

    // Materialisation bound: 200 events of ~1 MB each. One seq-0 read must
    // never turn all 200 into JS strings (log text is uncapped, so a
    // JS-side byte check after `.all()` still allocates ~200 MB on the
    // read even though it returns a single event). The peak is sampled
    // synchronously after the (synchronous-bodied) read returns and
    // before any GC: rows materialised by the read are unreachable but
    // uncollected at that point, so they still count in heapUsed.
    const largeClaim = await makeJob("job-large-1");
    // Reads start after the small submit/claim preamble events, at the
    // first log event.
    const { snapshot: largePreamble } = await dispatcher.status({ principal: owner, jobId: "job-large-1" });
    const largeText = "y".repeat(1024 * 1024);
    for (let i = 0; i < 200; i += 1) await append(largeClaim, "job-large-1", `${i}:${largeText}`);
    const baseline = heapAfterGc();
    let maxPeakHeapUsed = 0;
    for (let read = 0; read < 5; read += 1) {
      const pending = dispatcher.readEvents({ principal: owner, jobId: "job-large-1", afterSeq: largePreamble.seq });
      maxPeakHeapUsed = Math.max(maxPeakHeapUsed, process.memoryUsage().heapUsed);
      const result = await pending;
      assert.equal(result.events.length, 1, "oversized first event is returned alone (at-least-one rule)");
    }
    const peakGrowthMB = (maxPeakHeapUsed - baseline.heapUsed) / MB;
    assert.ok(
      peakGrowthMB < 64,
      `one read materialised ${peakGrowthMB.toFixed(1)} MB of heap beyond baseline (limit 64 MB); the byte bound must be applied by the query before rows reach JS`,
    );
    const afterLarge = heapAfterGc();
    assert.ok(
      afterLarge.rss / MB < 300,
      `process RSS ${(afterLarge.rss / MB).toFixed(1)} MB after oversized-event reads exceeds 300 MB`,
    );

    // Encoded-byte bound: "é" is 1 UTF-16 code unit but 2 UTF-8 bytes, so
    // a 200,000-char text is ~400 KB of event_json. Two such events are
    // ~800 KB encoded (over the 512 KB page) but only ~400K in string
    // length — a `.length` check would wrongly return both.
    const mbClaim = await makeJob("job-multibyte-1");
    const { snapshot: mbPreamble } = await dispatcher.status({ principal: owner, jobId: "job-multibyte-1" });
    const mbText = "é".repeat(200_000);
    for (let i = 0; i < 4; i += 1) await append(mbClaim, "job-multibyte-1", `${i}:${mbText}`);
    const firstPage = await dispatcher.readEvents({ principal: owner, jobId: "job-multibyte-1", afterSeq: mbPreamble.seq });
    assert.equal(
      firstPage.events.length,
      1,
      `multibyte page returned ${firstPage.events.length} events (${firstPage.events
        .map((e) => Buffer.byteLength(JSON.stringify(e)))
        .join("+")} encoded bytes); the 512 KB bound must charge encoded bytes, not string length`,
    );
    // Paging still advances one oversized event at a time to exhaustion.
    const secondPage = await dispatcher.readEvents({
      principal: owner, jobId: "job-multibyte-1", afterSeq: firstPage.afterSeq,
    });
    assert.equal(secondPage.events.length, 1);
    assert.ok(secondPage.events[0].seq > firstPage.events[0].seq, "cursor advances past the oversized event");
  } finally {
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

// NOT-1972: the fleet snapshot used to run `SELECT * FROM jobs` and
// JSON.parse every stored job on each heartbeat and sweep (6,999 rows /
// 124 MB of JSON / 1.0-1.2 CPU-s per call measured on the VPS). Fleet
// health only needs the live (queued/running) rows plus the distinct
// (client, account) pairs, so a heartbeat, a sweep and a snapshot read
// must parse no finished job's JSON — while fleet consumers still see
// the same live jobs and the same account list, including an account
// named only by finished jobs.
test("fleet heartbeat and sweep parse no finished job JSON at VPS volume", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-heap-fleet-"));
  const dbPath = join(dir, "dispatcher.db");
  let t = 1_700_000_000_000;
  let n = 0;
  const SENTINEL = "FINISHED-JOB-JSON-SENTINEL";
  const FINISHED = 7_000;
  const LIVE = 10;
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const g = GOLDEN_VECTORS.deckEditJob;
  function makeDispatcher() {
    return createJobDispatcher({
      path: dbPath,
      now: () => t,
      idGenerator: () => `id-${++n}`,
    });
  }
  let dispatcher = makeDispatcher();
  try {
    seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
    await dispatcher.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    // The frozen NOT-1972 scenario: 7,000 finished jobs (seeded below)
    // plus exactly 10 live jobs. Zero-padded ids keep lexical order
    // (created_at is constant here) equal to submission order.
    const liveIds = Array.from({ length: LIVE }, (_, i) => `job-live-${String(i + 1).padStart(2, "0")}`);
    for (const id of liveIds) {
      await dispatcher.submit({
        principal: owner,
        job: {
          contractVersion: "2.0.0",
          id,
          clientId: "claude",
          mode: g.mode,
          deckId: g.deckId.replace(/^deck-/, ""),
          workspace: { path: g.workspace.path },
          prompt: "live prompt",
          wakeTarget: g.wakeTarget,
        },
        grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      });
    }
    // Two of the ten live jobs run on the node; the other eight stay queued.
    assert.equal((await dispatcher.claimNext({ nodeId: "node-1" })).jobId, "job-live-01");
    assert.equal((await dispatcher.claimNext({ nodeId: "node-1" })).jobId, "job-live-02");
    dispatcher.close();

    // Seed the finished history directly: 7,000 completed rows whose
    // job_json carries a sentinel (and a VPS-shaped prompt body). Only
    // columns every schema version has are written, so this also stands
    // in for rows stored by an older dispatcher.
    const { DatabaseSync } = await import("node:sqlite");
    const raw = new DatabaseSync(dbPath);
    try {
      const insert = raw.prepare(
        `INSERT INTO jobs (job_id, owner_id, idempotency_key, account_id, job_json, status,
           fencing_token, next_seq, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, 'completed', 1, 2, ?, ?)`,
      );
      raw.exec("BEGIN");
      for (let i = 0; i < FINISHED; i += 1) {
        const id = `job-finished-${i}`;
        insert.run(
          id, owner.ownerId, id, "acct-finished-only",
          JSON.stringify({
            contractVersion: "2.0.0", id, clientId: "claude", mode: "edit",
            prompt: `${SENTINEL}:${"x".repeat(4_096)}`,
          }),
          t + i, t + i,
        );
      }
      raw.exec("COMMIT");
    } finally {
      raw.close();
    }

    dispatcher = makeDispatcher();
    const realParse = JSON.parse;
    let finishedParses = 0;
    let totalParses = 0;
    JSON.parse = (text, ...rest) => {
      if (typeof text === "string") {
        totalParses += 1;
        if (text.includes(SENTINEL)) finishedParses += 1;
      }
      return realParse(text, ...rest);
    };
    let snapshot;
    try {
      await dispatcher.heartbeatNode({ nodeId: "node-1" });
      await dispatcher.expireStaleNodes();
      snapshot = await dispatcher.fleetSnapshot({ principal: owner });
    } finally {
      JSON.parse = realParse;
    }
    assert.equal(
      finishedParses, 0,
      `heartbeat/sweep/snapshot parsed ${finishedParses} finished jobs' JSON out of ${FINISHED} stored (sentinel-bearing parse count must be 0)`,
    );
    assert.ok(
      totalParses <= 500,
      `heartbeat+sweep+snapshot made ${totalParses} JSON.parse calls (bound 500); rows parsed per heartbeat must stay bounded by the live fleet, not the stored history`,
    );
    // Fleet consumers see the same output: all ten live jobs (two
    // running, eight queued), and the account named only by finished jobs.
    assert.equal(liveIds.length, 10, "scenario must exercise exactly ten live jobs");
    assert.deepEqual(
      snapshot.runningJobs.map((j) => j.jobId).sort(),
      ["job-live-01", "job-live-02"],
    );
    assert.deepEqual(
      snapshot.queuedJobs.map((j) => j.jobId),
      ["job-live-03", "job-live-04", "job-live-05", "job-live-06",
        "job-live-07", "job-live-08", "job-live-09", "job-live-10"],
    );
    assert.equal(
      snapshot.runningJobs.length + snapshot.queuedJobs.length, 10,
      "snapshot must surface all ten live jobs",
    );
    assert.ok(
      snapshot.accounts.some((a) => a.clientId === "claude" && a.accountId === "acct-finished-only"
        && a.runningJobCount === 0 && a.queuedJobCount === 0),
      `snapshot accounts lost the finished-only account: ${JSON.stringify(snapshot.accounts)}`,
    );
  } finally {
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

// NOT-1995: retention deletion must run in small batches that yield to
// the event loop, so a node heartbeat is served between batches instead
// of waiting for one long synchronous delete (node:sqlite runs on the
// dispatcher's event loop). This test drives only the pre-existing
// daemon entry point and dispatcher methods: it seeds 250 expired
// acked jobs, restarts the daemon at a time past the default 8-day
// retention, and polls the job list from setImmediate turns while the
// daemon sweep deletes them. The assertions are structural, not
// wall-clock: the observed remaining count must step down in drops of
// at most the 100-job batch bound, and a heartbeat issued at the first
// intermediate count must complete while jobs still remain and before
// deletion finishes.
test("retention deletes in bounded batches and serves a heartbeat between batches", async () => {
  const { EventEmitter } = await import("node:events");
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-retention-batches-"));
  const stateDir = join(dir, "state");
  let t = 1_700_000_000_000;
  const owner = { ownerId: "owner-a", sessionId: "s1" };
  const savedRetentionEnv = process.env.AGENT_RUNNER_RETENTION_DAYS;
  let service = null;
  const ackSpawn = () => {
    const child = new EventEmitter();
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    queueMicrotask(() => child.emit("close", 0, null));
    return child;
  };
  const headroomAt = (at) => ({
    contract: "runner.fleet.headroom.v1", observedAt: at, load1: 0.8, cpuCount: 4,
    availableMemoryMiB: 4096, swapUsedMiB: 0, runningJobIds: [],
    accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
  });
  try {
    delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    // Seed with the daemon sweep effectively off.
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 3_600_000,
      wakeHook: "/hooks/wake",
      callbackSpawn: ackSpawn,
    });
    const d = service.dispatcher;
    seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
    await d.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      headroom: headroomAt(t),
    });
    const g = GOLDEN_VECTORS.deckEditJob;
    const total = 250;
    const jobIds = [];
    for (let j = 0; j < total; j += 1) {
      const id = `job-batch-${j}`;
      jobIds.push(id);
      // eslint-disable-next-line no-await-in-loop
      await d.submit({
        principal: owner,
        job: {
          contractVersion: "2.0.0",
          id,
          clientId: "claude",
          mode: g.mode,
          deckId: g.deckId.replace(/^deck-/, ""),
          workspace: { path: g.workspace.path },
          prompt: "batch prompt",
          wakeTarget: g.wakeTarget,
        },
        grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      });
      // Fresh headroom before each claim: the sample enrolled above
      // goes stale as virtual time advances one second per job.
      // eslint-disable-next-line no-await-in-loop
      await d.heartbeatNode({ nodeId: "node-1", headroom: headroomAt(t) });
      // eslint-disable-next-line no-await-in-loop
      const claim = await d.claimNext({ nodeId: "node-1" });
      assert.equal(claim.jobId, id);
      t += 1_000;
      // eslint-disable-next-line no-await-in-loop
      await d.complete({
        jobId: id, nodeId: "node-1", attemptId: claim.attemptId,
        fencingToken: claim.fencingToken, status: "completed", exitCode: 0,
      });
      // eslint-disable-next-line no-await-in-loop
      await d.dispatchCallbacks({});
    }
    assert.equal((await d.listCallbacks({ principal: owner, jobId: jobIds[0] }))[0].status, "acked");

    // Nine days later every job is past the 8-day default retention.
    // Restart the daemon with a fast sweep and watch the deletion from
    // setImmediate turns, heartbeat included.
    t += 9 * 86_400_000;
    await service.close();
    service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir,
      log: () => {},
      now: () => t,
      sweepIntervalMs: 5,
      wakeHook: "/hooks/wake",
      callbackSpawn: ackSpawn,
    });
    const daemon = service.dispatcher;
    const idSet = new Set(jobIds);
    const observed = [];
    const order = [];
    let heartbeat = null;
    let remainingAtHeartbeat = null;
    const deadline = Date.now() + 2_500;
    while (Date.now() < deadline) {
      // eslint-disable-next-line no-await-in-loop
      const listed = await daemon.list({ principal: owner });
      const remaining = listed.filter((job) => idSet.has(job.jobId)).length;
      if (observed[observed.length - 1] !== remaining) observed.push(remaining);
      if (remaining === 0) break;
      if (remaining < total && remaining > 0 && remainingAtHeartbeat === null) {
        // eslint-disable-next-line no-await-in-loop
        heartbeat = await daemon.heartbeatNode({ nodeId: "node-1" });
        remainingAtHeartbeat = remaining;
        order.push("heartbeat");
      }
      // eslint-disable-next-line no-await-in-loop
      await new Promise((resolve) => setImmediate(resolve));
    }
    if (observed[observed.length - 1] === 0) order.push("prune-done");

    assert.equal(heartbeat?.nodeId, "node-1", "heartbeat was served while the daemon was pruning");
    assert.deepEqual(
      order,
      ["heartbeat", "prune-done"],
      "heartbeat completed before the prune finished",
    );
    assert.ok(
      remainingAtHeartbeat > 0 && remainingAtHeartbeat < total,
      `heartbeat ran between batches (remaining jobs at heartbeat: ${remainingAtHeartbeat} of ${total})`,
    );
    const drops = [];
    for (let i = 1; i < observed.length; i += 1) drops.push(observed[i - 1] - observed[i]);
    assert.ok(
      drops.length >= 2 && Math.max(...drops) <= 100,
      `deletion moved in batches of at most 100 jobs (observed counts: ${observed.join(" -> ")})`,
    );
    assert.equal(observed[observed.length - 1], 0, "all expired jobs are gone");
    assert.deepEqual(await daemon.list({ principal: owner }), [], "all expired jobs are gone");
  } finally {
    if (savedRetentionEnv === undefined) delete process.env.AGENT_RUNNER_RETENTION_DAYS;
    else process.env.AGENT_RUNNER_RETENTION_DAYS = savedRetentionEnv;
    if (service) await service.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
