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
