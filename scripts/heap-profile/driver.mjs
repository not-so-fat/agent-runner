// Heap-profile driver for NOT-1843 (see docs/heap-profile-not-1843.md).
// Drives an in-process dispatcher at VPS shape and writes a V8 heap snapshot.
// Usage:
//   node --expose-gc scripts/heap-profile/driver.mjs prepare <root> <dbPath> <jobs> <eventsPerJob>
//   node --expose-gc scripts/heap-profile/driver.mjs measure <root> <dbPath> <peak|settled> <out.heapsnapshot> <reads> <hold>
// `root` is a checkout tree whose src/jobs.js is imported (use a pre-fix
// checkout to reproduce the "before" numbers). `peak` keeps the last <hold>
// seq-0 read results live in globalThis.heldResults so the snapshot retains
// the per-read object graph; `settled` drops every result and snapshots
// after a forced GC. The same prepared DB is reopened (copied per run) for
// peak and settled so both snapshots see identical data.
import { pathToFileURL } from "node:url";
import { join } from "node:path";
import { writeFileSync } from "node:fs";
import v8 from "node:v8";
import { pipeline } from "node:stream/promises";
import { Readable } from "node:stream";

const [mode, root, dbPath, a3, a4, a5, a6] = process.argv.slice(2);
const imp = (p) => import(pathToFileURL(join(root, p)).href);
const { GOLDEN_VECTORS, PROTOCOL_VERSION } = await imp("src/protocol.js");
const { createJobDispatcher } = await imp("src/jobs.js");
const { seedDeckKey } = await imp("test/seed-deck-key.mjs");
const { discoverLocalCapabilities } = await imp("src/adapters.js");

const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: { PATH: "/usr/bin:/bin", HOME: "/home/fixture", ANTHROPIC_API_KEY: "fixture-anthropic-key", OPENAI_API_KEY: "fixture-openai-key", CURSOR_API_KEY: "fixture-cursor-key" },
  binaryAvailable: () => true,
  fileExists: () => false,
});
const TEXT = "x".repeat(1600); // ~1.7 KB per log event_json
let t = 1_700_000_000_000;
let n = 0;
const dispatcher = createJobDispatcher({ path: dbPath, now: () => t, idGenerator: () => `id-${++n}` });
const owner = { ownerId: "owner-a", sessionId: "s1" };
const g = GOLDEN_VECTORS.deckEditJob;

function gc() { if (global.gc) { global.gc(); global.gc(); } }
function mem(label) {
  const m = process.memoryUsage();
  console.log(JSON.stringify({ label, heapUsedMB: +(m.heapUsed / 1048576).toFixed(1), rssMB: +(m.rss / 1048576).toFixed(1), externalMB: +(m.external / 1048576).toFixed(1) }));
  return m;
}
async function enroll() {
  seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
  await dispatcher.enrollNode({ nodeId: "node-1", capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES });
}
async function makeJob(id) {
  const job = { contractVersion: "2.0.0", id, clientId: "claude", mode: g.mode, deckId: g.deckId.replace(/^deck-/, ""), workspace: { path: g.workspace.path }, prompt: g.prompt, wakeTarget: g.wakeTarget };
  await dispatcher.submit({ principal: owner, job, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant) });
  return dispatcher.claimNext({ nodeId: "node-1" });
}

if (mode === "prepare") {
  const JOBS = Number(a3), EVENTS = Number(a4);
  await enroll();
  for (let j = 0; j < JOBS; j++) {
    const id = `job-heap-${j}`;
    const claim = await makeJob(id);
    for (let i = 0; i < EVENTS; i++) {
      t += 1;
      await dispatcher.appendLog({ jobId: id, nodeId: "node-1", attemptId: claim.attemptId, fencingToken: claim.fencingToken, stream: "stdout", text: `${id}:${i}:${TEXT}` });
    }
  }
  gc(); mem("prepared");
  dispatcher.close();
} else if (mode === "measure") {
  const measureMode = a3, outPath = a4, READS = Number(a5), HOLD = Number(a6);
  await enroll();
  const { snapshot } = await dispatcher.status({ principal: owner, jobId: "job-heap-0" });
  console.log(JSON.stringify({ job0Seq: snapshot.seq }));
  const held = [];
  globalThis.heldResults = held; // retaining path: globalThis -> heldResults -> result -> events
  let maxEvents = 0;
  for (let r = 0; r < READS; r++) {
    const result = await dispatcher.readEvents({ principal: owner, jobId: "job-heap-0", afterSeq: 0 });
    maxEvents = Math.max(maxEvents, result.events.length);
    if (measureMode === "peak" && r >= READS - HOLD) held.push(result);
    if (measureMode === "settled" && r % 10 === 0) await dispatcher.status({ principal: owner, jobId: "job-heap-0" });
  }
  console.log(JSON.stringify({ measureMode, reads: READS, held: held.length, maxEventsPerRead: maxEvents }));
  gc(); mem(measureMode + "-after-gc");
  const snap = v8.getHeapSnapshot();
  await pipeline(Readable.from(snap), (await import("node:fs")).createWriteStream(outPath));
  console.log(JSON.stringify({ wrote: outPath }));
  dispatcher.close();
} else {
  console.error("unknown mode " + mode); process.exit(2);
}
