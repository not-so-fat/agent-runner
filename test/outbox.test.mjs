// Focused checks for the fenced outbox (NOT-1290): remote results and
// transcripts return through an isolated node outbox, published under
// lease to the authorized VPS briefs destination through the
// dispatcher's pre-terminal hook — before any success callback.
//
// Three deterministic cases, doubles and virtual time only, no live
// service calls: (1) a fake CLI writes its exact result bytes into the
// authorized workspace; the worker stages result + separate sequenced
// transcript under the claim fence, the dispatcher hook publishes the
// bundle atomically, the callback fires only after the files exist,
// and a duplicate stage/publish yields the byte-identical result once;
// (2) a completed run with no result file surfaces as failed with the
// transcript still inspectable, and a transcript-only completion
// rejected by the hook leaves the job running until lease expiry marks
// it lost — partials remain inspectable, nothing published; the same
// case races owner transfer, owner cancel and lease expiry into the
// window between bundle preparation and the terminal commit and
// asserts no stale bundle survives, then fails the deferred rename
// after the terminal commit (destination swapped) and asserts the
// callback stays held — never dispatched — until descriptor recovery
// across a restart publishes the bundle and activates it, and the
// same failure recovered in-process by retrying the retained deferred
// commit on the next dispatch (no recoverer configured); (3) direct
// boundary assertions: traversal, symlink (source, intermediate, and
// destination components, plus deterministic check-then-open swap
// races against the no-follow descriptor reads), other-leader,
// wrong/expired fence, ledger and leader-tree destinations, and
// length/hash integrity failures are all rejected without reading
// forbidden trees or publishing anything.

import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { createHash } from "node:crypto";
import {
  existsSync, linkSync, lstatSync, mkdirSync, mkdtempSync, readdirSync,
  readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";

import { GOLDEN_VECTORS, PROTOCOL_VERSION, validateEventSequence } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { createLaunchAdapter, discoverLocalCapabilities } from "../src/adapters.js";
import { createLinuxBudget, unitNameForJobId } from "../src/linux-budget.js";
import {
  OutboxError, RESULT_KIND, TRANSCRIPT_KIND,
  createFencedOutbox, createOutboxPreTerminalHook, createOutboxPublicationRecoverer,
} from "../private/outbox.js";

const NOW = 1_700_000_000_000;
const LEADER = "owner-deck-1";
const OWNER = { ownerId: LEADER };
const PARENT_ENV = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
// Compatible node report (see jobs.test.mjs): fixture nodes enrol
// with a capability report and the current runnerVersion.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    ...PARENT_ENV,
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    OPENAI_API_KEY: "fixture-openai-key",
    CURSOR_API_KEY: "fixture-cursor-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});
const RESULT_BYTES = '{  "ok" : true,\n  "note" : "déjà vu — verbatim" }\n';
const isOutboxCode = (code) => (error) => error instanceof OutboxError && error.code === code;

const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");

function tempRoot(label) {
  return mkdtempSync(join(tmpdir(), `agent-runner-outbox-${label}-`));
}

// One-shot deterministic gate for the pre-terminal hook race case:
// the wrapped hook pauses until released, then runs the prepared
// bundle's afterInner callback (the racing transition) before
// returning to the dispatcher's terminal transaction.
function makeGate() {
  let release;
  let markEntered;
  const promise = new Promise((resolve) => { release = resolve; });
  const enteredPromise = new Promise((resolve) => { markEntered = resolve; });
  return { promise, release, enteredPromise, markEntered, afterInner: null };
}

function intervalCapture() {
  const timers = new Map();
  return {
    timers,
    setIntervalFn(cb, ms) {
      const handle = { cb, ms, unref() {} };
      timers.set(ms, handle);
      return handle;
    },
    clearIntervalFn(handle) {
      for (const [ms, current] of timers) if (current === handle) timers.delete(ms);
    },
  };
}

function makeJob(id, key, workspacePath) {
  const g = GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: workspacePath },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

// Callback hook double: records argv, and at invocation time whether
// the published briefs files already exist (ordering evidence that
// publish-through-the-hook precedes the success callback).
function callbackDouble(onInvoke) {
  const calls = [];
  const spawn = (cmd, argv, opts) => {
    calls.push({ cmd, argv: [...argv], shell: opts?.shell, ...(onInvoke ? onInvoke() : {}) });
    const child = new EventEmitter();
    child.kill = () => queueMicrotask(() => child.emit("close", null, "SIGKILL"));
    queueMicrotask(() => child.emit("close", 0, null));
    return child;
  };
  return { calls, spawn };
}

// Contained fake launcher mirroring test/node.test.mjs: reserves the
// budget and executes the adapter plan exactly once through the fake
// CLI spawnFn, exposing `done`.
function fakeLauncher(budget, spawnFn) {
  return {
    async launch({ jobId, weight, plan, helpers }) {
      const reservation = budget.reserve({ jobId, weight });
      const handle = {
        jobId, weight, reservation, unitName: unitNameForJobId(jobId),
        stopped: false,
        async stop() {
          if (this.stopped) return true;
          this.stopped = true;
          budget.release(jobId);
          return true;
        },
      };
      handle.done = (async () => spawnFn(plan, helpers))();
      handle.done.catch(() => {});
      return handle;
    },
  };
}

function fakeCli({ resultBytes = RESULT_BYTES, sessionId = "session-outbox-1" } = {}) {
  return async (plan) => {
    if (resultBytes !== null) writeFileSync(join(plan.cwd, "result.json"), resultBytes);
    return {
      exitCode: 0,
      lines: [
        `{"type":"system","subtype":"init","session_id":"${sessionId}"}\n`
        + `{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"${sessionId}"}\n`
        + `{"type":"result","subtype":"success","result":"Done.","session_id":"${sessionId}"}\n`,
      ],
    };
  };
}

async function setupWorker({ dispatcher, intervals, cli, budget, outbox, root }) {
  const token = await dispatcher.createEnrolmentToken({ nodeId: "node-vps-1" });
  const pull = createPullNode({
    dispatcher,
    nodeId: "node-vps-1",
    enrolmentToken: token.enrolmentToken,
    enrol: {
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { host: "vps" },
      os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    },
    snapshot: () => ({ capacity: { totalWeight: 10, availableWeight: 10 } }),
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
  });
  await pull.enrol();
  const worker = createLocalWorker({
    pullNode: pull,
    adapter: createLaunchAdapter("claude", { parentEnv: PARENT_ENV, spawnFn: cli }),
    dispatcher,
    budget,
    launcher: fakeLauncher(budget, cli),
    workspaces: [root],
    scratchRoot: join(root, "scratch"),
    deck: { url: "https://deck.example.test" },
    outbox,
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
    cancelPollMs: 1_000,
  });
  return { pull, worker };
}

test("staged result + transcript publish through the pre-terminal hook before the callback; duplicate upload deduplicates byte-identically", async () => {
  const root = tempRoot("happy");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  const destDir = join(briefsRoot, LEADER, "job-outbox-1");
  const destResult = join(destDir, "result.json");
  const order = [];
  let t = NOW;
  let n = 0;
  const now = () => t;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    forbiddenRoots: [join(root, "ledger")],
    allowedSourceRoots: [workspace, join(root, "scratch")],
    now,
  });
  const innerHook = createOutboxPreTerminalHook(outbox);
  const hook = callbackDouble(() => ({
    resultExists: existsSync(destResult),
    transcriptExists: existsSync(join(destDir, "transcript.log")),
    manifestExists: existsSync(join(destDir, "manifest.json")),
  }));
  const d = createJobDispatcher({
    now,
    idGenerator: () => `id-${++n}`,
    callbackHook: "/hooks/wake",
    callbackSpawn: hook.spawn,
    preTerminalHook: async (ctx) => {
      order.push(`hook:${ctx.status}`);
      const published = await innerHook(ctx);
      if (published) order.push("published");
      return published;
    },
  });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    mkdirSync(join(root, "ledger"), { recursive: true });
    const intervals = intervalCapture();
    const budget = createLinuxBudget();
    const { worker } = await setupWorker({
      dispatcher: d, intervals, cli: fakeCli({}), budget, outbox, root,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-outbox-1", "idem-outbox-1", workspace) });
    t += 5_000;
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "completed");
    assert.equal(outcome.intendedStatus, "completed");
    assert.equal(outcome.completionError, null);
    assert.deepEqual(outcome.appendErrors, []);
    assert.deepEqual(order, ["hook:completed", "published"]);
    assert.equal(outcome.publishedDestination, destDir);
    assert.deepEqual(
      [...outcome.artifactRefs].sort(),
      [destResult, join(destDir, "transcript.log")].sort(),
      "outcome carries the published destination refs",
    );

    // Byte-identical result (verbatim bytes, never re-serialized) and a
    // separate transcript artifact, sequenced in the manifest.
    assert.equal(readFileSync(destResult, "utf8"), RESULT_BYTES);
    const manifest = JSON.parse(readFileSync(join(destDir, "manifest.json"), "utf8"));
    assert.equal(manifest.status, "published");
    assert.equal(manifest.leaderId, LEADER);
    assert.equal(manifest.artifacts[RESULT_KIND].sha256, sha256(Buffer.from(RESULT_BYTES, "utf8")));
    assert.equal(manifest.artifacts[RESULT_KIND].sizeBytes, Buffer.byteLength(RESULT_BYTES, "utf8"));
    assert.equal(manifest.artifacts[TRANSCRIPT_KIND].filename, "transcript.log");
    assert.ok(manifest.artifacts[TRANSCRIPT_KIND].seq >= 1);
    assert.notEqual(manifest.artifacts[RESULT_KIND].sha256, manifest.artifacts[TRANSCRIPT_KIND].sha256);
    const transcriptLines = readFileSync(join(destDir, "transcript.log"), "utf8").trim().split("\n");
    assert.ok(transcriptLines.length >= 2, "transcript carries the sequenced streamed events");
    for (const line of transcriptLines) {
      const parsed = JSON.parse(line);
      assert.equal(parsed.sessionId ?? parsed.session_id, "session-outbox-1");
    }

    // Sequenced dispatcher events: staged artifact refs under the fence,
    // exactly one terminal, valid sequence.
    const replay = await d.readEvents({ principal: OWNER, jobId: "job-outbox-1", afterSeq: 0 });
    assert.deepEqual(validateEventSequence(replay.events), { ok: true, errors: [] });
    const artifactEvents = replay.events.filter((e) => e.kind === "artifact");
    assert.deepEqual(artifactEvents.map((e) => e.payload.artifactRef), [
      `outbox:job-outbox-1:${TRANSCRIPT_KIND}`,
      `outbox:job-outbox-1:${RESULT_KIND}`,
    ]);
    assert.equal(replay.events.filter((e) => e.kind === "terminal").length, 1);

    // The success callback was enqueued by the terminal commit and can
    // only be dispatched now — the files already exist at invocation.
    const deliveries = await d.listCallbacks({ principal: OWNER, jobId: "job-outbox-1" });
    assert.equal(deliveries.length, 1);
    assert.equal(deliveries[0].status, "pending");
    const dispatched = await d.dispatchCallbacks();
    assert.equal(dispatched.length, 1);
    assert.equal(dispatched[0].acked, true);
    assert.equal(hook.calls.length, 1);
    assert.equal(hook.calls[0].resultExists, true, "result published before the success callback ran");
    assert.equal(hook.calls[0].transcriptExists, true);
    assert.equal(hook.calls[0].manifestExists, true);

    // Duplicate upload: re-staging the same bytes and re-publishing
    // deduplicate — same seq, same single destination bundle, same bytes.
    const snapshot = await d.status({ principal: OWNER, jobId: "job-outbox-1" });
    assert.ok(Number.isFinite(snapshot.leaseExpiresAt) && t < snapshot.leaseExpiresAt);
    const fence = {
      jobId: "job-outbox-1", nodeId: "node-vps-1",
      attemptId: snapshot.attemptId, fencingToken: snapshot.fencingToken,
      leaseExpiresAt: snapshot.leaseExpiresAt,
    };
    const destBefore = readdirSync(destDir).sort();
    const restaged = outbox.stage({
      jobId: "job-outbox-1", leaderId: LEADER, fence, kind: RESULT_KIND,
      sourcePath: join(workspace, "result.json"),
    });
    assert.equal(restaged.deduplicated, true);
    const republished = outbox.publish({ jobId: "job-outbox-1", leaderId: LEADER, fence });
    assert.equal(republished.deduplicated, true);
    assert.deepEqual(readdirSync(destDir).sort(), destBefore, "duplicate publish wrote no second bundle");
    assert.equal(readFileSync(destResult, "utf8"), RESULT_BYTES);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("required missing result surfaces failure; hook rejection withholds terminal until lease loss, partials inspectable", async () => {
  const root = tempRoot("missing");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  let t = NOW;
  let n = 0;
  const now = () => t;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    forbiddenRoots: [join(root, "ledger")],
    allowedSourceRoots: [workspace, join(root, "scratch")],
    now,
  });
  const innerHook = createOutboxPreTerminalHook(outbox);
  let activeGate = null;
  const d = createJobDispatcher({
    now,
    idGenerator: () => `id-${++n}`,
    preTerminalHook: async (ctx) => {
      const gate = activeGate;
      if (gate) {
        gate.markEntered();
        await gate.promise;
      }
      const result = await innerHook(ctx);
      if (gate?.afterInner) await gate.afterInner();
      return result;
    },
  });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    mkdirSync(join(root, "ledger"), { recursive: true });
    const intervals = intervalCapture();
    const budget = createLinuxBudget();
    // Part A: CLI exits 0 but writes no result file at all.
    const { pull, worker } = await setupWorker({
      dispatcher: d, intervals, cli: fakeCli({ resultBytes: null }), budget, outbox, root,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-outbox-missing", "idem-outbox-missing", workspace) });
    t += 5_000;
    const outcome = await worker.runNext();
    assert.equal(outcome.status, "failed", "missing required result surfaces failure, never silent success");
    assert.equal(outcome.intendedStatus, "failed");
    assert.match(outcome.reason, /required result unavailable at result\.json/);
    assert.equal(outcome.exitCode, 1);
    assert.equal(outcome.completionError, null, "the failure itself completed fenced");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-missing" })).status, "failed");
    const replayA = await d.readEvents({ principal: OWNER, jobId: "job-outbox-missing", afterSeq: 0 });
    assert.deepEqual(validateEventSequence(replayA.events), { ok: true, errors: [] });
    assert.equal(replayA.events.filter((e) => e.kind === "terminal").length, 1);
    assert.equal(replayA.events.filter((e) => e.kind === "artifact").length, 1, "only the transcript was staged");
    // Nothing published; the staged transcript partial remains inspectable.
    assert.equal(existsSync(join(briefsRoot, LEADER, "job-outbox-missing")), false);
    const partialA = outbox.inspect({ jobId: "job-outbox-missing" });
    assert.equal(partialA.status, "staged");
    const transcriptA = partialA.artifacts.find((a) => a.kind === TRANSCRIPT_KIND);
    assert.ok(transcriptA.stagedExists, "transcript partial inspectable on failure");
    assert.match(readFileSync(transcriptA.stagedPath, "utf8"), /session-outbox-1/);
    assert.equal(partialA.artifacts.some((a) => a.kind === RESULT_KIND), false);
    assert.equal((await d.listCallbacks({ principal: OWNER, jobId: "job-outbox-missing" })).length, 1);

    // Part B: transcript-only staging at the dispatcher boundary. The
    // pre-terminal hook rejects the completed completion (required
    // result missing): no terminal record, no callback row — then the
    // lease lapses and the sweep marks the job lost.
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-outbox-lost", "idem-outbox-lost", workspace) });
    const claim = await pull.claimNext();
    assert.equal(claim.jobId, "job-outbox-lost");
    const fenceB = {
      jobId: "job-outbox-lost", nodeId: "node-vps-1",
      attemptId: claim.attemptId, fencingToken: claim.fencingToken,
      leaseExpiresAt: claim.leaseExpiresAt,
    };
    const transcriptSrc = join(workspace, "partial-transcript.log");
    writeFileSync(transcriptSrc, `{"type":"result","session_id":"session-outbox-1"}\n`);
    const stagedB = outbox.stage({
      jobId: "job-outbox-lost", leaderId: LEADER, fence: fenceB,
      kind: TRANSCRIPT_KIND, sourcePath: transcriptSrc,
    });
    await assert.rejects(
      pull.complete({
        jobId: "job-outbox-lost", attemptId: claim.attemptId,
        fencingToken: claim.fencingToken, status: "completed", exitCode: 0,
        artifactRefs: [stagedB.stagedRef],
      }),
      isOutboxCode("result_missing"),
    );
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-lost" })).status, "running", "hook rejection withholds the terminal record");
    assert.equal((await d.listCallbacks({ principal: OWNER, jobId: "job-outbox-lost" })).length, 0, "no callback enqueued before publish");
    assert.equal(existsSync(join(briefsRoot, LEADER, "job-outbox-lost")), false);
    assert.equal(outbox.inspect({ jobId: "job-outbox-lost" }).artifacts[0].stagedExists, true);

    t = claim.leaseExpiresAt; // boundary: now >= lease_expires_at is expired
    const swept = await d.sweepExpiredLeases();
    assert.deepEqual(swept.map((r) => r.jobId), ["job-outbox-lost"]);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-lost" })).status, "lost");
    const lostCallbacks = await d.listCallbacks({ principal: OWNER, jobId: "job-outbox-lost" });
    assert.equal(lostCallbacks.length, 1);
    assert.equal(lostCallbacks[0].terminalStatus, "lost");
    // Partials remain inspectable after loss; still nothing published.
    const partialB = outbox.inspect({ jobId: "job-outbox-lost" });
    assert.equal(partialB.status, "staged");
    assert.equal(readFileSync(partialB.artifacts[0].stagedPath, "utf8"), `{"type":"result","session_id":"session-outbox-1"}\n`);
    assert.equal(existsSync(join(briefsRoot, LEADER, "job-outbox-lost")), false);

    // Part C: publication/CAS race. The gated hook prepares the bundle
    // (temp dir beside the destination, nothing visible at it), then
    // an owner transfer lands before the terminal transaction runs.
    // The completion must fail owner_conflict, publish nothing under
    // either leader, and leave no temp bundle behind; a retry under
    // the new owner fails the staging leader binding, and only after
    // transferring back does the same fence publish and complete.
    const raceResultSrc = join(workspace, "race-result.json");
    const RACE_RESULT_BYTES = '{"race":true}\n';
    writeFileSync(raceResultSrc, RACE_RESULT_BYTES);
    const raceTranscriptSrc = join(workspace, "race-transcript.log");
    writeFileSync(raceTranscriptSrc, `{"type":"result","session_id":"session-outbox-1"}\n`);
    const noTempBundles = (leader) => {
      const dir = join(briefsRoot, leader);
      return !existsSync(dir) || readdirSync(dir).every((name) => !name.startsWith(".publish-"));
    };
    const stageClaim = async (jobId, key) => {
      await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob(jobId, key, workspace) });
      const claim = await pull.claimNext();
      assert.equal(claim.jobId, jobId);
      const fence = {
        jobId, nodeId: "node-vps-1", attemptId: claim.attemptId,
        fencingToken: claim.fencingToken, leaseExpiresAt: claim.leaseExpiresAt,
      };
      outbox.stage({ jobId, leaderId: LEADER, fence, kind: RESULT_KIND, sourcePath: raceResultSrc });
      outbox.stage({ jobId, leaderId: LEADER, fence, kind: TRANSCRIPT_KIND, sourcePath: raceTranscriptSrc });
      return claim;
    };
    const completeClaim = (jobId, claim) => pull.complete({
      jobId, attemptId: claim.attemptId, fencingToken: claim.fencingToken,
      status: "completed", exitCode: 0, artifactRefs: [],
    });
    const codeIs = (code) => (error) => error?.code === code;

    t += 5_000;
    const claimC = await stageClaim("job-outbox-race-transfer", "idem-race-transfer");
    const destC = join(briefsRoot, LEADER, "job-outbox-race-transfer");
    const gateC = makeGate();
    gateC.afterInner = async () => {
      // Bundle prepared but not yet visible at its destination.
      assert.equal(existsSync(destC), false, "prepared bundle is not visible before the terminal commit");
      assert.equal(noTempBundles(LEADER), false, "prepared temp bundle exists beside the destination");
      await d.transferOwnership({
        principal: OWNER, jobId: "job-outbox-race-transfer",
        newOwnerId: "owner-deck-2", expectedOwnerId: LEADER,
      });
    };
    activeGate = gateC;
    const completingC = completeClaim("job-outbox-race-transfer", claimC);
    const rejectedC = assert.rejects(completingC, codeIs("owner_conflict"));
    await gateC.enteredPromise;
    gateC.release();
    await rejectedC;
    activeGate = null;
    assert.equal((await d.status({ principal: { ownerId: "owner-deck-2" }, jobId: "job-outbox-race-transfer" })).status, "running", "owner-changed CAS withholds the terminal record");
    assert.equal(existsSync(destC), false, "no stale bundle under the former owner");
    assert.equal(existsSync(join(briefsRoot, "owner-deck-2", "job-outbox-race-transfer")), false, "no bundle under the new owner either");
    assert.equal(noTempBundles(LEADER), true, "aborted temp bundle is gone");
    const partialC = outbox.inspect({ jobId: "job-outbox-race-transfer" });
    assert.equal(partialC.status, "staged");
    assert.equal(partialC.artifacts.length, 2, "staged partials remain inspectable after the aborted publish");
    assert.ok(partialC.artifacts.every((a) => a.stagedExists));
    assert.equal((await d.listCallbacks({ principal: { ownerId: "owner-deck-2" }, jobId: "job-outbox-race-transfer" })).length, 0, "no callback enqueued by the failed completion");
    await assert.rejects(completeClaim("job-outbox-race-transfer", claimC), isOutboxCode("other_leader"));
    await d.transferOwnership({
      principal: { ownerId: "owner-deck-2" }, jobId: "job-outbox-race-transfer",
      newOwnerId: LEADER, expectedOwnerId: "owner-deck-2",
    });
    const retriedC = await completeClaim("job-outbox-race-transfer", claimC);
    assert.equal(retriedC.status, "completed", "retry under the restored owner completes under the same fence");
    assert.equal(readFileSync(join(destC, "result.json"), "utf8"), RACE_RESULT_BYTES);
    assert.equal(outbox.inspect({ jobId: "job-outbox-race-transfer" }).status, "published");

    // Part D: an owner cancel landing after preparation wins the
    // terminal decision; the completion fails already_terminal and
    // the prepared bundle is aborted, never published.
    t += 5_000;
    const claimD = await stageClaim("job-outbox-race-cancel", "idem-race-cancel");
    const destD = join(briefsRoot, LEADER, "job-outbox-race-cancel");
    const gateD = makeGate();
    gateD.afterInner = async () => {
      assert.equal(existsSync(destD), false, "prepared bundle is not visible before the terminal commit");
      await d.cancel({ principal: OWNER, jobId: "job-outbox-race-cancel" });
    };
    activeGate = gateD;
    const completingD = completeClaim("job-outbox-race-cancel", claimD);
    const rejectedD = assert.rejects(completingD, codeIs("already_terminal"));
    await gateD.enteredPromise;
    gateD.release();
    await rejectedD;
    activeGate = null;
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-race-cancel" })).status, "canceled");
    assert.equal(existsSync(destD), false, "no success bundle survives a cancel that won the race");
    assert.equal(noTempBundles(LEADER), true, "aborted temp bundle is gone");
    assert.equal(outbox.inspect({ jobId: "job-outbox-race-cancel" }).status, "staged");
    assert.ok(outbox.inspect({ jobId: "job-outbox-race-cancel" }).artifacts.every((a) => a.stagedExists));
    const callbacksD = await d.listCallbacks({ principal: OWNER, jobId: "job-outbox-race-cancel" });
    assert.equal(callbacksD.length, 1);
    assert.equal(callbacksD[0].terminalStatus, "canceled", "only the cancel's callback exists");

    // Part E: lease expiry after preparation (virtual time reaches
    // the boundary before the terminal transaction) fails the fence
    // check; nothing publishes, and the sweep then marks the job lost
    // with its staged partials still inspectable.
    t += 5_000;
    const claimE = await stageClaim("job-outbox-race-expiry", "idem-race-expiry");
    const destE = join(briefsRoot, LEADER, "job-outbox-race-expiry");
    const gateE = makeGate();
    gateE.afterInner = () => {
      assert.equal(existsSync(destE), false, "prepared bundle is not visible before the terminal commit");
      t = claimE.leaseExpiresAt; // boundary: now >= lease_expires_at is expired
    };
    activeGate = gateE;
    const completingE = completeClaim("job-outbox-race-expiry", claimE);
    const rejectedE = assert.rejects(completingE, codeIs("stale_fence"));
    await gateE.enteredPromise;
    gateE.release();
    await rejectedE;
    activeGate = null;
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-race-expiry" })).status, "running", "expired-fence CAS withholds the terminal record");
    assert.equal(existsSync(destE), false, "no success bundle survives lease expiry");
    assert.equal(noTempBundles(LEADER), true, "aborted temp bundle is gone");
    const sweptE = await d.sweepExpiredLeases();
    assert.deepEqual(sweptE.map((r) => r.jobId), ["job-outbox-race-expiry"]);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-outbox-race-expiry" })).status, "lost");
    assert.equal(existsSync(destE), false);
    const partialE = outbox.inspect({ jobId: "job-outbox-race-expiry" });
    assert.equal(partialE.status, "staged");
    assert.ok(partialE.artifacts.every((a) => a.stagedExists), "partials remain inspectable after loss");

    // Part F: deferred publication fails AFTER the terminal commit
    // (destination swapped to a symlink between bundle preparation and
    // the deferred rename). The job is terminal completed and
    // complete() surfaces the failure, but the callback row must stay
    // `held` — never dispatchable without its bundle. After the swap
    // is removed and the dispatcher restarts over the same file, the
    // persisted descriptor recovers the publication and only then
    // activates the callback, which fires exactly once with the
    // bundle already in place.
    t += 5_000;
    const dbPathF = join(root, "jobs-held.sqlite");
    const destF = join(briefsRoot, LEADER, "job-outbox-held");
    const heldHook = callbackDouble(() => ({
      resultExists: existsSync(join(destF, "result.json")),
    }));
    let sabotageDestF = false;
    const makeDispatcherF = () => createJobDispatcher({
      path: dbPathF,
      now,
      idGenerator: () => `id-${++n}`,
      callbackHook: "/hooks/wake",
      callbackSpawn: heldHook.spawn,
      preTerminalHook: async (ctx) => {
        const result = await innerHook(ctx);
        if (sabotageDestF && result && ctx.jobId === "job-outbox-held") {
          // Prepared bundle exists beside the destination; swap the
          // destination component itself before the deferred rename.
          symlinkSync(join(root, "ledger"), destF, "dir");
        }
        return result;
      },
      recoverDeferredPublication: createOutboxPublicationRecoverer(outbox),
    });
    let dF = makeDispatcherF();
    seedDeckKey(dF, GOLDEN_VECTORS.deckEditJob.deckId);
    const intervalsF = intervalCapture();
    const { pull: pullF } = await setupWorker({
      dispatcher: dF, intervals: intervalsF, cli: fakeCli({}), budget: createLinuxBudget(), outbox, root,
    });
    await dF.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-outbox-held", "idem-outbox-held", workspace) });
    const claimF = await pullF.claimNext();
    assert.equal(claimF.jobId, "job-outbox-held");
    const fenceF = {
      jobId: "job-outbox-held", nodeId: "node-vps-1", attemptId: claimF.attemptId,
      fencingToken: claimF.fencingToken, leaseExpiresAt: claimF.leaseExpiresAt,
    };
    outbox.stage({ jobId: "job-outbox-held", leaderId: LEADER, fence: fenceF, kind: RESULT_KIND, sourcePath: raceResultSrc });
    outbox.stage({ jobId: "job-outbox-held", leaderId: LEADER, fence: fenceF, kind: TRANSCRIPT_KIND, sourcePath: raceTranscriptSrc });
    sabotageDestF = true;
    await assert.rejects(
      pullF.complete({
        jobId: "job-outbox-held", attemptId: claimF.attemptId,
        fencingToken: claimF.fencingToken, status: "completed", exitCode: 0, artifactRefs: [],
      }),
      isOutboxCode("symlink_rejected"),
    );
    sabotageDestF = false;
    assert.equal(lstatSync(destF).isSymbolicLink(), true, "destination was swapped after preparation");
    assert.equal((await dF.status({ principal: OWNER, jobId: "job-outbox-held" })).status, "completed",
      "terminal record committed before the deferred rename ran");
    const heldRows = await dF.listCallbacks({ principal: OWNER, jobId: "job-outbox-held", status: "held" });
    assert.equal(heldRows.length, 1, "success callback is held, not pending, after publication failure");
    assert.equal(heldRows[0].terminalStatus, "completed");
    assert.deepEqual(await dF.dispatchCallbacks(), [], "held callback never dispatches while sabotaged");
    assert.equal(heldHook.calls.length, 0, "callback hook never invoked ahead of its bundle");
    assert.equal((await dF.listCallbacks({ principal: OWNER, jobId: "job-outbox-held", status: "held" })).length, 1,
      "failed in-dispatch recovery leaves the callback held");
    assert.equal(existsSync(join(destF, "result.json")), false, "no bundle behind the swapped destination");
    // Remove the swap and restart over the same database file: the
    // durable descriptor (not the lost in-memory handle) must finish
    // the publication and only then activate the callback.
    rmSync(destF);
    dF.close();
    dF = makeDispatcherF();
    const recovered = await dF.recoverHeldCallbacks();
    assert.deepEqual(recovered, [{ jobId: "job-outbox-held", recovered: true, error: null }]);
    assert.equal(readFileSync(join(destF, "result.json"), "utf8"), RACE_RESULT_BYTES,
      "recovery published the staged bundle from its descriptor");
    assert.equal(outbox.inspect({ jobId: "job-outbox-held" }).status, "published");
    assert.equal((await dF.listCallbacks({ principal: OWNER, jobId: "job-outbox-held", status: "pending" })).length, 1,
      "callback activated only after recovery published");
    const dispatchedF = await dF.dispatchCallbacks();
    assert.equal(dispatchedF.length, 1);
    assert.equal(dispatchedF[0].acked, true);
    assert.equal(heldHook.calls.length, 1, "callback fired exactly once, after recovery");
    assert.equal(heldHook.calls[0].resultExists, true, "bundle in place before the recovered callback ran");
    dF.close();

    // Part G: the same deferred-commit failure recovered in-process.
    // This dispatcher has NO recoverDeferredPublication configured, so
    // only the retained deferred commit can recover it: after the
    // destination swap is removed, the next dispatch retries the exact
    // commit (its handle re-prepares a fresh temp bundle), publishes,
    // and only then activates and fires the callback exactly once.
    t += 5_000;
    const destG = join(briefsRoot, LEADER, "job-outbox-held-retry");
    const retryHook = callbackDouble(() => ({
      resultExists: existsSync(join(destG, "result.json")),
    }));
    let sabotageDestG = false;
    const dG = createJobDispatcher({
      now,
      idGenerator: () => `id-${++n}`,
      callbackHook: "/hooks/wake",
      callbackSpawn: retryHook.spawn,
      preTerminalHook: async (ctx) => {
        const result = await innerHook(ctx);
        if (sabotageDestG && result && ctx.jobId === "job-outbox-held-retry") {
          symlinkSync(join(root, "ledger"), destG, "dir");
        }
        return result;
      },
      // Deliberately no recoverDeferredPublication: retained-commit
      // retry is the only recovery path in this part.
    });
    seedDeckKey(dG, GOLDEN_VECTORS.deckEditJob.deckId);
    try {
      const intervalsG = intervalCapture();
      const { pull: pullG } = await setupWorker({
        dispatcher: dG, intervals: intervalsG, cli: fakeCli({}), budget: createLinuxBudget(), outbox, root,
      });
      await dG.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-outbox-held-retry", "idem-outbox-held-retry", workspace) });
      const claimG = await pullG.claimNext();
      assert.equal(claimG.jobId, "job-outbox-held-retry");
      const fenceG = {
        jobId: "job-outbox-held-retry", nodeId: "node-vps-1", attemptId: claimG.attemptId,
        fencingToken: claimG.fencingToken, leaseExpiresAt: claimG.leaseExpiresAt,
      };
      outbox.stage({ jobId: "job-outbox-held-retry", leaderId: LEADER, fence: fenceG, kind: RESULT_KIND, sourcePath: raceResultSrc });
      outbox.stage({ jobId: "job-outbox-held-retry", leaderId: LEADER, fence: fenceG, kind: TRANSCRIPT_KIND, sourcePath: raceTranscriptSrc });
      sabotageDestG = true;
      await assert.rejects(
        pullG.complete({
          jobId: "job-outbox-held-retry", attemptId: claimG.attemptId,
          fencingToken: claimG.fencingToken, status: "completed", exitCode: 0, artifactRefs: [],
        }),
        isOutboxCode("symlink_rejected"),
      );
      sabotageDestG = false;
      assert.equal((await dG.listCallbacks({ principal: OWNER, jobId: "job-outbox-held-retry", status: "held" })).length, 1,
        "callback held after the deferred-commit failure");
      assert.deepEqual(await dG.dispatchCallbacks(), [], "held callback never dispatches while sabotaged (no recoverer configured)");
      assert.equal(retryHook.calls.length, 0, "callback hook never invoked ahead of its bundle");
      rmSync(destG);
      const dispatchedG = await dG.dispatchCallbacks();
      assert.equal(dispatchedG.length, 1, "retained-commit retry recovered on the next dispatch");
      assert.equal(dispatchedG[0].acked, true);
      assert.equal(retryHook.calls.length, 1, "callback fired exactly once, after retry publication");
      assert.equal(retryHook.calls[0].resultExists, true, "bundle in place before the retried callback ran");
      assert.equal(readFileSync(join(destG, "result.json"), "utf8"), RACE_RESULT_BYTES);
      assert.equal((await dG.listCallbacks({ principal: OWNER, jobId: "job-outbox-held-retry", status: "held" })).length, 0,
        "no callback remains held after retry activation");
    } finally {
      dG.close();
    }
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("boundary rejections: traversal, symlink, other leader, wrong fence, ledger destinations, integrity", async () => {
  const root = tempRoot("boundary");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  const ledgerRoot = join(root, "ledger");
  const leaderTreeRoot = join(root, "other-leader-tree");
  mkdirSync(workspace, { recursive: true });
  mkdirSync(ledgerRoot, { recursive: true });
  mkdirSync(leaderTreeRoot, { recursive: true });
  mkdirSync(join(briefsRoot, "leader-b"), { recursive: true });
  const LEDGER_BYTES = "ledger sentinel — never read, never overwritten\n";
  const LEADER_BYTES = "other leader tree sentinel\n";
  writeFileSync(join(ledgerRoot, "ledger.txt"), LEDGER_BYTES);
  writeFileSync(join(leaderTreeRoot, "secret.txt"), LEADER_BYTES);
  writeFileSync(join(briefsRoot, "leader-b", "existing.txt"), "other leader brief\n");
  writeFileSync(join(root, "outside.json"), "outside the workspace\n");
  const goodSrc = join(workspace, "good.json");
  writeFileSync(goodSrc, '{"ok":true}\n');
  const transcriptSrc = join(workspace, "events.log");
  writeFileSync(transcriptSrc, '{"type":"result"}\n');
  let t = NOW;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    forbiddenRoots: [ledgerRoot, leaderTreeRoot],
    allowedSourceRoots: [workspace],
    now: () => t,
  });
  const fence = (jobId, over = {}) => ({
    jobId, nodeId: "node-vps-1", attemptId: "attempt-1",
    fencingToken: 3, leaseExpiresAt: NOW + 60_000, ...over,
  });
  const throwsCode = (fn, code) => assert.throws(fn, isOutboxCode(code));
  try {
    // Traversal: job/leader segments and escaping source paths.
    throwsCode(() => outbox.stage({
      jobId: "../evil", leaderId: "leader-a", fence: fence("../evil"), kind: RESULT_KIND, sourcePath: goodSrc,
    }), "unsafe_path");
    throwsCode(() => outbox.stage({
      jobId: "job-trav-1", leaderId: "leader-a/../../evil", fence: fence("job-trav-1"), kind: RESULT_KIND, sourcePath: goodSrc,
    }), "unsafe_path");
    throwsCode(() => outbox.stage({
      jobId: "job..x", leaderId: "leader-a", fence: fence("job..x"), kind: RESULT_KIND, sourcePath: goodSrc,
    }), "unsafe_path");
    throwsCode(() => outbox.stage({
      jobId: "job-trav-2", leaderId: "leader-a", fence: fence("job-trav-2"),
      kind: RESULT_KIND, sourcePath: join(workspace, "..", "outside.json"),
    }), "forbidden_destination");
    throwsCode(() => outbox.stage({
      jobId: "job-trav-3", leaderId: "leader-a", fence: fence("job-trav-3"),
      kind: "../result", sourcePath: goodSrc,
    }), "validation");
    assert.equal(outbox.inspect({ jobId: "job-trav-2" }), null, "rejected traversal staged nothing");

    // Symlink source (final component), intermediate symlink escape,
    // and a symlinked destination component are never followed.
    symlinkSync(join(ledgerRoot, "ledger.txt"), join(workspace, "link.json"));
    throwsCode(() => outbox.stage({
      jobId: "job-sym-1", leaderId: "leader-a", fence: fence("job-sym-1"), kind: RESULT_KIND,
      sourcePath: join(workspace, "link.json"),
    }), "symlink_rejected");
    symlinkSync(ledgerRoot, join(workspace, "linkdir"), "dir");
    throwsCode(() => outbox.stage({
      jobId: "job-sym-2", leaderId: "leader-a", fence: fence("job-sym-2"), kind: RESULT_KIND,
      sourcePath: join(workspace, "linkdir", "ledger.txt"),
    }), "forbidden_destination");
    // A hardlink inside the allowed workspace aliasing a forbidden
    // file: canonical path checks see only the allowed name, so the
    // multiply-linked inode itself is refused and never read.
    linkSync(join(ledgerRoot, "ledger.txt"), join(workspace, "hardlink.json"));
    throwsCode(() => outbox.stage({
      jobId: "job-sym-hardlink", leaderId: "leader-a", fence: fence("job-sym-hardlink"), kind: RESULT_KIND,
      sourcePath: join(workspace, "hardlink.json"),
    }), "forbidden_destination");
    assert.equal(outbox.inspect({ jobId: "job-sym-hardlink" }), null, "hardlink alias staged nothing");
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    symlinkSync(ledgerRoot, join(briefsRoot, "leader-link"), "dir");
    outbox.stage({
      jobId: "job-sym-3", leaderId: "leader-link", fence: fence("job-sym-3"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    throwsCode(() => outbox.publish({
      jobId: "job-sym-3", leaderId: "leader-link", fence: fence("job-sym-3"),
    }), "symlink_rejected");
    assert.equal(existsSync(join(ledgerRoot, "job-sym-3")), false, "symlinked destination wrote nothing into the ledger");

    // Other leader: staging binds the leader; neither publish nor the
    // dispatcher hook may publish under a different leader.
    outbox.stage({
      jobId: "job-other", leaderId: "leader-b", fence: fence("job-other"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    throwsCode(() => outbox.publish({
      jobId: "job-other", leaderId: "leader-a", fence: fence("job-other"),
    }), "other_leader");
    throwsCode(() => outbox.stage({
      jobId: "job-other", leaderId: "leader-a", fence: fence("job-other"), kind: TRANSCRIPT_KIND, sourcePath: transcriptSrc,
    }), "other_leader");
    const publishedOther = outbox.publish({
      jobId: "job-other", leaderId: "leader-b", fence: fence("job-other"),
    });
    assert.equal(publishedOther.destination, join(briefsRoot, "leader-b", "job-other"));
    outbox.stage({
      jobId: "job-other-2", leaderId: "leader-b", fence: fence("job-other-2"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    const hook = createOutboxPreTerminalHook(outbox);
    await assert.rejects(
      hook({
        jobId: "job-other-2", nodeId: "node-vps-1", attemptId: "attempt-1", fencingToken: 3,
        status: "completed", ownerId: "leader-a", leaseExpiresAt: NOW + 60_000,
      }),
      isOutboxCode("other_leader"),
    );
    assert.equal(existsSync(join(briefsRoot, "leader-a", "job-other-2")), false);

    // Wrong fence: token, node, expired lease, and a second kind
    // presented under a different fence than the staging binding.
    outbox.stage({
      jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    throwsCode(() => outbox.publish({
      jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence", { fencingToken: 99 }),
    }), "stale_fence");
    throwsCode(() => outbox.publish({
      jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence", { nodeId: "node-other" }),
    }), "stale_fence");
    throwsCode(() => outbox.publish({
      jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence", { leaseExpiresAt: t }),
    }), "stale_fence");
    throwsCode(() => outbox.stage({
      jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence", { fencingToken: 99 }),
      kind: TRANSCRIPT_KIND, sourcePath: transcriptSrc,
    }), "stale_fence");
    throwsCode(() => outbox.stage({
      jobId: "job-fence-2", leaderId: "leader-a", fence: fence("job-fence-2", { leaseExpiresAt: undefined }),
      kind: RESULT_KIND, sourcePath: goodSrc,
    }), "stale_fence");
    outbox.publish({ jobId: "job-fence", leaderId: "leader-a", fence: fence("job-fence") });

    // Ledger / leader-tree destinations and sources: rejected before
    // any read; sentinels stay byte-identical (no leader tree read,
    // mounted, or written).
    throwsCode(() => outbox.stage({
      jobId: "job-ledger-src", leaderId: "leader-a", fence: fence("job-ledger-src"), kind: RESULT_KIND,
      sourcePath: join(ledgerRoot, "ledger.txt"),
    }), "forbidden_destination");
    throwsCode(() => outbox.stage({
      jobId: "job-leader-src", leaderId: "leader-a", fence: fence("job-leader-src"), kind: RESULT_KIND,
      sourcePath: join(leaderTreeRoot, "secret.txt"),
    }), "forbidden_destination");
    throwsCode(() => outbox.stage({
      jobId: "job-briefs-src", leaderId: "leader-a", fence: fence("job-briefs-src"), kind: RESULT_KIND,
      sourcePath: join(briefsRoot, "leader-b", "existing.txt"),
    }), "forbidden_destination");
    const ledgerOutbox = createFencedOutbox({
      root: join(root, "outbox-ledger-node"),
      briefsRoot: join(ledgerRoot, "briefs"),
      forbiddenRoots: [ledgerRoot],
      allowedSourceRoots: [workspace],
      now: () => t,
    });
    ledgerOutbox.stage({
      jobId: "job-ledger-dest", leaderId: "leader-a", fence: fence("job-ledger-dest"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    throwsCode(() => ledgerOutbox.publish({
      jobId: "job-ledger-dest", leaderId: "leader-a", fence: fence("job-ledger-dest"),
    }), "forbidden_destination");
    assert.equal(existsSync(join(ledgerRoot, "briefs", "leader-a", "job-ledger-dest")), false);
    throwsCode(() => createFencedOutbox({
      root: join(root, "same-root"), briefsRoot: join(root, "same-root"), now: () => t,
    }), "forbidden_destination");
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    assert.equal(readFileSync(join(leaderTreeRoot, "secret.txt"), "utf8"), LEADER_BYTES);
    assert.equal(readFileSync(join(briefsRoot, "leader-b", "existing.txt"), "utf8"), "other leader brief\n");

    // Integrity: declared length/hash mismatch stages inspectably but
    // never publishes; a staged file swapped for a symlink is refused;
    // different bytes for a staged kind conflict.
    throwsCode(() => outbox.stage({
      jobId: "job-int", leaderId: "leader-a", fence: fence("job-int"), kind: RESULT_KIND,
      sourcePath: goodSrc, sha256: "0".repeat(64),
    }), "integrity_mismatch");
    const badEntry = outbox.inspect({ jobId: "job-int" }).artifacts.find((a) => a.kind === RESULT_KIND);
    assert.equal(badEntry.integrityOk, false);
    assert.equal(badEntry.stagedExists, true, "failed-integrity copy remains inspectable");
    throwsCode(() => outbox.publish({
      jobId: "job-int", leaderId: "leader-a", fence: fence("job-int"),
    }), "integrity_mismatch");
    assert.equal(existsSync(join(briefsRoot, "leader-a", "job-int")), false);
    throwsCode(() => outbox.stage({
      jobId: "job-int-2", leaderId: "leader-a", fence: fence("job-int-2"), kind: RESULT_KIND,
      sourcePath: goodSrc, sizeBytes: 999,
    }), "integrity_mismatch");

    outbox.stage({
      jobId: "job-swap", leaderId: "leader-a", fence: fence("job-swap"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    const swapEntry = outbox.inspect({ jobId: "job-swap" }).artifacts[0];
    rmSync(swapEntry.stagedPath);
    symlinkSync(join(ledgerRoot, "ledger.txt"), swapEntry.stagedPath);
    throwsCode(() => outbox.publish({
      jobId: "job-swap", leaderId: "leader-a", fence: fence("job-swap"),
    }), "symlink_rejected");
    assert.equal(existsSync(join(briefsRoot, "leader-a", "job-swap")), false);
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);

    // Swap races: the pathname is replaced inside the check-then-read
    // window via the outbox open seams. Reads are bound to the opened
    // descriptor (no-follow open, inode + canonical identity, capped
    // read, final hash), so a swap before open is rejected and a swap
    // after open still yields the checked bytes — never the sentinel.
    const race = { before: null, after: null };
    const racyOutbox = createFencedOutbox({
      root: join(root, "outbox-node-racy"),
      briefsRoot,
      forbiddenRoots: [ledgerRoot],
      allowedSourceRoots: [workspace],
      now: () => t,
      beforeFileOpen: (path, purpose) => race.before?.(path, purpose),
      afterFileOpen: (fd, path, purpose) => race.after?.(fd, path, purpose),
    });
    const raceSrc = join(workspace, "race.json");
    const RACE_BYTES = '{"race":"original"}\n';
    writeFileSync(raceSrc, RACE_BYTES);
    // (a) Source swapped to a symlink after the check, before open.
    race.before = (path, purpose) => {
      if (purpose !== "source" || path !== raceSrc) return;
      race.before = null;
      rmSync(raceSrc);
      symlinkSync(join(ledgerRoot, "ledger.txt"), raceSrc);
    };
    throwsCode(() => racyOutbox.stage({
      jobId: "job-race-src", leaderId: "leader-a", fence: fence("job-race-src"), kind: RESULT_KIND, sourcePath: raceSrc,
    }), "symlink_rejected");
    assert.equal(racyOutbox.inspect({ jobId: "job-race-src" }), null, "raced source staged nothing");
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    rmSync(raceSrc);
    writeFileSync(raceSrc, RACE_BYTES);
    // (b) Source swapped to a symlink after open: the descriptor still
    // yields the original authorized bytes.
    race.after = (fd, path, purpose) => {
      if (purpose !== "source" || path !== raceSrc) return;
      race.after = null;
      rmSync(raceSrc);
      symlinkSync(join(ledgerRoot, "ledger.txt"), raceSrc);
    };
    racyOutbox.stage({
      jobId: "job-race-src2", leaderId: "leader-a", fence: fence("job-race-src2"), kind: RESULT_KIND, sourcePath: raceSrc,
    });
    const racedEntry = racyOutbox.inspect({ jobId: "job-race-src2" }).artifacts[0];
    assert.equal(readFileSync(racedEntry.stagedPath, "utf8"), RACE_BYTES,
      "post-open swap cannot substitute staged bytes");
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    rmSync(raceSrc);
    writeFileSync(raceSrc, RACE_BYTES);
    // (c) Staged file swapped to a symlink after open, during publish:
    // the published bundle still carries the staged originals.
    racyOutbox.stage({
      jobId: "job-race-pub", leaderId: "leader-a", fence: fence("job-race-pub"), kind: RESULT_KIND, sourcePath: raceSrc,
    });
    const stagedRacePath = racyOutbox.inspect({ jobId: "job-race-pub" }).artifacts[0].stagedPath;
    race.after = (fd, path, purpose) => {
      if (purpose !== "staged" || path !== stagedRacePath) return;
      race.after = null;
      rmSync(stagedRacePath);
      symlinkSync(join(ledgerRoot, "ledger.txt"), stagedRacePath);
    };
    const racePublished = racyOutbox.publish({
      jobId: "job-race-pub", leaderId: "leader-a", fence: fence("job-race-pub"),
    });
    assert.equal(racePublished.status, "published");
    assert.equal(readFileSync(join(racePublished.destination, "result.json"), "utf8"), RACE_BYTES);
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    // (d) Staged file replaced with different regular bytes before
    // open: publication is rejected (inode change, or — should the
    // filesystem reuse the inode — the recorded-hash mismatch).
    racyOutbox.stage({
      jobId: "job-race-ino", leaderId: "leader-a", fence: fence("job-race-ino"), kind: RESULT_KIND, sourcePath: raceSrc,
    });
    const inoStagedPath = racyOutbox.inspect({ jobId: "job-race-ino" }).artifacts[0].stagedPath;
    race.before = (path, purpose) => {
      if (purpose !== "staged" || path !== inoStagedPath) return;
      race.before = null;
      rmSync(inoStagedPath);
      writeFileSync(inoStagedPath, '{"race":"substituted"}\n');
    };
    assert.throws(
      () => racyOutbox.publish({
        jobId: "job-race-ino", leaderId: "leader-a", fence: fence("job-race-ino"),
      }),
      (error) => error instanceof OutboxError
        && (error.code === "validation" || error.code === "integrity_mismatch"),
    );
    assert.equal(existsSync(join(briefsRoot, "leader-a", "job-race-ino")), false);

    const confSrc = join(workspace, "conf.json");
    writeFileSync(confSrc, '{"v":1}\n');
    outbox.stage({
      jobId: "job-conf", leaderId: "leader-a", fence: fence("job-conf"), kind: RESULT_KIND, sourcePath: confSrc,
    });
    writeFileSync(confSrc, '{"v":2}\n');
    throwsCode(() => outbox.stage({
      jobId: "job-conf", leaderId: "leader-a", fence: fence("job-conf"), kind: RESULT_KIND, sourcePath: confSrc,
    }), "outbox_conflict");

    // Published-destination verification: a destination manifest alone
    // is never trusted (manifests are untrusted input). A legitimate
    // identical bundle still deduplicates and recovers; a missing,
    // tampered, or symlinked artifact behind a correct-looking
    // manifest — or a precreated fake manifest with no artifacts, or
    // a manifest naming another leader — never deduplicates and never
    // reports recovery success, so a held success callback stays held.
    outbox.stage({
      jobId: "job-dest-verify", leaderId: "leader-a", fence: fence("job-dest-verify"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    outbox.stage({
      jobId: "job-dest-verify", leaderId: "leader-a", fence: fence("job-dest-verify"), kind: TRANSCRIPT_KIND, sourcePath: transcriptSrc,
    });
    const destVerifyDir = join(briefsRoot, "leader-a", "job-dest-verify");
    const destVerifyResult = join(destVerifyDir, "result.json");
    const destVerifyPublish = () => outbox.publish({
      jobId: "job-dest-verify", leaderId: "leader-a", fence: fence("job-dest-verify"),
    });
    outbox.publish({ jobId: "job-dest-verify", leaderId: "leader-a", fence: fence("job-dest-verify") });
    assert.equal(readFileSync(destVerifyResult, "utf8"), '{"ok":true}\n');
    assert.equal(destVerifyPublish().deduplicated, true, "valid published bundle still deduplicates");
    const destDescriptor = outbox.preparePublish({
      jobId: "job-dest-verify", leaderId: "leader-a", fence: fence("job-dest-verify"),
    }).descriptor;
    assert.equal(outbox.recoverPublication(destDescriptor), true, "valid published bundle recovers true");
    // Missing artifact behind a correct manifest.
    rmSync(destVerifyResult);
    throwsCode(destVerifyPublish, "integrity_mismatch");
    assert.equal(outbox.recoverPublication(destDescriptor), false, "missing published result must not release recovery");
    assert.equal(existsSync(destVerifyResult), false, "failed verification healed nothing");
    // Tampered artifact (same length, different bytes) behind a
    // correct manifest: the recorded hash, not just length, is checked.
    writeFileSync(destVerifyResult, '{"ok":truX}\n');
    throwsCode(destVerifyPublish, "integrity_mismatch");
    assert.equal(outbox.recoverPublication(destDescriptor), false, "tampered published result must not release recovery");
    assert.equal(readFileSync(destVerifyResult, "utf8"), '{"ok":truX}\n', "tampered bytes were not silently overwritten");
    // Symlinked published artifact: refused via no-follow reads.
    rmSync(destVerifyResult);
    symlinkSync(join(ledgerRoot, "ledger.txt"), destVerifyResult);
    throwsCode(destVerifyPublish, "symlink_rejected");
    assert.equal(outbox.recoverPublication(destDescriptor), false, "symlinked published result must not release recovery");
    rmSync(destVerifyResult);
    // Precreated fake manifest: correct identity and hashes, no
    // artifact files at all. Publish and recovery fail closed; the
    // staged copy stays inspectable and nothing is overwritten.
    outbox.stage({
      jobId: "job-dest-fake", leaderId: "leader-a", fence: fence("job-dest-fake"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    const fakeDir = join(briefsRoot, "leader-a", "job-dest-fake");
    mkdirSync(fakeDir, { recursive: true });
    const goodSha = sha256(Buffer.from('{"ok":true}\n', "utf8"));
    const goodSize = Buffer.byteLength('{"ok":true}\n', "utf8");
    writeFileSync(join(fakeDir, "manifest.json"), `${JSON.stringify({
      version: 1, jobId: "job-dest-fake", leaderId: "leader-a",
      fence: { nodeId: "node-vps-1", attemptId: "attempt-1", fencingToken: 3 },
      status: "published",
      artifacts: {
        [RESULT_KIND]: {
          kind: RESULT_KIND, seq: 1, filename: "result.json",
          mediaType: "application/json", sha256: goodSha, sizeBytes: goodSize,
        },
      },
      publishedAt: NOW, destination: fakeDir,
    }, null, 2)}\n`);
    throwsCode(() => outbox.publish({
      jobId: "job-dest-fake", leaderId: "leader-a", fence: fence("job-dest-fake"),
    }), "integrity_mismatch");
    assert.equal(outbox.recoverPublication({
      kind: "outbox_bundle", version: 1, jobId: "job-dest-fake", leaderId: "leader-a",
      destDir: fakeDir, fencingToken: 3,
      entries: [{ kind: RESULT_KIND, filename: "result.json", sha256: goodSha, sizeBytes: goodSize }],
    }), false, "precreated manifest without artifacts must not release recovery");
    assert.equal(existsSync(join(fakeDir, "result.json")), false, "fake destination gained no result file");
    assert.equal(outbox.inspect({ jobId: "job-dest-fake" }).artifacts[0].stagedExists, true);
    // Wrong-identity manifest: valid artifacts on disk do not rescue a
    // manifest naming another leader. Removing the bad destination
    // entirely and republishing from staged copies still succeeds.
    rmSync(destVerifyDir, { recursive: true, force: true });
    destVerifyPublish();
    assert.equal(readFileSync(destVerifyResult, "utf8"), '{"ok":true}\n', "republish from staged succeeds once the bad destination is removed");
    const legitManifest = JSON.parse(readFileSync(join(destVerifyDir, "manifest.json"), "utf8"));
    writeFileSync(join(destVerifyDir, "manifest.json"),
      `${JSON.stringify({ ...legitManifest, leaderId: "leader-b" }, null, 2)}\n`);
    throwsCode(destVerifyPublish, "outbox_conflict");
    assert.equal(outbox.recoverPublication(destDescriptor), false, "wrong-leader manifest must not release recovery");
    assert.equal(readFileSync(join(ledgerRoot, "ledger.txt"), "utf8"), LEDGER_BYTES);
    assert.equal(lstatSync(join(briefsRoot, "leader-b", "existing.txt")).isFile(), true);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});


test("leader:<name> owner stages under the mapped <name> folder; unsafe mapped owners refused", async () => {
  const root = tempRoot("leader-owner");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  mkdirSync(workspace, { recursive: true });
  const goodSrc = join(workspace, "good.json");
  writeFileSync(goodSrc, '{"ok":true}\n');
  const t = NOW;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    allowedSourceRoots: [workspace],
    now: () => t,
  });
  const fence = (jobId, over = {}) => ({
    jobId, nodeId: "node-vps-1", attemptId: "attempt-1",
    fencingToken: 3, leaseExpiresAt: NOW + 60_000, ...over,
  });
  try {
    // leader:personal maps to the `personal` folder under the briefs root.
    outbox.stage({
      jobId: "job-leader-personal", leaderId: "leader:personal",
      fence: fence("job-leader-personal"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    const published = outbox.publish({
      jobId: "job-leader-personal", leaderId: "leader:personal",
      fence: fence("job-leader-personal"),
    });
    const expectedDest = join(realpathSync(briefsRoot), "personal", "job-leader-personal");
    assert.equal(published.destination, expectedDest);
    assert.ok(
      realpathSync(published.destination).startsWith(realpathSync(briefsRoot) + sep),
      "resolved destination stays inside the briefs root",
    );
    assert.equal(readFileSync(join(expectedDest, "result.json"), "utf8"), '{"ok":true}\n');
    assert.equal(existsSync(join(briefsRoot, "leader:personal")), false);

    // The pre-terminal hook (ownerId = job owner) publishes the same way.
    outbox.stage({
      jobId: "job-leader-hook", leaderId: "leader:personal",
      fence: fence("job-leader-hook"), kind: RESULT_KIND, sourcePath: goodSrc,
    });
    const hook = createOutboxPreTerminalHook(outbox);
    const prepared = await hook({
      jobId: "job-leader-hook", nodeId: "node-vps-1", attemptId: "attempt-1", fencingToken: 3,
      status: "completed", ownerId: "leader:personal", leaseExpiresAt: NOW + 60_000,
    });
    if (prepared && typeof prepared.commit === "function") prepared.commit();
    assert.equal(
      readFileSync(join(briefsRoot, "personal", "job-leader-hook", "result.json"), "utf8"),
      '{"ok":true}\n',
    );

    // Owners unsafe after mapping are refused with unsafe_path.
    for (const [jobId, leaderId] of [
      ["job-leader-dotdot", "leader:.."],
      ["job-leader-slash", "leader:a/b"],
      ["job-leader-empty", "leader:"],
    ]) {
      assert.throws(
        () => outbox.stage({
          jobId, leaderId, fence: fence(jobId), kind: RESULT_KIND, sourcePath: goodSrc,
        }),
        isOutboxCode("unsafe_path"),
        `${leaderId} must be refused unsafe_path`,
      );
      assert.equal(outbox.inspect({ jobId }), null, `${leaderId} staged nothing`);
    }
    assert.throws(
      () => outbox.publish({
        jobId: "job-leader-personal", leaderId: "leader:..", fence: fence("job-leader-personal"),
      }),
      isOutboxCode("unsafe_path"),
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// NOT-1753: a valid declared result whose outcome is blocked/failed maps
// to a failed terminal (worker_blocked/worker_failed, exit 0) on the
// node, but the leader still needs the original result. The fenced
// pre-terminal hook must therefore publish the staged bundle for those
// two failure codes (deferred-commit, callback held until renamed),
// while skipping — terminal still commits, nothing published — for a
// missing/invalid/mismatched staged result, an unrelated failure or
// cancellation, and publishing nothing under a stale fence.
test("valid blocked/failed declared results publish before wake; missing, invalid, unrelated and stale cases publish nothing", async () => {
  const root = tempRoot("failed-publish");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  mkdirSync(workspace, { recursive: true });
  let t = NOW;
  let n = 0;
  const now = () => t;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    forbiddenRoots: [join(root, "ledger")],
    allowedSourceRoots: [workspace, join(root, "scratch")],
    now,
  });
  const innerHook = createOutboxPreTerminalHook(outbox);
  const d = createJobDispatcher({
    now,
    idGenerator: () => `id-${++n}`,
    preTerminalHook: async (ctx) => innerHook(ctx),
  });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  const fenced = (outcome, summary) =>
    "# Worker result\n\n```agent-result\n"
    + `${JSON.stringify({ schema: "agent-result/1", outcome, summary })}\n`
    + "```\n";
  const BLOCKED_BYTES = fenced("blocked", "needs the missing credential");
  const FAILED_BYTES = fenced("failed", "tests failed in parser");
  // NOT-1753 repair round 3: the node uses the result summary verbatim
  // as the failure reason, so a summary that itself starts with the
  // failure-code prefix must compare verbatim — stripping the prefix
  // would mismatch the staged bytes and skip publication.
  const BLOCKED_PREFIXED_BYTES = fenced("blocked", "worker_blocked: waiting for access");
  const FAILED_PREFIXED_BYTES = fenced("failed", "worker_failed: parser exploded");
  try {
    mkdirSync(join(root, "ledger"), { recursive: true });
    const intervals = intervalCapture();
    const budget = createLinuxBudget();
    const { pull } = await setupWorker({
      dispatcher: d, intervals, cli: fakeCli({}), budget, outbox, root,
    });
    const destDir = (jobId) => join(briefsRoot, LEADER, jobId);
    const stageJob = async (jobId, { resultBytes = null } = {}) => {
      const job = {
        ...makeJob(jobId, `idem-${jobId}`, workspace),
        result: { path: "result.json" },
        outboxReturn: { destination: "briefs", resultFileName: "result.json" },
      };
      await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
      const claim = await pull.claimNext();
      assert.equal(claim.jobId, jobId);
      const fence = {
        jobId, nodeId: "node-vps-1", attemptId: claim.attemptId,
        fencingToken: claim.fencingToken, leaseExpiresAt: claim.leaseExpiresAt,
      };
      const transcriptSrc = join(workspace, `${jobId}-transcript.log`);
      writeFileSync(transcriptSrc, `{"type":"result","session_id":"session-outbox-1"}\n`);
      outbox.stage({
        jobId, leaderId: LEADER, fence, kind: TRANSCRIPT_KIND, sourcePath: transcriptSrc,
      });
      if (resultBytes !== null) {
        const resultSrc = join(workspace, `${jobId}-result.json`);
        writeFileSync(resultSrc, resultBytes);
        outbox.stage({
          jobId, leaderId: LEADER, fence, kind: RESULT_KIND, sourcePath: resultSrc,
        });
      }
      t += 1_000;
      return { claim, fence };
    };
    const completeFailed = (jobId, claim, { code, reason, status = "failed", fencingToken } = {}) =>
      pull.complete({
        jobId, attemptId: claim.attemptId,
        fencingToken: fencingToken ?? claim.fencingToken,
        status, exitCode: 0, reason,
        failure: code ? { code, reason, exitCode: 0 } : undefined,
        artifactRefs: [],
      });

    // Valid blocked: publishes result + transcript + manifest, terminal
    // stays failed/worker_blocked with the summary as reason, and the
    // bundle is durable before the (failed) callback can dispatch.
    {
      const { claim, fence } = await stageJob("job-failed-blocked", { resultBytes: BLOCKED_BYTES });
      const completed = await completeFailed("job-failed-blocked", claim, {
        code: "worker_blocked", reason: "needs the missing credential",
      });
      assert.equal(completed.status, "failed");
      const snapshot = await d.status({ principal: OWNER, jobId: "job-failed-blocked" });
      assert.equal(snapshot.status, "failed");
      assert.equal(snapshot.failure?.code, "worker_blocked");
      assert.equal(snapshot.failure?.reason, "needs the missing credential");
      assert.equal(readFileSync(join(destDir("job-failed-blocked"), "result.json"), "utf8"), BLOCKED_BYTES);
      const manifest = JSON.parse(readFileSync(join(destDir("job-failed-blocked"), "manifest.json"), "utf8"));
      assert.equal(manifest.status, "published");
      assert.equal(manifest.artifacts[RESULT_KIND].sha256, sha256(Buffer.from(BLOCKED_BYTES, "utf8")));
      assert.equal(manifest.artifacts[TRANSCRIPT_KIND].filename, "transcript.log");
      const callbacks = await d.listCallbacks({ principal: OWNER, jobId: "job-failed-blocked" });
      assert.equal(callbacks.length, 1);
      assert.equal(callbacks[0].terminalStatus, "failed");
      assert.equal(callbacks[0].status, "pending", "callback activated only after the deferred rename");
      // Identical replay remains idempotent: one bundle, no rewrite.
      const before = readdirSync(destDir("job-failed-blocked")).sort();
      const replayed = outbox.publish({ jobId: "job-failed-blocked", leaderId: LEADER, fence });
      assert.equal(replayed.deduplicated, true);
      assert.deepEqual(readdirSync(destDir("job-failed-blocked")).sort(), before);
      assert.equal(readFileSync(join(destDir("job-failed-blocked"), "result.json"), "utf8"), BLOCKED_BYTES);
    }

    // Valid failed outcome: same publication, worker_failed preserved.
    {
      const { claim } = await stageJob("job-failed-failed", { resultBytes: FAILED_BYTES });
      const completed = await completeFailed("job-failed-failed", claim, {
        code: "worker_failed", reason: "tests failed in parser",
      });
      assert.equal(completed.status, "failed");
      const snapshot = await d.status({ principal: OWNER, jobId: "job-failed-failed" });
      assert.equal(snapshot.failure?.code, "worker_failed");
      assert.equal(snapshot.failure?.reason, "tests failed in parser");
      assert.equal(readFileSync(join(destDir("job-failed-failed"), "result.json"), "utf8"), FAILED_BYTES);
      const manifest = JSON.parse(readFileSync(join(destDir("job-failed-failed"), "manifest.json"), "utf8"));
      assert.equal(manifest.artifacts[RESULT_KIND].sha256, sha256(Buffer.from(FAILED_BYTES, "utf8")));
    }

    // Verbatim prefixed summaries: the node sets the reason to the
    // summary verbatim, so a summary starting with "worker_blocked: "
    // (or "worker_failed: ") publishes like any other valid result,
    // with the prefixed summary preserved as the failure reason.
    {
      const { claim } = await stageJob("job-failed-blockedprefix", { resultBytes: BLOCKED_PREFIXED_BYTES });
      const completed = await completeFailed("job-failed-blockedprefix", claim, {
        code: "worker_blocked", reason: "worker_blocked: waiting for access",
      });
      assert.equal(completed.status, "failed");
      const snapshot = await d.status({ principal: OWNER, jobId: "job-failed-blockedprefix" });
      assert.equal(snapshot.failure?.code, "worker_blocked");
      assert.equal(snapshot.failure?.reason, "worker_blocked: waiting for access");
      assert.equal(readFileSync(join(destDir("job-failed-blockedprefix"), "result.json"), "utf8"), BLOCKED_PREFIXED_BYTES);
      const manifest = JSON.parse(readFileSync(join(destDir("job-failed-blockedprefix"), "manifest.json"), "utf8"));
      assert.equal(manifest.artifacts[RESULT_KIND].sha256, sha256(Buffer.from(BLOCKED_PREFIXED_BYTES, "utf8")));
    }
    {
      const { claim } = await stageJob("job-failed-failedprefix", { resultBytes: FAILED_PREFIXED_BYTES });
      const completed = await completeFailed("job-failed-failedprefix", claim, {
        code: "worker_failed", reason: "worker_failed: parser exploded",
      });
      assert.equal(completed.status, "failed");
      const snapshot = await d.status({ principal: OWNER, jobId: "job-failed-failedprefix" });
      assert.equal(snapshot.failure?.code, "worker_failed");
      assert.equal(snapshot.failure?.reason, "worker_failed: parser exploded");
      assert.equal(readFileSync(join(destDir("job-failed-failedprefix"), "result.json"), "utf8"), FAILED_PREFIXED_BYTES);
    }

    // Missing staged result: skipped — failed terminal commits, no dest.
    {
      const { claim } = await stageJob("job-failed-missing", {});
      const completed = await completeFailed("job-failed-missing", claim, {
        code: "worker_blocked", reason: "needs the missing credential",
      });
      assert.equal(completed.status, "failed", "missing evidence does not withhold the failed terminal");
      assert.equal(existsSync(destDir("job-failed-missing")), false);
      assert.equal(outbox.inspect({ jobId: "job-failed-missing" }).status, "staged");
    }

    // Invalid staged result (no agent-result block): skipped, no dest.
    {
      const { claim } = await stageJob("job-failed-invalid", { resultBytes: '{"ok":true}\n' });
      const completed = await completeFailed("job-failed-invalid", claim, {
        code: "worker_blocked", reason: "needs the missing credential",
      });
      assert.equal(completed.status, "failed");
      assert.equal(existsSync(destDir("job-failed-invalid")), false, "malformed evidence stays out of briefs");
    }

    // Mismatched outcome (staged failed, code worker_blocked): skipped.
    {
      const { claim } = await stageJob("job-failed-mismatch", { resultBytes: FAILED_BYTES });
      const completed = await completeFailed("job-failed-mismatch", claim, {
        code: "worker_blocked", reason: "needs the missing credential",
      });
      assert.equal(completed.status, "failed");
      assert.equal(existsSync(destDir("job-failed-mismatch")), false);
    }

    // Mismatched summary (staged blocked carries a different summary
    // than the worker_blocked reason the declared result produced):
    // the staged bytes are not the result used to decide the outcome,
    // so publication is skipped — e.g. a decoy result.json staged
    // while result.path (verdict.json) decided the terminal.
    {
      const { claim } = await stageJob("job-failed-summarymismatch", { resultBytes: BLOCKED_BYTES });
      const completed = await completeFailed("job-failed-summarymismatch", claim, {
        code: "worker_blocked", reason: "a different block reason entirely",
      });
      assert.equal(completed.status, "failed");
      assert.equal(existsSync(destDir("job-failed-summarymismatch")), false);
    }

    // Unrelated failure (adapter_exit) with a valid blocked result
    // staged: skipped — arbitrary process failures never publish.
    {
      const { claim } = await stageJob("job-failed-unrelated", { resultBytes: BLOCKED_BYTES });
      const completed = await completeFailed("job-failed-unrelated", claim, {
        code: "adapter_exit", reason: "adapter exited 1: boom",
      });
      assert.equal(completed.status, "failed");
      assert.equal(existsSync(destDir("job-failed-unrelated")), false);
      assert.equal(outbox.inspect({ jobId: "job-failed-unrelated" }).status, "staged");
    }

    // Cancellation with a valid blocked result staged: skipped.
    {
      const { claim } = await stageJob("job-failed-canceled", { resultBytes: BLOCKED_BYTES });
      const completed = await completeFailed("job-failed-canceled", claim, {
        status: "canceled", reason: "canceled by owner",
      });
      assert.equal(completed.status, "canceled");
      assert.equal(existsSync(destDir("job-failed-canceled")), false);
    }

    // Stale fence: a completion under a wrong token publishes nothing
    // and withholds the terminal exactly as a stale completed would.
    {
      const { claim } = await stageJob("job-failed-stale", { resultBytes: BLOCKED_BYTES });
      await assert.rejects(
        completeFailed("job-failed-stale", claim, {
          code: "worker_blocked", reason: "needs the missing credential",
          fencingToken: claim.fencingToken + 99,
        }),
        (error) => error?.code === "stale_fence",
      );
      assert.equal((await d.status({ principal: OWNER, jobId: "job-failed-stale" })).status, "running");
      assert.equal(existsSync(destDir("job-failed-stale")), false);
      // The hook itself also refuses a stale fence directly.
      await assert.rejects(
        innerHook({
          jobId: "job-failed-stale", nodeId: "node-vps-1", attemptId: claim.attemptId,
          fencingToken: claim.fencingToken + 99, status: "failed",
          reason: "needs the missing credential",
          failure: { code: "worker_blocked", reason: "needs the missing credential" },
          ownerId: LEADER, leaseExpiresAt: claim.leaseExpiresAt,
          job: { result: { path: "result.json" }, outboxReturn: { destination: "briefs", resultFileName: "result.json" } },
        }),
        isOutboxCode("stale_fence"),
      );
      assert.equal(existsSync(destDir("job-failed-stale")), false);
    }
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// NOT-1753 repair: the worker_blocked/worker_failed outcome is decided
// from the bytes readWorkerResult reads at result.path, but the node
// stages the transcript before re-reading that path for the result
// artifact. A background writer replacing the file in that interval
// (same outcome and summary, different other bytes) must not change
// what publishes: the leader receives the deciding bytes that
// produced the failed terminal, byte for byte.
test("blocked result replaced during transcript staging publishes the deciding bytes", async () => {
  const root = tempRoot("failed-race");
  const workspace = join(root, "ws");
  const briefsRoot = join(root, "briefs");
  mkdirSync(workspace, { recursive: true });
  let t = NOW;
  let n = 0;
  const now = () => t;
  const outbox = createFencedOutbox({
    root: join(root, "outbox-node"),
    briefsRoot,
    forbiddenRoots: [join(root, "ledger")],
    allowedSourceRoots: [workspace, join(root, "scratch")],
    now,
  });
  const fenced = (outcome, summary, evidence) =>
    "# Worker result\n\n```agent-result\n"
    + `${JSON.stringify({ schema: "agent-result/1", outcome, summary, evidence })}\n`
    + "```\n";
  const DECIDING_BYTES = fenced("blocked", "needs the missing credential", "deciding-bytes");
  const REPLACED_BYTES = fenced("blocked", "needs the missing credential", "replaced-after-decision");
  // The racing writer: as soon as the transcript is staged (the await
  // between the outcome decision and the result staging read), the
  // declared result file is replaced with same-outcome/same-summary
  // bytes that did not decide anything.
  const racingOutbox = {
    stage(args) {
      const staged = outbox.stage(args);
      if (args.kind === TRANSCRIPT_KIND) {
        writeFileSync(join(workspace, "result.json"), REPLACED_BYTES);
      }
      return staged;
    },
    inspect: (args) => outbox.inspect(args),
    publish: (args) => outbox.publish(args),
  };
  const innerHook = createOutboxPreTerminalHook(outbox);
  const d = createJobDispatcher({
    now,
    idGenerator: () => `id-${++n}`,
    preTerminalHook: async (ctx) => innerHook(ctx),
  });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    mkdirSync(join(root, "ledger"), { recursive: true });
    const intervals = intervalCapture();
    const budget = createLinuxBudget();
    const { worker } = await setupWorker({
      dispatcher: d, intervals, cli: fakeCli({ resultBytes: DECIDING_BYTES }), budget, outbox: racingOutbox, root,
    });
    const job = {
      ...makeJob("job-failed-race", "idem-failed-race", workspace),
      result: { path: "result.json" },
      outboxReturn: { destination: "briefs", resultFileName: "result.json" },
    };
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
    t += 5_000;
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "failed");
    const snapshot = await d.status({ principal: OWNER, jobId: "job-failed-race" });
    assert.equal(snapshot.status, "failed");
    assert.equal(snapshot.failure?.code, "worker_blocked");
    assert.equal(snapshot.failure?.reason, "needs the missing credential");
    // The file on disk really was replaced mid-staging...
    assert.equal(readFileSync(join(workspace, "result.json"), "utf8"), REPLACED_BYTES);
    // ...but the leader reads the original deciding result.
    const destDir = join(briefsRoot, LEADER, "job-failed-race");
    assert.equal(
      readFileSync(join(destDir, "result.json"), "utf8"), DECIDING_BYTES,
      "published bytes are the ones that decided worker_blocked, not the mid-staging replacement",
    );
    const manifest = JSON.parse(readFileSync(join(destDir, "manifest.json"), "utf8"));
    assert.equal(manifest.status, "published");
    assert.equal(manifest.artifacts[RESULT_KIND].sha256, sha256(Buffer.from(DECIDING_BYTES, "utf8")));
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});
