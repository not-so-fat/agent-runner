// Focused checks for the local pull worker (NOT-1276): claim through
// cleanup on doubles and virtual time, no live service calls.
//
// Three deterministic cases: (1) a fake CLI receives the Deck skill
// binding (MCP env) and a per-run LEXICON_ACTOR, writes a local result in
// the authorized workspace, and status replays strictly ordered events
// with exactly one completion that lands after unit/grant cleanup; the
// adapter session id is preserved as resume data for the next run,
// (2) an owner cancel committed at the dispatcher propagates through the
// poll readback, aborts the launch (process-tree termination), releases
// the unit, leaves no grant file, and never creates a second terminal,
// (3) drain rejects new claims (locally and at the dispatcher) while the
// current run finishes in an isolated scratch workspace, and the
// `node run-one` / `dispatcher enrol` CLI commands run the same wiring —
// production contained wiring (real unit launcher, streaming spawn
// runner, bin) driven only through injectable double runners, never a
// live systemd.

import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { GOLDEN_VECTORS, PROTOCOL_VERSION, validateEvent, validateEventSequence, validateJobStatus } from "../src/protocol.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { BROWSER_EDIT_TOOLS, createLaunchAdapter, discoverLocalCapabilities, normalizeVersion, sanitizeRuntimeCapabilities } from "../src/adapters.js";
import { buildFleetSnapshot, validateFleetSnapshot } from "../src/fleet.js";
import { createSubmitClient } from "../src/client.js";
import { createLinuxBudget, createLinuxUnitLauncher, createSpawnRunner, unitNameForJobId } from "../src/linux-budget.js";
import { createDarwinBudget, createDarwinLauncher, createDarwinSpawnChild } from "../src/darwin.js";
import { FAILURE_TAIL_MAX_BYTES, buildFailure, capFailureTail, scrubFailureSecrets } from "../src/failure.js";
import { runNodeService, startDispatcherService } from "../src/service.js";
// NOT-1936 nodeWorkspacePreparer is loaded guarded (same pattern as
// node-profile below): a tree without the export must still load
// this file so the claim-credential tests run and fail behaviorally
// (see claimTestPreparer below) instead of being masked by a
// load-time error.
let nodeWorkspacePreparer;
let nodeWorkspacePreparerLoadError = null;
try {
  ({ nodeWorkspacePreparer } = await import("../src/service.js"));
} catch (error) {
  nodeWorkspacePreparerLoadError = error;
}
const assertNodeWorkspacePreparerLoaded = () =>
  assert.equal(typeof nodeWorkspacePreparer, "function", `src/service.js must export nodeWorkspacePreparer (${nodeWorkspacePreparerLoadError?.code ?? nodeWorkspacePreparerLoadError ?? "export missing"})`);
// Claim-test preparer factory. On the fixed tree this is the real
// exported nodeWorkspacePreparer. On a pre-fix tree that export does
// not exist, so fall back to the BASE behaviour only (a
// WorkspacePreparer whose provider always returns the node gh login,
// exactly what the old private nodeWorkspacePreparer did): the claim
// tests then fail BEHAVIORALLY — the run completes on the node login
// instead of failing once naming the owner, or the dispatcher claim
// carries no credential — never at module load / export lookup. The
// fallback cannot pass these tests: it ignores the claim credential
// by construction, so passing requires the fixed preparer.
function claimTestPreparer(env, { runGit, ghTokenFor } = {}) {
  if (typeof nodeWorkspacePreparer === "function") {
    return nodeWorkspacePreparer(env, { runGit, ghTokenFor });
  }
  return createWorkspacePreparer({
    now: () => NOW,
    ...(runGit !== undefined ? { runGit } : {}),
    credentialProvider: async (request) => {
      const token = await ghTokenFor(request);
      return {
        token, repository: request.repository, ref: request.ref, sha: request.sha,
        canPush: request.mode === "edit", expiresAt: NOW + 3_600_000,
      };
    },
  });
}
// NOT-1835 node-profile module is loaded guarded: a tree without
// src/node-profile.js (e.g. the pre-NOT-1835 base) must still load
// this file so the profile tests below actually run and report
// their own verdict instead of being masked by a load-time
// ERR_MODULE_NOT_FOUND. Tests that need the module assert the load
// first, so they fail by name, not by crash.
let DEFAULT_NODE_PROFILE;
let NODE_PROFILE_CHECK_INTERVAL_MS;
let NODE_PROFILE_FAILURE_REASONS;
let NODE_PROFILE_ID;
let createNodeProfileChecker;
let runNodeProfileCheck;
let sanitizeNodeProfileReport;
let toNodeReportV2;
let validateNodeProfile;
let normalizeNodeProfile;
let nodeProfileLoadError = null;
try {
  ({
    DEFAULT_NODE_PROFILE,
    NODE_PROFILE_CHECK_INTERVAL_MS,
    NODE_PROFILE_FAILURE_REASONS,
    NODE_PROFILE_ID,
    createNodeProfileChecker,
    runNodeProfileCheck,
    sanitizeNodeProfileReport,
    toNodeReportV2,
    validateNodeProfile,
    normalizeNodeProfile,
  } = await import("../src/node-profile.js"));
} catch (error) {
  nodeProfileLoadError = error;
}
const assertNodeProfileModuleLoaded = () =>
  assert.ok(nodeProfileLoadError === null, "node-profile module must load to run the profile check");
import { createFakeGit, createWorkspacePreparer } from "../src/workspace.js";

const NOW = 1_700_000_000_000;
const OWNER = { ownerId: "owner-deck-1" };
const PARENT_ENV = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
// Safe capability view for a node that can run every runtime's work.
// The spawnFn doubles govern launches, so fixtures report this view
// explicitly at enrolment/heartbeat (discovered through the shared
// resolver on fixture seams), exactly as a live reporting node would.
// Without a reported view the claim path fails closed for jobs naming
// a runtime/client, so runtime jobs could never be claimed here.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    ...PARENT_ENV,
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    OPENAI_API_KEY: "fixture-openai-key",
    CURSOR_API_KEY: "fixture-cursor-key",
    META_API_KEY: "fixture-meta-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});
const BIN = join(dirname(fileURLToPath(import.meta.url)), "..", "bin", "agent-runner.js");
const isCode = (code) => (error) => error?.code === code;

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
    fire(ms) {
      return timers.get(ms)?.cb?.();
    },
  };
}

function harness({ path } = {}) {
  let t = NOW;
  let n = 0;
  const dispatcher = createJobDispatcher({
    ...(path ? { path } : {}),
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

// Fake CLI: reads the Deck skill binding out of the launch plan, writes a
// local result file into the launch cwd, optionally blocks on a gate, then
// emits one claude-format session/message/result stream. Auxiliary count
// of executions, to prove the CLI runs exactly once per job.
function fakeCli({ sessionId = "session-node-1", gate = null, onPlan = null } = {}) {
  return async (plan, helpers) => {
    onPlan?.(plan, helpers);
    const skillEnv = plan.mcpConfig?.mcpServers?.["agent-deck"]?.env ?? {};
    writeFileSync(join(plan.cwd, "result.json"), `${JSON.stringify({
      ok: true,
      actor: plan.env.LEXICON_ACTOR ?? null,
      grantRef: plan.env.AGENT_RUN_GRANT_REF ?? null,
      skillGrantRef: skillEnv.AGENT_RUN_GRANT_REF ?? null,
      deckId: plan.env.AGENT_DECK_ID ?? null,
      tmpdir: plan.env.TMPDIR ?? null,
    }, null, 2)}\n`);
    if (gate) await gate(plan, helpers);
    const aborted = Boolean(helpers.signal?.aborted);
    return {
      exitCode: aborted ? 130 : 0,
      lines: [
        `{"type":"system","subtype":"init","session_id":"${sessionId}"}\n`
        + `{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"${sessionId}"}\n`
        + `{"type":"result","subtype":"success","result":"Done.","session_id":"${sessionId}"}\n`,
      ],
    };
  };
}

// Contained fake launcher: launch() reserves budget AND executes the
// adapter plan exactly once through the delegate spawnFn (the fake CLI),
// exposing `done` settling with that execution — the same contract the
// real LinuxUnitLauncher implements with `systemd-run --wait --pipe`.
// `stop()` releases the reservation (idempotent: abort-stop then cleanup).
function fakeLauncher(budget, order, spawnFn) {
  const launcher = {
    launches: [],
    async launch({ jobId, weight, command, plan, helpers }) {
      const reservation = budget.reserve({ jobId, weight });
      order.push(`launch:${jobId}`);
      const handle = {
        jobId,
        weight,
        command,
        reservation,
        unitName: unitNameForJobId(jobId),
        stopped: false,
        async stop() {
          if (this.stopped) return true;
          order.push(`stop:${jobId}`);
          this.stopped = true;
          budget.release(jobId);
          return true;
        },
      };
      handle.done = (async () => spawnFn(plan, helpers))();
      handle.done.catch(() => {});
      launcher.launches.push(handle);
      return handle;
    },
  };
  return launcher;
}

async function setupWorker({ dispatcher, intervals, adapter, budget, launcher, workspaces, scratchRoot, runToken, outbox = null, workspacePreparer = null, skillServers = [{ name: "agent-deck", command: "deck-mcp" }] }) {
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
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    },
    snapshot: () => ({ capacity: { totalWeight: 10, availableWeight: 10 }, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES }),
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
  });
  await pull.enrol();
  const worker = createLocalWorker({
    pullNode: pull,
    adapter,
    dispatcher,
    budget,
    launcher,
    workspaces,
    workspacePreparer,
    scratchRoot,
    outbox,
    deck: { url: "https://deck.example.test", deckId: "node-default", ...(runToken ? { runToken } : {}) },
    skillServers,
    grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
    cancelPollMs: 1_000,
  });
  return { pull, worker };
}

function tempRoot(label) {
  return mkdtempSync(join(tmpdir(), `agent-runner-node-${label}-`));
}

test("fake CLI receives Deck skill binding, writes local result; status replays ordered events and one completion after cleanup", async () => {
  const root = tempRoot("happy");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const order = [];
  const budget = createLinuxBudget();
  const plans = [];
  const cli = fakeCli({ onPlan: (plan) => plans.push(plan) });
  const launcher = fakeLauncher(budget, order, cli);
  const adapter = createLaunchAdapter("claude", {
    parentEnv: PARENT_ENV,
    spawnFn: cli,
  });
  try {
    const { worker, pull } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [root], scratchRoot,
    });
    // Completion must observe cleanup already done: record budget state
    // and unit-stop position at completion time.
    const originalComplete = d.complete.bind(d);
    d.complete = async (...args) => {
      order.push(`complete:${args[0].jobId}:reserved=${budget.has(args[0].jobId)}`);
      return originalComplete(...args);
    };

    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-node-1", "idem-node-1", workspace) });
    tick(5_000);
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "completed");
    assert.equal(outcome.intendedStatus, "completed");
    assert.equal(outcome.exitCode, 0);
    assert.equal(outcome.completedAfterCleanup, true);
    assert.equal(outcome.actor, "owner-deck-1:job-node-1");
    assert.equal(outcome.sessionId, "session-node-1");
    assert.equal(outcome.resumeId, "session-node-1", "CLI resume data preserved");
    assert.equal(outcome.heartbeatError, null);
    assert.equal(worker.lastHeartbeatError, null);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).heartbeatAt, NOW + 5_000);
    assert.equal(outcome.grantFileRemoved, true);
    assert.equal(existsSync(outcome.grantFile), false);
    assert.equal(existsSync(outcome.scratchDir), false, "per-run scratch removed");
    assert.equal(outcome.unitReleased, true);
    assert.equal(budget.has("job-node-1"), false);
    assert.equal(launcher.launches[0].stopped, true);
    assert.deepEqual(outcome.cleanupErrors, []);
    assert.deepEqual(outcome.appendErrors, []);

    // The single completion landed after the unit stop, with no budget
    // reservation held at completion time.
    const stopAt = order.indexOf("stop:job-node-1");
    const completeAt = order.findIndex((entry) => entry.startsWith("complete:job-node-1"));
    assert.ok(stopAt >= 0 && completeAt > stopAt, `order: ${order.join(", ")}`);
    assert.match(order[completeAt], /reserved=false$/);

    // Fake CLI received the Deck skill binding and per-run actor, and
    // wrote the local result into the authorized workspace. Exactly one
    // execution happened, and it was the contained one: the launcher
    // received the adapter plan's argv/cwd/env and executed that plan.
    assert.equal(plans.length, 1, "CLI executed exactly once (contained launch, no bare second launch)");
    assert.equal(launcher.launches.length, 1);
    assert.deepEqual(launcher.launches[0].command, plans[0].argv);
    assert.equal(plans[0].resumeId, "session-deck-1");
    assert.equal(plans[0].env.LEXICON_ACTOR, "owner-deck-1:job-node-1");
    assert.equal(plans[0].env.AGENT_RUNNER_JOB_ID, "job-node-1", "resumed launch carries the authoritative job id");
    assert.equal(plans[0].env.AGENT_DECK_ID, GOLDEN_VECTORS.deckEditJob.deckId.replace(/^deck-/, ""));
    assert.equal(plans[0].mcpConfig.mcpServers["agent-deck"].env.AGENT_RUN_GRANT_REF, "grant-ref-deck-edit-1");
    const result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.deepEqual(result, {
      ok: true,
      actor: "owner-deck-1:job-node-1",
      grantRef: "grant-ref-deck-edit-1",
      skillGrantRef: "grant-ref-deck-edit-1",
      deckId: GOLDEN_VECTORS.deckEditJob.deckId.replace(/^deck-/, ""),
      tmpdir: outcome.scratchDir,
    });

    // Status replays strictly ordered events with exactly one terminal.
    const replay = await d.readEvents({ principal: OWNER, jobId: "job-node-1", afterSeq: 0 });
    assert.deepEqual(replay.events.map((e) => e.seq), [1, 2, 3, 4, 5, 6, 7]);
    assert.deepEqual(replay.events.map((e) => e.kind), ["status", "status", "log", "log", "log", "artifact", "terminal"]);
    assert.ok(replay.events.every((e) => validateEvent(e).ok));
    assert.deepEqual(validateEventSequence(replay.events), { ok: true, errors: [] });
    const terminals = replay.events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "completed");
    const snapshot = await d.status({ principal: OWNER, jobId: "job-node-1" });
    assert.equal(snapshot.status, "completed");
    assert.equal(snapshot.snapshot.seq, 7);

    // A late second completion cannot create another terminal record.
    await assert.rejects(d.complete({
      jobId: "job-node-1", nodeId: "node-vps-1",
      attemptId: snapshot.attemptId, fencingToken: snapshot.fencingToken,
      status: "completed", exitCode: 0,
    }), isCode("already_terminal"));
    assert.equal((await d.readEvents({ principal: OWNER, jobId: "job-node-1" })).events.filter((e) => e.kind === "terminal").length, 1);

    // Resume data carries into the next run's launch plan.
    const next = makeJob("job-node-2", "idem-node-2", workspace);
    next.resumeSessionId = outcome.resumeId;
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: next });
    const second = await worker.runNext();
    assert.equal(second.status, "completed");
    assert.equal(second.actor, "owner-deck-1:job-node-2");
    assert.equal(plans.at(-1).resumeId, "session-node-1");

    // Failed unit launch with a retained recoverable handle: the unit may
    // be live, so cleanup must stop the handle (freeing its reservation)
    // before completion — never leak the unit behind a terminal job.
    const failBudget = createLinuxBudget();
    let failStopCalls = 0;
    const failingLauncher = {
      async launch({ jobId, weight }) {
        const reservation = failBudget.reserve({ jobId, weight });
        const retainedHandle = {
          jobId,
          reservation,
          unitName: unitNameForJobId(jobId),
          async stop() {
            failStopCalls += 1;
            failBudget.release(jobId);
            return true;
          },
        };
        const error = new TypeError(`failed to capture unit properties of ${unitNameForJobId(jobId)}; unit still up`);
        error.handle = retainedHandle;
        throw error;
      },
    };
    const failWorker = createLocalWorker({
      pullNode: pull,
      adapter,
      dispatcher: d,
      budget: failBudget,
      launcher: failingLauncher,
      workspaces: [root],
      scratchRoot,
      deck: { url: "https://deck.example.test" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-node-fail-1", "idem-node-fail-1", workspace) });
    const failOutcome = await failWorker.runNext();
    assert.equal(failOutcome.status, "failed");
    assert.match(failOutcome.reason, /failed to capture unit properties/);
    assert.equal(failStopCalls >= 1, true, "retained handle stop retried during cleanup");
    assert.equal(failBudget.has("job-node-fail-1"), false, "reservation freed, unit not leaked");
    assert.equal(failOutcome.unitReleased, true);
    assert.deepEqual(failOutcome.cleanupErrors, []);
    assert.equal(failOutcome.grantFileRemoved, true);
    assert.equal(existsSync(failOutcome.grantFile), false);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-node-fail-1" })).status, "failed");

    // Persistent stop failure: the retry also fails, so completion is
    // withheld while the unit stays live — never a terminal job over a
    // running unit. The reservation and the running claim are retained
    // for reconciliation; grant/scratch cleanup still lands.
    const stuckBudget = createLinuxBudget();
    let stuckStopCalls = 0;
    let stuckHandle = null;
    const stuckLauncher = {
      async launch({ jobId, weight, plan, helpers }) {
        const reservation = stuckBudget.reserve({ jobId, weight });
        stuckHandle = {
          jobId,
          reservation,
          unitName: unitNameForJobId(jobId),
          async stop() {
            stuckStopCalls += 1;
            throw new TypeError(`failed to stop ${unitNameForJobId(jobId)} (reservation kept)`);
          },
        };
        stuckHandle.done = (async () => cli(plan, helpers))();
        stuckHandle.done.catch(() => {});
        return stuckHandle;
      },
      getHandle() { return stuckHandle; },
    };
    const stuckWorker = createLocalWorker({
      pullNode: pull,
      adapter,
      dispatcher: d,
      budget: stuckBudget,
      launcher: stuckLauncher,
      workspaces: [root],
      scratchRoot,
      deck: { url: "https://deck.example.test" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-node-stuck-1", "idem-node-stuck-1", workspace) });
    const stuckOutcome = await stuckWorker.runNext();
    assert.equal(stuckOutcome.intendedStatus, "completed");
    assert.equal(stuckOutcome.completionWithheld, true);
    assert.equal(stuckOutcome.completedAfterCleanup, false);
    assert.equal(stuckOutcome.completionError.code, "containment_not_released");
    assert.equal(stuckOutcome.unitReleased, false);
    assert.ok(stuckStopCalls >= 2, "stop retried before withholding completion");
    assert.equal(stuckBudget.has("job-node-stuck-1"), true, "reservation retained under the live unit");
    assert.equal(stuckOutcome.grantFileRemoved, true);
    assert.equal(existsSync(stuckOutcome.grantFile), false);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-node-stuck-1" })).status, "running", "no terminal record over a live unit");
    assert.equal(stuckWorker.cancel("job-node-stuck-1"), true, "active run retained for reconciliation");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// -- pre-session sign-in failure: requeue to another node (NOT-1795) -------

async function enrollAuthPullNode(d, intervals, nodeId) {
  const token = await d.createEnrolmentToken({ nodeId });
  const pull = createPullNode({
    dispatcher: d,
    nodeId,
    enrolmentToken: token.enrolmentToken,
    enrol: {
      capabilities: ["read", "write"],
      labels: { host: "vps" },
      os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    },
    snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, runnerVersion: PROTOCOL_VERSION }),
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
  });
  await pull.enrol();
  return pull;
}

function authWorkerFor(d, intervals, pull, adapter, root, scratchRoot) {
  return createLocalWorker({
    pullNode: pull,
    adapter,
    dispatcher: d,
    workspaces: [root],
    scratchRoot,
    grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
    cancelPollMs: 1_000,
  });
}

// Adapter doubles: one whose CLI exits 1 on sign-in before any session
// starts (no session id, but — like a real adapter — its stderr line is
// streamed as a log event before the failure is classified), one that
// completes with a session.
const AUTH_FAIL_ADAPTER = {
  runtime: "claude",
  async run() {
    return {
      exitCode: 1,
      stdoutTail: "",
      stderrTail: "Error: Authentication required. Please run 'agent login' first.\n",
      events: [
        { runtime: "claude", kind: "error", text: "Error: Authentication required. Please run 'agent login' first." },
      ],
    };
  },
};
const AUTH_OK_ADAPTER = {
  runtime: "claude",
  async run() {
    return {
      exitCode: 0,
      sessionId: "session-auth-ok",
      events: [
        { runtime: "claude", kind: "session", sessionId: "session-auth-ok" },
        { runtime: "claude", kind: "message", text: "Done.", sessionId: "session-auth-ok" },
        { runtime: "claude", kind: "result", text: "Done.", sessionId: "session-auth-ok" },
      ],
    };
  },
};

test("a launch failing on sign-in before a session starts requeues and completes on a second node, and on the only node ends through the blocked path naming the failure and node", async () => {
  const root = tempRoot("auth-move");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  try {
    const pull1 = await enrollAuthPullNode(d, intervals, "node-auth-1");
    const pull2 = await enrollAuthPullNode(d, intervals, "node-auth-2");
    const worker1 = authWorkerFor(d, intervals, pull1, AUTH_FAIL_ADAPTER, root, scratchRoot);
    const worker2 = authWorkerFor(d, intervals, pull2, AUTH_OK_ADAPTER, root, scratchRoot);

    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-auth-move", "idem-auth-move", workspace) });

    const first = await worker1.runNext();
    assert.equal(first.status, "queued", "pre-session sign-in failure is not terminal");
    assert.equal(first.intendedStatus, "queued");
    assert.match(first.authWait, /awaiting sign-in: runtime_auth_failed on node-auth-1/);
    const node1 = await d.getNode({ nodeId: "node-auth-1" });
    assert.equal(node1.runtimeCapabilities.clients.claude.state, "no");
    assert.match(node1.runtimeCapabilities.clients.claude.reason, /^no: auth failed at launch$/);

    const second = await worker2.runNext();
    assert.equal(second.status, "completed");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-auth-move" })).status, "completed");

    const events = (await d.readEvents({ principal: OWNER, jobId: "job-auth-move" })).events;
    const requeued = events.find((e) => e.kind === "status" && e.payload?.status === "queued" && /awaiting sign-in/.test(e.payload?.reason ?? ""));
    assert.ok(requeued, "a queued event records the sign-in release");
    assert.equal(requeued.nodeId, "node-auth-1", "the event names the first node");
    assert.match(requeued.payload.reason, /runtime_auth_failed/);
    const terminal = events.find((e) => e.kind === "terminal");
    assert.equal(terminal?.nodeId, "node-auth-2");
    assert.equal(terminal?.payload?.status, "completed");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }

  // Only node: the same pre-session sign-in failure cannot move, so
  // the requeued job ends through the blocked path instead.
  {
  const root = tempRoot("auth-blocked");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  try {
    const pull = await enrollAuthPullNode(d, intervals, "node-auth-only");
    const worker = authWorkerFor(d, intervals, pull, AUTH_FAIL_ADAPTER, root, scratchRoot);

    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-auth-blocked", "idem-auth-blocked", workspace) });
    const first = await worker.runNext();
    assert.equal(first.status, "queued");
    assert.match(first.authWait, /runtime_auth_failed on node-auth-only/);

    // The mark holds: the same node is not claimed again for this
    // client (its heartbeat snapshot still probes `yes`).
    assert.equal(await worker.runNext(), null, "the marked node does not reclaim the job");

    // Blocked expiry: the first sweep stamps the blocked transition;
    // after BLOCKED_EXPIRY_MS the job ends failed with a reason naming
    // the sign-in failure and the node. Reads are pure (NOT-1839): a
    // status read alone never expires it — the service sweep does.
    const queued = await d.status({ principal: OWNER, jobId: "job-auth-blocked" });
    assert.equal(queued.status, "queued");
    await d.expireStaleNodes();
    tick(600_000);
    const notSwept = await d.status({ principal: OWNER, jobId: "job-auth-blocked" });
    assert.equal(notSwept.status, "queued", "status read does not sweep blocked expiry");
    await d.expireStaleNodes();
    const ended = await d.status({ principal: OWNER, jobId: "job-auth-blocked" });
    assert.equal(ended.status, "failed");
    assert.match(ended.reason, /runtime_auth_failed/);
    assert.match(ended.reason, /node-auth-only/);
    assert.match(ended.reason, /unschedulable/);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
  }
});

test("cancel terminates the launch, releases its unit, and leaves no grant file", async () => {
  const root = tempRoot("cancel");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  const order = [];
  const budget = createLinuxBudget();
  const state = { entered: false, aborted: false };
  let markEntered;
  const entered = new Promise((resolvePromise) => { markEntered = resolvePromise; });
  const gate = (plan, helpers) => new Promise((resolvePromise) => {
    state.entered = true;
    markEntered();
    const onAbort = () => { state.aborted = true; resolvePromise(); };
    if (helpers.signal?.aborted) onAbort();
    else helpers.signal?.addEventListener?.("abort", onAbort, { once: true });
  });
  const cli = fakeCli({ gate });
  const launcher = fakeLauncher(budget, order, cli);
  const adapter = createLaunchAdapter("claude", {
    parentEnv: PARENT_ENV,
    spawnFn: cli,
  });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [root], scratchRoot,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-cancel-1", "idem-cancel-1", workspace) });

    const runPromise = worker.runNext();
    await entered;
    assert.equal(state.entered, true);

    // Owner cancel commits the one terminal record at the dispatcher; the
    // worker poll readback observes it and aborts the launch.
    const canceled = await d.cancel({ principal: OWNER, jobId: "job-cancel-1" });
    assert.equal(canceled.status, "canceled");
    await intervals.fire(1_000);

    const outcome = await runPromise;
    assert.equal(state.aborted, true, "launch aborted (process tree terminated)");
    assert.equal(outcome.status, "canceled");
    assert.equal(outcome.intendedStatus, "canceled");
    assert.equal(outcome.aborted, true);
    assert.equal(outcome.exitCode, 130);
    assert.equal(outcome.unitReleased, true);
    assert.equal(budget.has("job-cancel-1"), false, "unit reservation released");
    assert.equal(launcher.launches[0].stopped, true);
    assert.equal(outcome.unitName, unitNameForJobId("job-cancel-1"));
    assert.equal(outcome.grantFileRemoved, true);
    assert.equal(existsSync(outcome.grantFile), false, "no grant file left");
    assert.equal(existsSync(outcome.scratchDir), false, "per-run scratch removed");
    assert.deepEqual(outcome.cleanupErrors, []);
    assert.equal(outcome.completionError.code, "already_terminal");
    assert.equal(outcome.terminalDeduplicated, true);
    assert.equal(worker.cancel("job-cancel-1"), false, "no active run remains");

    // Exactly one terminal record stands: the dispatcher's cancel.
    const replay = await d.readEvents({ principal: OWNER, jobId: "job-cancel-1", afterSeq: 0 });
    assert.deepEqual(validateEventSequence(replay.events), { ok: true, errors: [] });
    const terminals = replay.events.filter((e) => e.kind === "terminal");
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].payload.status, "canceled");
    assert.equal(terminals[0].payload.reason, "canceled by owner");
    assert.equal(terminals.at(-1).seq, replay.events.at(-1).seq);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-cancel-1" })).status, "canceled");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("drain rejects new work while the current run finishes in isolated scratch; CLI commands run the same wiring", async () => {
  const root = tempRoot("drain");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  const order = [];
  const budget = createLinuxBudget();
  const plans = [];
  let markEntered;
  const entered = new Promise((resolvePromise) => { markEntered = resolvePromise; });
  let releaseGate;
  const gatePromise = new Promise((resolvePromise) => { releaseGate = resolvePromise; });
  const cli = fakeCli({
    onPlan: (plan) => { plans.push(plan); markEntered(); },
    gate: () => gatePromise,
  });
  const launcher = fakeLauncher(budget, order, cli);
  const adapter = createLaunchAdapter("claude", {
    parentEnv: PARENT_ENV,
    spawnFn: cli,
  });
  try {
    const { pull, worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [join(root, "authorized")], scratchRoot,
    });
    // Job A names a workspace outside the authorized roots: it must run
    // in isolated scratch. Job B is authorized and stays queued.
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-drain-a", "idem-drain-a", join(root, "unauthorized")) });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-drain-b", "idem-drain-b", join(root, "authorized", "b")) });

    const runPromise = worker.runNext();
    await entered;
    assert.equal(plans[0].workspaceRoot.startsWith(scratchRoot), true);
    assert.equal(plans[0].env.TMPDIR, plans[0].workspaceRoot);

    const drained = await worker.drain();
    assert.equal(worker.draining, true);
    assert.equal(drained.draining, true);
    assert.equal((await d.getNode({ nodeId: "node-vps-1" })).state, "draining");
    await assert.rejects(async () => worker.claimNext(), isCode("node_unavailable"));
    assert.equal(await worker.runNext(), null, "drain rejects new work without claiming");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-drain-b" })).status, "queued");

    // The current run finishes normally under the drain.
    releaseGate();
    const outcome = await runPromise;
    assert.equal(outcome.status, "completed");
    assert.equal(outcome.isolatedWorkspace, true);
    assert.equal(outcome.workspaceRoot, outcome.scratchDir);
    assert.equal(outcome.grantFileRemoved, true);
    assert.equal(existsSync(outcome.scratchDir), false, "isolated scratch workspace removed");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-drain-b" })).status, "queued");

    // Symlink escape: a workspace path textually inside the authorized
    // root but symlinked outside it must run isolated in scratch, never
    // in the link target.
    await worker.undrain();
    const authorizedRoot = join(root, "authorized");
    mkdirSync(authorizedRoot, { recursive: true });
    const outsideTarget = join(root, "outside-target");
    symlinkSync(outsideTarget, join(authorizedRoot, "escape"), "dir");
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-symlink-1", "idem-symlink-1", join(authorizedRoot, "escape")) });
    const queuedB = await worker.runNext();
    assert.equal(queuedB.status, "completed", "previously queued authorized job runs first");
    const slinkOutcome = await worker.runNext();
    assert.equal(slinkOutcome.jobId, "job-symlink-1");
    assert.equal(slinkOutcome.status, "completed");
    assert.equal(slinkOutcome.isolatedWorkspace, true, "symlink escape falls back to isolated scratch");
    assert.equal(slinkOutcome.workspaceRoot, slinkOutcome.scratchDir);
    assert.equal(existsSync(outsideTarget), false, "link target outside the authorized root untouched");

    // Cyclic workspace symlinks (a two-link loop and a self-link) must
    // degrade to isolated scratch inside the cleanup lifecycle — never
    // a stack overflow before cleanup that leaks the active run.
    symlinkSync(join(authorizedRoot, "cycle-b"), join(authorizedRoot, "cycle-a"), "dir");
    symlinkSync(join(authorizedRoot, "cycle-a"), join(authorizedRoot, "cycle-b"), "dir");
    symlinkSync(join(authorizedRoot, "self"), join(authorizedRoot, "self"), "dir");
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-cycle-1", "idem-cycle-1", join(authorizedRoot, "cycle-a")) });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-cycle-2", "idem-cycle-2", join(authorizedRoot, "self")) });
    const cycleOutcome = await worker.runNext();
    assert.equal(cycleOutcome.jobId, "job-cycle-1");
    assert.equal(cycleOutcome.status, "completed");
    assert.equal(cycleOutcome.isolatedWorkspace, true, "symlink cycle falls back to isolated scratch");
    assert.equal(cycleOutcome.workspaceRoot, cycleOutcome.scratchDir);
    assert.equal(existsSync(cycleOutcome.scratchDir), false, "scratch cleaned after cycle run");
    assert.equal(worker.cancel("job-cycle-1"), false, "no active run leaked after cycle run");
    const selfOutcome = await worker.runNext();
    assert.equal(selfOutcome.jobId, "job-cycle-2");
    assert.equal(selfOutcome.status, "completed");
    assert.equal(selfOutcome.isolatedWorkspace, true, "self-link falls back to isolated scratch");

    // Contained Cursor launch: launch MCP setup wraps the launcher
    // spawn, so the materialized `.cursor/mcp.json` (Deck binding with
    // the grant ref) is on disk while the contained CLI runs and is
    // restored away afterwards — inspecting plan.mcpConfig alone would
    // mask a contained launch that never received its config file.
    const cursorSeen = {};
    const cursorCli = async (plan) => {
      cursorSeen.exists = existsSync(plan.mcpConfigPath);
      cursorSeen.cfg = cursorSeen.exists ? JSON.parse(readFileSync(plan.mcpConfigPath, "utf8")) : null;
      return {
        exitCode: 0,
        lines: [
          `{"type":"system","subtype":"init","session_id":"session-cursor-1"}\n`
          + `{"type":"result","subtype":"success","result":"Done.","session_id":"session-cursor-1"}\n`,
        ],
      };
    };
    const cursorBudget = createLinuxBudget();
    const cursorLauncher = fakeLauncher(cursorBudget, order, cursorCli);
    const cursorAdapter = createLaunchAdapter("cursor", { parentEnv: PARENT_ENV, spawnFn: cursorCli });
    const cursorWorker = createLocalWorker({
      pullNode: pull,
      adapter: cursorAdapter,
      dispatcher: d,
      budget: cursorBudget,
      launcher: cursorLauncher,
      workspaces: [authorizedRoot],
      scratchRoot,
      deck: { url: "https://deck.example.test" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });
    const cursorWs = join(authorizedRoot, "cursor-ws");
    mkdirSync(cursorWs, { recursive: true });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-cursor-1", "idem-cursor-1", cursorWs) });
    const cursorOutcome = await cursorWorker.runNext();
    assert.equal(cursorOutcome.status, "completed");
    assert.equal(cursorSeen.exists, true, "contained cursor CLI saw materialized .cursor/mcp.json");
    assert.equal(cursorSeen.cfg.mcpServers["agent-deck"].env.AGENT_RUN_GRANT_REF, "grant-ref-deck-edit-1");
    assert.equal(existsSync(join(cursorWs, ".cursor", "mcp.json")), false, "cursor config restored after contained run");
    assert.equal(existsSync(join(cursorWs, ".cursor")), false, "created .cursor dir removed after contained run");

    // CLI wiring: `node run-one` runs claim→cleanup against the fixture
    // fake CLI; `dispatcher enrol` issues a credential on a --db file.
    const cliWorkspace = join(realpathSync(root), "cli-ws");
    const runOne = spawnSync(
      process.execPath,
      [BIN, "node", "run-one", "--fixture", "--workspace", cliWorkspace],
      { encoding: "utf8", timeout: 10_000 },
    );
    assert.equal(runOne.status, 0, runOne.stderr);
    const cliOutcome = JSON.parse(runOne.stdout.trim().split("\n")[0]);
    assert.equal(cliOutcome.status, "completed");
    assert.equal(cliOutcome.sessionId, "session-node-cli-1");
    assert.equal(cliOutcome.grantFileRemoved, true);
    const cliResult = JSON.parse(readFileSync(join(cliWorkspace, "result.json"), "utf8"));
    assert.equal(cliResult.actor, "owner-deck-1:job-node-cli-1");
    assert.equal(cliResult.skillGrantRef, "grant-ref-deck-edit-1");

    // The v2 fixture job names clientId claude, so enrolment/run-one
    // capability discovery only reports the node schedulable when a
    // claude binary is on PATH (absent on CI). A stub binary whose
    // sign-in probe exits 0 stands in; launches themselves go through
    // the fake systemd runner below, never this stub.
    const fakeBinDir = join(root, "fake-bin");
    mkdirSync(fakeBinDir, { recursive: true });
    writeFileSync(join(fakeBinDir, "claude"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    const pathWithFakeClaude = `${fakeBinDir}:${process.env.PATH ?? ""}`;

    const enrol = spawnSync(
      process.execPath,
      [BIN, "dispatcher", "enrol", "node-cli-1", "--db", join(root, "dispatcher.sqlite")],
      { encoding: "utf8", timeout: 10_000, env: { ...process.env, PATH: pathWithFakeClaude } },
    );
    assert.equal(enrol.status, 0, enrol.stderr);
    const enrolled = JSON.parse(enrol.stdout.trim().split("\n")[0]);
    assert.equal(enrolled.nodeId, "node-cli-1");
    assert.equal(typeof enrolled.credential, "string");
    assert.equal(enrolled.state, "active");

    // Production wiring: without --fixture, `node run-one` refuses to
    // fabricate fixture work without a --db dispatcher file…
    const prodNoDb = spawnSync(
      process.execPath,
      [BIN, "node", "run-one", "--workspace", cliWorkspace],
      { encoding: "utf8", timeout: 10_000 },
    );
    assert.notEqual(prodNoDb.status, 0);
    assert.match(prodNoDb.stderr, /--db/);

    // Production contained wiring, no live systemd: the REAL
    // LinuxUnitLauncher driven by an injectable streaming double runner,
    // through the real LocalWorker. The double holds the contained CLI
    // open on a gate after streaming its first lines, so sequenced
    // events must arrive during execution (not after exit), and the
    // generated systemd-run argv must carry the adapter cwd as the
    // unit WorkingDirectory (the fake launcher above executes the plan
    // directly and would mask a dropped cwd). When WorkingDirectory is
    // missing the double falls back to a temp dir, so a regression
    // cannot write into the repo cwd.
    // The launch resolves the workspace path (e.g. /var -> /private/var on
    // macOS), so fixture expectations use the resolved root.
    mkdirSync(join(root, "prod-ws"), { recursive: true });
    const prodWorkspace = join(realpathSync(root), "prod-ws");
    const prodCalls = [];
    let releaseProdGate;
    const prodGate = new Promise((resolvePromise) => { releaseProdGate = resolvePromise; });
    let markProdEntered;
    const prodEntered = new Promise((resolvePromise) => { markProdEntered = resolvePromise; });
    let prodCommandTail = null;
    const prodRunner = async (argv, callbacks = {}) => {
      prodCalls.push([...argv]);
      if (argv[0] === "systemctl" && argv[2] === "show" && argv[3] === "agent-deck-workers.slice") {
        return { code: 0, stdout: "LoadState=loaded\nCPUWeight=10\nMemoryMax=4G\n", stderr: "" };
      }
      if (argv[0] === "systemd-run") {
        const props = {};
        const setenv = {};
        argv.forEach((arg, i) => {
          if (arg === "-p") {
            const eq = argv[i + 1].indexOf("=");
            props[argv[i + 1].slice(0, eq)] = argv[i + 1].slice(eq + 1);
          }
        });
        for (const arg of argv) {
          if (!arg.startsWith("--setenv=")) continue;
          const kv = arg.slice("--setenv=".length);
          setenv[kv.slice(0, kv.indexOf("="))] = kv.slice(kv.indexOf("=") + 1);
        }
        prodCommandTail = argv.slice(argv.indexOf("--") + 1);
        const workDir = props.WorkingDirectory ?? join(root, "no-working-directory");
        mkdirSync(workDir, { recursive: true });
        const mcpArg = prodCommandTail.find((arg) => arg.startsWith("--mcp-config="));
        const mcpValue = mcpArg ? mcpArg.slice("--mcp-config=".length) : null;
        const skillGrantRef = mcpValue
          ? JSON.parse(mcpValue.startsWith("{") ? mcpValue : readFileSync(mcpValue, "utf8")).mcpServers?.["agent-deck"]?.env?.AGENT_RUN_GRANT_REF ?? null
          : null;
        writeFileSync(join(workDir, "result.json"), `${JSON.stringify({
          ok: true,
          actor: setenv.LEXICON_ACTOR ?? null,
          grantRef: setenv.AGENT_RUN_GRANT_REF ?? null,
          skillGrantRef,
          workingDirectory: props.WorkingDirectory ?? null,
        })}\n`);
        const sessionId = "session-prod-1";
        callbacks.onStdout?.(`{"type":"system","subtype":"init","session_id":"${sessionId}"}\n`);
        callbacks.onStdout?.(`{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"${sessionId}"}\n`);
        markProdEntered();
        await prodGate;
        callbacks.onStdout?.(`{"type":"result","subtype":"success","result":"Done.","session_id":"${sessionId}"}\n`);
        return { code: 0, stdout: "", stderr: "" };
      }
      if (argv[0] === "systemctl" && argv[2] === "stop") return { code: 0, stdout: "", stderr: "" };
      return { code: 1, stdout: "", stderr: `unexpected argv: ${argv.join(" ")}` };
    };
    const prodBudget = createLinuxBudget();
    const prodLauncher = createLinuxUnitLauncher({ budget: prodBudget, runner: prodRunner });
    let bareCalls = 0;
    const bareAdapter = createLaunchAdapter("claude", {
      parentEnv: PARENT_ENV,
      spawnFn: async () => { bareCalls += 1; return { exitCode: 0, lines: [] }; },
    });
    const prodWorker = createLocalWorker({
      pullNode: pull,
      adapter: bareAdapter,
      dispatcher: d,
      budget: prodBudget,
      launcher: prodLauncher,
      workspaces: [root],
      scratchRoot,
      deck: { url: "https://deck.example.test" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-prod-1", "idem-prod-1", prodWorkspace) });
    const observed = [];
    let prodSettled = false;
    const prodRun = prodWorker.runNext({ onEvent: (event) => observed.push(event) })
      .then((outcome) => { prodSettled = true; return outcome; });
    try {
      await prodEntered;
      assert.equal(prodSettled, false, "contained CLI still running behind the gate");
      assert.deepEqual(observed.map((event) => event.kind), ["session", "message"], "events streamed during execution, before unit exit");
      const runArgv = prodCalls.find((argv) => argv[0] === "systemd-run");
      assert.ok(runArgv.includes("--wait") && runArgv.includes("--pipe"), `argv: ${runArgv.join(" ")}`);
      assert.ok(runArgv.includes(`WorkingDirectory=${prodWorkspace}`), `systemd argv must carry the adapter cwd as WorkingDirectory: ${runArgv.join(" ")}`);
      assert.ok(runArgv.includes("--setenv=LEXICON_ACTOR=owner-deck-1:job-prod-1"));
      assert.ok(runArgv.includes("--setenv=AGENT_RUNNER_JOB_ID=job-prod-1"), `contained resumed launch must carry the authoritative job id: ${runArgv.join(" ")}`);
      assert.equal(prodCommandTail[0], "claude");
    } finally {
      releaseProdGate();
    }
    const prodOutcome = await prodRun;
    assert.equal(prodOutcome.status, "completed");
    assert.equal(prodOutcome.sessionId, "session-prod-1");
    assert.equal(bareCalls, 0, "contained launch only; the bare adapter spawn never ran");
    assert.equal(prodBudget.has("job-prod-1"), false);
    assert.equal(prodOutcome.unitReleased, true);
    assert.equal(prodOutcome.grantFileRemoved, true);
    assert.equal(existsSync(join(root, "no-working-directory", "result.json")), false, "CLI ran in the unit WorkingDirectory, not a fallback cwd");
    assert.deepEqual(JSON.parse(readFileSync(join(prodWorkspace, "result.json"), "utf8")), {
      ok: true,
      actor: "owner-deck-1:job-prod-1",
      grantRef: "grant-ref-deck-edit-1",
      skillGrantRef: "grant-ref-deck-edit-1",
      workingDirectory: prodWorkspace,
    });
    const prodReplay = await d.readEvents({ principal: OWNER, jobId: "job-prod-1", afterSeq: 0 });
    assert.deepEqual(validateEventSequence(prodReplay.events), { ok: true, errors: [] });
    assert.equal(prodReplay.events.filter((event) => event.kind === "terminal").length, 1);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-prod-1" })).status, "completed");
    // The production spawn runner (the one bin wires into the launcher)
    // streams chunks through its callbacks before settling — driven here
    // with node itself as the double executable, no live systemd. When
    // a stream callback is supplied the chunk is delivered incrementally
    // and not retained in the settled result; without callbacks the
    // legacy buffered { code, stdout, stderr } shape is preserved.
    const { createSpawnRunner } = await import("../src/linux-budget.js");
    assert.equal(typeof createSpawnRunner, "function", "production spawn runner is exported for bin wiring");
    const spawnRunner = createSpawnRunner();
    const streamedChunks = [];
    let spawnSettled = false;
    let firstChunkBeforeSettle = false;
    const streamedResult = await spawnRunner(
      [process.execPath, "-e", "process.stdout.write('one\\n'); setTimeout(() => process.stdout.write('two\\n'), 30);"],
      {
        onStdout: (chunk) => {
          if (!spawnSettled && streamedChunks.length === 0) firstChunkBeforeSettle = true;
          streamedChunks.push(String(chunk));
        },
      },
    ).then((result) => { spawnSettled = true; return result; });
    assert.equal(firstChunkBeforeSettle, true, "first chunk delivered before the runner settled, not buffered until exit");
    assert.equal(streamedChunks.join(""), "one\ntwo\n");
    assert.deepEqual(streamedResult, { code: 0, stdout: "", stderr: "" });
    assert.deepEqual(
      await spawnRunner([process.execPath, "-e", "process.stdout.write('x\\n')"]),
      { code: 0, stdout: "x\n", stderr: "" },
      "no callbacks: buffered result, legacy runner shape",
    );

    // Bin production wiring through its injectable runner seam: with
    // --db + the enrolled credential, `node run-one` consumes the queued
    // claim already in the file, and --systemd-runner substitutes a
    // double executable for systemctl/systemd-run — deterministic, and
    // the real systemd is never invoked. The double logs every argv it
    // receives, writes the CLI result into the unit WorkingDirectory,
    // and streams the CLI lines back on stdout.
    const dbFile = join(root, "dispatcher.sqlite");
    {
      const seed = createJobDispatcher({ path: dbFile, now: () => NOW });
      seedDeckKey(seed, GOLDEN_VECTORS.deckEditJob.deckId);
      try {
        await seed.submit({
          principal: OWNER,
          job: makeJob("job-prod-bin-1", "idem-prod-bin-1", cliWorkspace),
          grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
        });
      } finally {
        seed.close();
      }
    }
    const fakeSystemdPath = join(root, "fake-systemd");
    const fakeSystemdLog = join(root, "systemd-calls.jsonl");
    writeFileSync(fakeSystemdPath, `#!/usr/bin/env node
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
const NL = String.fromCharCode(10);
const args = process.argv.slice(2);
if (process.env.AGENT_RUNNER_FAKE_SYSTEMD_LOG) appendFileSync(process.env.AGENT_RUNNER_FAKE_SYSTEMD_LOG, JSON.stringify(args) + NL);
if (args.includes("show")) { process.stdout.write(["LoadState=loaded", "CPUWeight=10", "MemoryMax=4G"].join(NL) + NL); process.exit(0); }
if (args.some((arg) => arg.startsWith("--unit="))) {
  const props = {};
  const setenv = {};
  args.forEach((arg, i) => { if (arg === "-p") { const eq = args[i + 1].indexOf("="); props[args[i + 1].slice(0, eq)] = args[i + 1].slice(eq + 1); } });
  for (const arg of args) { if (!arg.startsWith("--setenv=")) continue; const kv = arg.slice(9); setenv[kv.slice(0, kv.indexOf("="))] = kv.slice(kv.indexOf("=") + 1); }
  const workDir = props.WorkingDirectory ?? process.cwd();
  const tail = args.slice(args.indexOf("--") + 1);
  const mcpArg = tail.find((arg) => arg.startsWith("--mcp-config="));
  let skillGrantRef = null;
  let skillUrl = null;
  let skillDeckHeader = null;
  if (mcpArg) { try { const v = mcpArg.slice("--mcp-config=".length); const cfg = JSON.parse(v.startsWith("{") ? v : readFileSync(v, "utf8")).mcpServers?.["agent-deck"]; skillGrantRef = cfg?.env?.AGENT_RUN_GRANT_REF ?? null; skillUrl = cfg?.url ?? null; skillDeckHeader = cfg?.headers?.["x-agent-deck-deck-id"] ?? null; } catch {} }
  writeFileSync(join(workDir, "result.json"), JSON.stringify({ ok: true, actor: setenv.LEXICON_ACTOR ?? null, grantRef: setenv.AGENT_RUN_GRANT_REF ?? null, skillGrantRef, skillUrl, skillDeckHeader, workingDirectory: props.WorkingDirectory ?? null }) + NL);
  const sessionId = "session-prod-bin-1";
  process.stdout.write('{"type":"system","subtype":"init","session_id":"' + sessionId + '"}' + NL);
  process.stdout.write('{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"' + sessionId + '"}' + NL);
  process.stdout.write('{"type":"result","subtype":"success","result":"Done.","session_id":"' + sessionId + '"}' + NL);
  process.exit(0);
}
if (args.includes("stop")) process.exit(0);
process.exit(1);
`);
    chmodSync(fakeSystemdPath, 0o755);
    // Local-mode Deck endpoint double for the run-one preflight bind.
    const deckServer = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      let body = null;
      try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
      if (req.method === "DELETE") { res.writeHead(200, { "Content-Type": "application/json" }); return res.end("{}"); }
      if (body?.method === "initialize") {
        res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": "sess-bin-local" });
        return res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { protocolVersion: "2024-11-05", capabilities: { tools: {} } } }));
      }
      if (body?.method === "notifications/initialized") { res.writeHead(202); return res.end(); }
      res.writeHead(400, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: body?.id ?? null, error: { code: -32000, message: "BAD_REQUEST" } }));
    });
    await new Promise((resolve) => deckServer.listen(0, "127.0.0.1", resolve));
    const deckUrl = `http://127.0.0.1:${deckServer.address().port}/mcp`;
    // Async spawn (not spawnSync): the event loop must stay free to
    // answer the run-one preflight's Deck initialize requests.
    const prodBin = await new Promise((resolve, reject) => {
      const child = spawn(
        process.execPath,
        [BIN, "node", "run-one", "--db", dbFile, "--node", "node-cli-1", "--credential", enrolled.credential, "--workspace", cliWorkspace, "--systemd-runner", fakeSystemdPath],
        {
          timeout: 10_000,
          env: {
            ...process.env,
            PATH: pathWithFakeClaude,
            AGENT_RUNNER_DECK_MCP_URL: deckUrl,
            AGENT_RUNNER_GRANT_REFERENCE: "grant-ref-deck-edit-1",
            AGENT_RUNNER_FAKE_SYSTEMD_LOG: fakeSystemdLog,
          },
        },
      );
      let stdout = "";
      let stderr = "";
      child.stdout.setEncoding("utf8");
      child.stderr.setEncoding("utf8");
      child.stdout.on("data", (chunk) => { stdout += chunk; });
      child.stderr.on("data", (chunk) => { stderr += chunk; });
      child.on("error", reject);
      child.on("close", (status) => resolve({ status, stdout, stderr }));
    });
    await new Promise((resolve) => deckServer.close(resolve));
    assert.equal(prodBin.status, 0, prodBin.stderr);
    const prodBinOutcome = JSON.parse(prodBin.stdout.trim().split("\n")[0]);
    assert.equal(prodBinOutcome.jobId, "job-prod-bin-1", "production run-one claimed the queued production job");
    assert.equal(prodBinOutcome.status, "completed");
    assert.equal(prodBinOutcome.sessionId, "session-prod-bin-1");
    assert.deepEqual(JSON.parse(readFileSync(join(cliWorkspace, "result.json"), "utf8")), {
      ok: true,
      actor: "owner-deck-1:job-prod-bin-1",
      grantRef: "grant-ref-deck-edit-1",
      // The single local HTTP endpoint carries header templates only: no
      // stdio env (hence no skill grant ref) and no credential material.
      skillGrantRef: null,
      skillUrl: deckUrl,
      skillDeckHeader: "${AGENT_DECK_ID}",
      workingDirectory: cliWorkspace,
    });
    const binCalls = readFileSync(fakeSystemdLog, "utf8").trim().split("\n").map((line) => JSON.parse(line));
    const binRunArgv = binCalls.find((argv) => argv.includes("--unit=agent-deck-worker-job-prod-bin-1.service"));
    assert.ok(binRunArgv, "double received the systemd-run argv");
    assert.ok(binRunArgv.includes("--wait") && binRunArgv.includes("--pipe"), `argv: ${binRunArgv.join(" ")}`);
    assert.ok(binRunArgv.includes(`WorkingDirectory=${cliWorkspace}`), `bin systemd argv must carry WorkingDirectory: ${binRunArgv.join(" ")}`);
    {
      const verify = createJobDispatcher({ path: dbFile });
      try {
        assert.equal((await verify.status({ principal: OWNER, jobId: "job-prod-bin-1" })).status, "completed");
      } finally {
        verify.close();
      }
    }
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("job with result.path completes by the worker result outcome, with failure.code/reason in status and terminal event", async () => {
  const root = tempRoot("result-outcome");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  const budget = createLinuxBudget();
  const fenced = (outcome, summary) =>
    "# Worker result\n\n```agent-result\n"
    + `${JSON.stringify({ schema: "agent-result/1", outcome, summary })}\n`
    + "```\n";
  const behaviours = {
    "job-result-blocked": { exitCode: 0, body: fenced("blocked", "needs the missing credential") },
    "job-result-missing": { exitCode: 0, body: null },
    "job-result-invalid": { exitCode: 0, body: "no agent-result block here\n" },
    "job-result-failed": { exitCode: 0, body: fenced("failed", "tests failed in parser") },
    "job-result-done": { exitCode: 0, body: fenced("done", "all done") },
    "job-result-partial": { exitCode: 0, body: fenced("partial", "core done, docs pending") },
    "job-result-nonzero": { exitCode: 3, body: fenced("done", "all done") },
    "job-no-result": { exitCode: 0, body: null },
  };
  const cli = async (plan) => {
    const behaviour = behaviours[plan.env.AGENT_RUNNER_JOB_ID];
    assert.ok(behaviour, `unexpected job ${plan.env.AGENT_RUNNER_JOB_ID}`);
    if (behaviour.body !== null) writeFileSync(join(plan.cwd, "worker-result.md"), behaviour.body);
    return {
      exitCode: behaviour.exitCode,
      lines: [`{"type":"system","subtype":"init","session_id":"session-result-1"}\n{"type":"result","subtype":"success","result":"Done.","session_id":"session-result-1"}\n`],
    };
  };
  const adapter = createLaunchAdapter("claude", { parentEnv: PARENT_ENV, spawnFn: cli });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, workspaces: [root], scratchRoot,
    });
    const runJob = async (id) => {
      const workspace = join(root, `ws-${id}`);
      mkdirSync(workspace, { recursive: true });
      const job = makeJob(id, `idem-${id}`, workspace);
      if (id !== "job-no-result") job.result = { path: "worker-result.md" };
      await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
      return worker.runNext();
    };

    const blocked = await runJob("job-result-blocked");
    assert.equal(blocked.status, "failed", "exit 0 with outcome blocked must not complete");
    assert.equal(blocked.failure?.code, "worker_blocked");
    assert.equal(blocked.failure?.reason, "needs the missing credential");
    assert.equal(blocked.reason, "needs the missing credential");
    const blockedStatus = await d.status({ principal: OWNER, jobId: "job-result-blocked" });
    assert.equal(blockedStatus.status, "failed");
    assert.equal(blockedStatus.failure?.code, "worker_blocked");
    assert.equal(blockedStatus.snapshot.failure?.code, "worker_blocked");
    assert.equal(blockedStatus.snapshot.failure?.reason, "needs the missing credential");
    const blockedEvents = await d.readEvents({ principal: OWNER, jobId: "job-result-blocked" });
    const blockedTerminal = blockedEvents.events.find((e) => e.kind === "terminal");
    assert.equal(blockedTerminal?.payload?.status, "failed");
    assert.equal(blockedTerminal?.payload?.failure?.code, "worker_blocked");
    assert.equal(blockedTerminal?.payload?.failure?.reason, "needs the missing credential");

    const missing = await runJob("job-result-missing");
    assert.equal(missing.status, "failed");
    assert.equal(missing.failure?.code, "result_missing");

    const invalid = await runJob("job-result-invalid");
    assert.equal(invalid.status, "failed");
    assert.equal(invalid.failure?.code, "result_invalid");

    const failedOutcome = await runJob("job-result-failed");
    assert.equal(failedOutcome.status, "failed");
    assert.equal(failedOutcome.failure?.code, "worker_failed");
    assert.equal(failedOutcome.failure?.reason, "tests failed in parser");

    const done = await runJob("job-result-done");
    assert.equal(done.status, "completed");
    assert.equal(done.failure ?? null, null);

    const partial = await runJob("job-result-partial");
    assert.equal(partial.status, "completed");

    const nonzero = await runJob("job-result-nonzero");
    assert.equal(nonzero.status, "failed");
    assert.equal(nonzero.failure?.code, "adapter_exit");

    const noResult = await runJob("job-no-result");
    assert.equal(noResult.status, "completed", "a job with no result completes on exit 0 as before");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// Readonly final-message result fixtures (NOT-1830): a readonly worker
// cannot write the declared result file (its tools have no Write), so
// the Runner itself must publish it from the final assistant message:
// extract the fenced agent-result block there, validate it through the
// usual result rules, and write the declared path. Each test below is
// independent so a failure in the valid-block cases cannot mask the
// absent/invalid cases.
function readonlyFinalLines(runtime, { earlier = null, final = null, resultOnlyBlock = null } = {}) {
  if (runtime === "codex") {
    const lines = [`${JSON.stringify({ type: "thread.started", thread_id: "thread-readonly-1" })}\n`];
    if (earlier !== null) {
      lines.push(`${JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: earlier } })}\n`);
    }
    if (final !== null) {
      lines.push(`${JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: final } })}\n`);
    }
    lines.push(`${JSON.stringify({ type: "turn.completed", usage: { input_tokens: 1, output_tokens: 2 } })}\n`);
    return lines.join("");
  }
  const sessionId = runtime === "cursor" ? "chat-readonly-1" : "session-readonly-1";
  const assistant = (text) => `${JSON.stringify({
    type: "assistant",
    message: { content: [{ type: "text", text }] },
    session_id: sessionId,
  })}\n`;
  const lines = [`${JSON.stringify({ type: "system", subtype: "init", session_id: sessionId })}\n`];
  if (earlier !== null) lines.push(assistant(earlier));
  if (final !== null) lines.push(assistant(final));
  lines.push(`${JSON.stringify({ type: "result", subtype: "success", result: resultOnlyBlock ?? final ?? "Done.", session_id: sessionId })}\n`);
  return lines.join("");
}

const readonlyFenced = (outcome, summary) =>
  "# Worker result\n\n```agent-result\n"
  + `${JSON.stringify({ schema: "agent-result/1", outcome, summary })}\n`
  + "```\n";
const READONLY_INVALID_FINAL = "# Worker result\n\n```agent-result\n{not-json\n```\n";

// Runs one readonly job per case (grouped by runtime, one dispatcher
// each) and asserts the per-case status, failure code and published
// file. Returns the captured launch plans and outbox stage calls.
async function runReadonlyFinalCases(cases, { withOutbox = false } = {}) {
  const root = tempRoot("readonly-final-result");
  const scratchRoot = join(root, "scratch");
  const plans = new Map();
  const staged = [];
  try {
    for (const runtime of [...new Set(cases.map((c) => c.runtime))]) {
      const byId = new Map(cases.filter((c) => c.runtime === runtime).map((c) => [c.id, c]));
      const cli = async (plan) => {
        const c = byId.get(plan.env.AGENT_RUNNER_JOB_ID);
        assert.ok(c, `unexpected job ${plan.env.AGENT_RUNNER_JOB_ID}`);
        plans.set(c.id, plan);
        assert.equal(plan.mode, "readonly", "readonly launch permissions are preserved");
        // The readonly worker itself must not (and cannot) write the
        // declared result file: only the Runner may create it. A
        // pre-existing file (c.preexisting) must still be byte-for-byte
        // untouched by the worker.
        if (c.preexisting !== undefined) {
          assert.equal(
            readFileSync(join(plan.cwd, "worker-result.md"), "utf8"), c.preexisting,
            `${runtime}/${c.id} worker left the pre-existing result file untouched`,
          );
        } else {
          assert.equal(existsSync(join(plan.cwd, "worker-result.md")), false);
        }
        return { exitCode: 0, lines: [readonlyFinalLines(runtime, c)] };
      };
      const { dispatcher: d } = harness();
      const intervals = intervalCapture();
      const adapter = createLaunchAdapter(runtime, { parentEnv: PARENT_ENV, spawnFn: cli });
      // Recording outbox double: staging reads the source bytes exactly
      // as a fenced outbox would, so a missing source fails staging.
      const outbox = withOutbox ? {
        async stage({ jobId, kind, sourcePath, mediaType, resultFileName }) {
          const bytes = readFileSync(sourcePath, "utf8");
          staged.push({ jobId, kind, sourcePath, mediaType, resultFileName, bytes });
          return { stagedRef: `outbox:${jobId}:${kind}`, mediaType, sizeBytes: Buffer.byteLength(bytes) };
        },
        async inspect() { return { status: "staged", artifacts: [] }; },
        async publish() { return { status: "published" }; },
      } : null;
      try {
        const { worker } = await setupWorker({
          dispatcher: d, intervals, adapter, workspaces: [root], scratchRoot, outbox,
        });
        for (const c of byId.values()) {
          const workspace = join(root, `ws-${c.id}`);
          mkdirSync(workspace, { recursive: true });
          if (c.preexisting !== undefined) {
            writeFileSync(join(workspace, "worker-result.md"), c.preexisting);
          }
          const job = makeJob(c.id, `idem-${c.id}`, workspace);
          job.clientId = runtime;
          job.mode = "readonly";
          delete job.resumeSessionId;
          job.result = { path: "worker-result.md" };
          await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), job });
          const outcome = await worker.runNext();
          const published = join(workspace, "worker-result.md");
          assert.equal(outcome.status, c.status, `${runtime}/${c.id} status (reason: ${outcome.reason ?? outcome.failure?.reason ?? "none"}; appendErrors: ${JSON.stringify(outcome.appendErrors)}; completionError: ${JSON.stringify(outcome.completionError)})`);
          if (c.status === "completed") {
            assert.equal(outcome.failure ?? null, null, `${runtime}/${c.id} has no failure`);
            assert.equal(
              readFileSync(published, "utf8"), c.final,
              `${runtime}/${c.id} published file matches the final assistant message block`,
            );
          } else {
            assert.equal(outcome.failure?.code, c.code, `${runtime}/${c.id} failure code`);
            if (c.expectReason !== undefined) {
              assert.equal(outcome.failure?.reason, c.expectReason, `${runtime}/${c.id} failure reason`);
              assert.equal(outcome.reason, c.expectReason, `${runtime}/${c.id} outcome reason`);
            }
            // Default failed expectation: nothing was published. A case
            // may instead expect exact file bytes at the declared path
            // (a Runner-written blocked result, or a pre-existing file
            // the Runner must leave untouched).
            const expectFile = c.expectFile !== undefined ? c.expectFile : null;
            if (expectFile === null) {
              assert.equal(existsSync(published), false, `${runtime}/${c.id} publishes nothing`);
            } else {
              assert.equal(
                readFileSync(published, "utf8"), expectFile,
                `${runtime}/${c.id} file at the declared path matches the expected bytes`,
              );
            }
          }
        }
      } finally {
        d.close();
      }
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
  return { plans, staged };
}

test("readonly result.path publishes the final assistant message block (Claude, Codex, Cursor)", async () => {
  const cases = ["claude", "codex", "cursor"].map((runtime) => ({
    id: `job-ro-done-${runtime}`,
    runtime,
    earlier: "Working.",
    final: readonlyFenced("done", "all done"),
    status: "completed",
    code: null,
  }));
  const { plans } = await runReadonlyFinalCases(cases);
  // Worker permissions stayed readonly for every adapter.
  for (const runtime of ["claude", "codex", "cursor"]) {
    const plan = plans.get(`job-ro-done-${runtime}`);
    assert.ok(plan, `${runtime} done plan captured`);
    if (runtime === "claude") {
      assert.ok(plan.argv.includes("dontAsk"), "claude readonly permission mode preserved");
      assert.ok(!plan.argv.includes("acceptEdits"), "claude readonly never gains edit permissions");
    } else if (runtime === "codex") {
      assert.ok(plan.argv.includes("read-only"), "codex readonly sandbox preserved");
    } else {
      const modeAt = plan.argv.indexOf("--mode");
      assert.equal(plan.argv[modeAt + 1], "plan", "cursor readonly plan mode preserved");
    }
  }
});

test("readonly result.path absent or invalid final block never publishes (Claude, Codex, Cursor)", async () => {
  // Absent in the final message is result_missing even when an earlier
  // message carried a block; a present-but-invalid block is
  // result_invalid. Neither writes nor publishes anything.
  const cases = ["claude", "codex", "cursor"].flatMap((runtime) => [
    {
      id: `job-ro-absent-${runtime}`,
      runtime,
      earlier: readonlyFenced("done", "earlier done"),
      final: "All done, no block here.",
      status: "failed",
      code: "result_missing",
    },
    {
      id: `job-ro-invalid-${runtime}`,
      runtime,
      earlier: "Working.",
      final: READONLY_INVALID_FINAL,
      status: "failed",
      code: "result_invalid",
    },
  ]);
  await runReadonlyFinalCases(cases);
});

test("readonly result.path requires an assistant message: a result-event block alone is result_missing", async () => {
  // The final-assistant-message rule is strict: a result event carrying
  // a valid block does not count when no assistant message exists.
  const cases = ["claude", "codex", "cursor"].map((runtime) => ({
    id: `job-ro-resultonly-${runtime}`,
    runtime,
    earlier: null,
    final: null,
    resultOnlyBlock: readonlyFenced("done", "result event only"),
    status: "failed",
    code: "result_missing",
  }));
  await runReadonlyFinalCases(cases);
});

test("readonly result.path stages the Runner-written declared path through the outbox on success", async () => {
  // The Runner writes `result.path` (worker-result.md), which differs
  // from the worker's configured staging name (result.json by
  // default): staging must stage the Runner-written declared path, or
  // a valid readonly completion fails staging instead of completing
  // and publishing.
  const final = readonlyFenced("done", "staged done");
  const cases = ["claude", "codex", "cursor"].map((runtime) => ({
    id: `job-ro-staged-${runtime}`,
    runtime,
    earlier: "Working.",
    final,
    status: "completed",
    code: null,
  }));
  const { staged } = await runReadonlyFinalCases(cases, { withOutbox: true });
  for (const runtime of ["claude", "codex", "cursor"]) {
    const resultStages = staged.filter((s) => s.jobId === `job-ro-staged-${runtime}` && s.kind === "result");
    assert.equal(resultStages.length, 1, `${runtime} staged exactly one result`);
    assert.ok(
      resultStages[0].sourcePath.endsWith(join(`ws-job-ro-staged-${runtime}`, "worker-result.md")),
      `${runtime} staged the Runner-written declared path, got ${resultStages[0].sourcePath}`,
    );
    assert.equal(resultStages[0].resultFileName, "worker-result.md", `${runtime} staged under the declared result.path name`);
    assert.equal(resultStages[0].bytes, final, `${runtime} staged bytes match the final assistant message`);
  }
});
test("readonly result.path blocked final block fails worker_blocked and returns the result (Claude, Codex, Cursor)", async () => {
  // The completion table is unchanged for readonly jobs: a valid final
  // block with outcome blocked is a worker_blocked failure carrying the
  // block summary as its reason, and the Runner-written result file is
  // staged/returned exactly like an edit-mode blocked result.
  const final = readonlyFenced("blocked", "needs the missing credential");
  const cases = ["claude", "codex", "cursor"].map((runtime) => ({
    id: `job-ro-blocked-${runtime}`,
    runtime,
    earlier: "Working.",
    final,
    status: "failed",
    code: "worker_blocked",
    expectReason: "needs the missing credential",
    expectFile: final,
  }));
  const { staged } = await runReadonlyFinalCases(cases, { withOutbox: true });
  for (const runtime of ["claude", "codex", "cursor"]) {
    const resultStages = staged.filter((s) => s.jobId === `job-ro-blocked-${runtime}` && s.kind === "result");
    assert.equal(resultStages.length, 1, `${runtime} blocked result staged exactly once for return`);
    assert.equal(resultStages[0].resultFileName, "worker-result.md", `${runtime} blocked result staged under the declared result.path name`);
    assert.equal(resultStages[0].bytes, final, `${runtime} blocked staged bytes match the final assistant message`);
  }
});

test("readonly result.path absent or invalid final block preserves a pre-existing file and skips result staging (Claude, Codex, Cursor)", async () => {
  // Regression: an absent/invalid readonly final block must leave a
  // file already at result.path untouched AND must not stage it — the
  // failed-job staging path targets result.path, so deleting the file
  // was never the only thing keeping it from publishing.
  const preexisting = "pre-existing sentinel bytes\n";
  const cases = ["claude", "codex", "cursor"].flatMap((runtime) => [
    {
      id: `job-ro-absent-pre-${runtime}`,
      runtime,
      earlier: readonlyFenced("done", "earlier done"),
      final: "All done, no block here.",
      status: "failed",
      code: "result_missing",
      preexisting,
      expectFile: preexisting,
    },
    {
      id: `job-ro-invalid-pre-${runtime}`,
      runtime,
      earlier: "Working.",
      final: READONLY_INVALID_FINAL,
      status: "failed",
      code: "result_invalid",
      preexisting,
      expectFile: preexisting,
    },
  ]);
  const { staged } = await runReadonlyFinalCases(cases, { withOutbox: true });
  for (const c of cases) {
    const resultStages = staged.filter((s) => s.jobId === c.id && s.kind === "result");
    assert.equal(resultStages.length, 0, `${c.runtime}/${c.id} stages no result for the ${c.code} readonly outcome`);
  }
});

test("failed adapter keeps a capped, redacted stdout/stderr tail in the job failure status", async () => {
  // Fixture: a stub adapter binary that floods stderr past the tail cap,
  // echoes secret values from its (credential-bearing) environment, writes
  // the known failure line, and exits 1. The job status must carry the
  // structured failure with the boom line and exit code, the secrets
  // replaced by [redacted], and at most the capped tail.
  const root = tempRoot("adapter-failure");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  mkdirSync(workspace, { recursive: true });
  const SECRET = "test-provider-secret-value-0123456789";
  const stubBin = join(root, "stub-adapter.mjs");
  writeFileSync(stubBin, [
    `#!${process.execPath}`,
    'import { writeSync } from "node:fs";',
    "for (let i = 0; i < 300; i += 1) {",
    '  writeSync(2, `flood-${i}-${"x".repeat(280)}\\n`);',
    "}",
    'writeSync(2, `leaks provider ${process.env.ANTHROPIC_API_KEY ?? ""}\\n`);',
    'for (let i = 0; i < 250; i += 1) { writeSync(2, "\\u20ac".repeat(300) + "\\n"); }',
    'writeSync(2, `leaks grant ${process.env.AGENT_RUN_GRANT_REF ?? ""}\\n`);',
    'writeSync(2, `leaks run-token ${process.env.AGENT_DECK_RUN_TOKEN ?? ""}\\n`);',
    'writeSync(2, "Authorization: Bearer abcdefghij0123456789\\n");',
    'writeSync(2, "Authorization: Basic c2VjcmV0dmFsdWUxMjM0NTY=\\n");',
    'writeSync(2, "token=supersecretvalue123456\\n");',
    'writeSync(2, "ghp_abcdefghij0123456789\\n");',
    'writeSync(2, "stub-adapter: boom\\n");',
    'writeSync(1, "stdout-before-failure\\n");',
    "process.exit(1);",
    "",
  ].join("\n"));
  chmodSync(stubBin, 0o755);

  // A file-backed dispatcher (shared with the HTTP service below so the
  // real CLI binary can read this job back) and a leader owner, so the
  // CLI's grant-registry authentication applies to the same owner. The
  // run token is deliberately three characters: launch-spec validation
  // accepts any non-empty token, so it must still be scrubbed.
  const dbFile = join(root, "dispatcher.db");
  const LEADER = { ownerId: "leader:personal" };
  const { dispatcher: d } = harness({ path: dbFile });
  const intervals = intervalCapture();
  const launch = createLaunchAdapter("claude", {
    parentEnv: { ...PARENT_ENV, ANTHROPIC_API_KEY: SECRET },
  });
  const adapter = {
    runtime: "claude",
    buildLaunch: (spec) => launch.buildLaunch({ ...spec, binary: stubBin }),
    run: (spec, options) => launch.run({ ...spec, binary: stubBin }, options),
  };
  try {
    const { worker, pull } = await setupWorker({
      dispatcher: d, intervals, adapter, workspaces: [root], scratchRoot, runToken: "z9q",
    });
    const job = makeJob("job-fail-stub-1", "idem-fail-stub-1", workspace);
    await d.submit({ principal: LEADER, job });
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "failed");
    assert.equal(outcome.exitCode, 1);
    assert.match(outcome.reason, /adapter exited 1/);
    assert.match(outcome.reason, /stub-adapter: boom/, "readable reason carries the stderr line");
    assert.equal(outcome.failure?.exitCode, 1);
    assert.equal(outcome.failure?.signal ?? null, null);
    assert.match(outcome.failure?.stderrTail ?? "", /stub-adapter: boom/);
    assert.match(outcome.failure?.stdoutTail ?? "", /stdout-before-failure/);
    const failureJson = JSON.stringify(outcome.failure);
    assert.ok(!failureJson.includes(SECRET), "provider secret from the child env is redacted");
    assert.ok(!failureJson.includes("grant-ref-deck-edit-1"), "grant reference is redacted");
    assert.ok(!failureJson.includes("abcdefghij0123456789"), "bearer value is redacted");
    assert.ok(!failureJson.includes("c2VjcmV0dmFsdWUxMjM0NTY="), "basic authorization credential is redacted");
    assert.ok(!failureJson.includes("z9q"), "three-character run token is redacted");
    assert.ok(!failureJson.includes("supersecretvalue123456"), "token= value is redacted");
    assert.ok(!failureJson.includes("ghp_abcdefghij0123456789"), "ghp_ token shape is redacted");
    assert.ok(failureJson.includes("[redacted]"), "secrets are replaced by [redacted]");
    assert.ok(
      Buffer.byteLength(outcome.failure.stderrTail, "utf8") <= 64 * 1024,
      "stderr tail is capped at 64 KiB",
    );
    assert.ok(
      outcome.failure.stderrTail.split("\n").length <= 200,
      "stderr tail is capped at 200 lines",
    );
    assert.ok(!outcome.failure.stderrTail.includes("flood-0-"), "tail keeps only the last lines");
    assert.ok(!outcome.failure.stderrTail.includes("�"), "multibyte byte cut invents no replacement character");

    // Folded helper cases (same fixture test; no extra suite): known
    // secret values of ANY length are redacted, every Authorization
    // scheme's credential is redacted, and the retained tail never
    // exceeds the byte cap even when the cut lands mid-character.
    assert.equal(scrubFailureSecrets("leak z9q and abc done", ["z9q", "abc"]), "leak [redacted] and [redacted] done");
    assert.equal(scrubFailureSecrets("xy x xy", ["xy"]), "[redacted] x [redacted]");
    assert.equal(buildFailure({ exitCode: 1, stderrTail: "run-token z9q failed" }, ["z9q"]).stderrTail, "run-token [redacted] failed");
    for (const [raw, label] of [
      ["Authorization: Basic c2VjcmV0dmFsdWUxMjM0NTY=", "basic"],
      ["Authorization: Bearer abcdefghij0123456789", "bearer"],
      ["Authorization: Token abcdef123456", "token scheme"],
      ["authorization: basic dXNlcjpwYXNzd29yZA==", "lowercase"],
      ["Authorization: abcdef123456", "schemeless"],
      ['Authorization: "Basic abc123456"', "quoted"],
    ]) {
      assert.equal(scrubFailureSecrets(raw), "Authorization: [redacted]", label);
    }
    const digest = scrubFailureSecrets('Authorization: Digest username="alice", response="deadbeefcafe123456"');
    assert.ok(!digest.includes("alice") && !digest.includes("deadbeefcafe123456"), `digest params leaked: ${digest}`);
    for (const [label, text, tailChar] of [
      ["euro signs", "€".repeat(30_000), "€"],
      ["two-byte letters", "é".repeat(40_000), "é"],
      ["four-byte emoji", "😀".repeat(20_000), "😀"],
      ["mixed widths", "a€é😀".repeat(20_000), "😀"],
      ["ascii flood", "x".repeat(70_000), "x"],
    ]) {
      const tail = capFailureTail(text);
      assert.ok(Buffer.byteLength(tail, "utf8") <= FAILURE_TAIL_MAX_BYTES, `${label} over cap`);
      assert.ok(!tail.includes("�"), `${label}: replacement character`);
      assert.ok(tail.endsWith(tailChar), `${label}: keeps last characters`);
    }

    // Status API: the durable job record and its snapshot carry the failure.
    const status = await d.status({ principal: LEADER, jobId: "job-fail-stub-1" });
    assert.equal(status.status, "failed");
    assert.equal(status.snapshot.failure?.exitCode, 1);
    assert.equal(status.failure?.exitCode, 1);
    const statusJson = JSON.stringify(status);
    assert.ok(statusJson.includes("stub-adapter: boom"), "status API carries the stderr line");
    assert.ok(statusJson.includes("[redacted]"), "status API carries the redaction marker");
    assert.ok(!statusJson.includes(SECRET), "status API never carries the secret");
    assert.ok(!statusJson.includes("grant-ref-deck-edit-1"), "status API never carries the grant reference");

    // The terminal event records the same structured failure. Event reads
    // return one bounded page at a time (NOT-1843), so drain by cursor —
    // this job's stderr flood produced more events than one page holds.
    const replayEvents = [];
    let replayCursor;
    for (;;) {
      const page = await d.readEvents({ principal: LEADER, jobId: "job-fail-stub-1", cursor: replayCursor });
      replayEvents.push(...page.events);
      replayCursor = page.cursor;
      if (page.events.length === 0) break;
    }
    const terminal = replayEvents.find((e) => e.kind === "terminal");
    assert.equal(terminal?.payload?.status, "failed");
    assert.equal(terminal?.payload?.exitCode, 1);
    assert.equal(terminal?.payload?.failure?.exitCode, 1);
    assert.match(terminal?.payload?.failure?.stderrTail ?? "", /stub-adapter: boom/);
    assert.ok(!JSON.stringify(replayEvents).includes(SECRET), "log events never carry the secret");

    // The typed client behind `agent-runner status` passes the failure
    // through its snapshot mapping unchanged.
    const snapshot = status.snapshot;
    let client;
    client = createSubmitClient({
      ownerId: "owner-deck-1",
      grantId: "grant-deck-edit-1",
      authReference: "test-ref-never-echoed",
      send({ id }) {
        client.client.handleMessage({ payload: { replyTo: id, status: snapshot } });
      },
    });
    try {
      const viaClient = await client.status("job-fail-stub-1");
      assert.equal(viaClient.failure?.exitCode, 1);
      assert.match(viaClient.failure?.stderrTail ?? "", /stub-adapter: boom/);
      assert.ok(!JSON.stringify(viaClient).includes(SECRET));
    } finally {
      client.close?.();
    }

    // CLI status output: the real `agent-runner status` binary, over the
    // HTTP transport to a dispatcher service sharing this job's database
    // file, prints the structured failure (exit code and stderr tail).
    const service = await startDispatcherService({
      bind: "127.0.0.1:0",
      stateDir: join(root, "state"),
      dbPath: dbFile,
      log: () => {},
    });
    try {
      const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [job.deckId] });
      const cliEnv = {
        ...process.env,
        NODE_NO_WARNINGS: "1",
        AGENT_RUNNER_DISPATCHER: `127.0.0.1:${service.address.port}`,
        AGENT_RUNNER_OWNER_ID: "leader:personal",
        AGENT_RUNNER_GRANT_ID: issued.grantId,
        AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
      };
      delete cliEnv.AGENT_RUNNER_TRANSPORT;
      delete cliEnv.AGENT_RUNNER_LEADERS;
      // Async spawn: the dispatcher service lives in this process, so a
      // synchronous spawn would starve its event loop and deadlock.
      const cli = await new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [BIN, "status", "job-fail-stub-1"], {
          env: cliEnv,
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          reject(new Error(`timeout waiting for agent-runner status\n${stderr}`));
        }, 20_000);
        child.stdout.on("data", (d) => { stdout += d; });
        child.stderr.on("data", (d) => { stderr += d; });
        child.on("error", (error) => { clearTimeout(timer); reject(error); });
        child.on("close", (status) => { clearTimeout(timer); resolve({ status, stdout, stderr }); });
      });
      assert.equal(cli.status, 0, cli.stderr);
      const cliStatus = JSON.parse(cli.stdout.trim().split("\n").at(-1));
      assert.equal(cliStatus.failure?.exitCode, 1, "CLI status carries the exit code");
      assert.match(cliStatus.failure?.stderrTail ?? "", /stub-adapter: boom/, "CLI status carries the stderr tail");
      assert.ok(!JSON.stringify(cliStatus.failure).includes("c2VjcmV0dmFsdWUxMjM0NTY="), "CLI status redacts the basic credential");
      assert.ok(!JSON.stringify(cliStatus.failure).includes("z9q"), "CLI status redacts the short run token");
      assert.ok(!cli.stdout.includes(SECRET), "CLI status never carries the provider secret");
      assert.ok(cli.stdout.includes("[redacted]"), "CLI status carries the redaction marker");
    } finally {
      await service.close();
    }

    // Signal-killed adapter (same fixture test): production contained
    // child runners must propagate the close signal, not collapse a
    // null code to a bare exit 1. Direct probes of both runners, then
    // contained-launcher propagation, then a full worker run whose
    // persisted failure carries the killing signal.
    const killSelf = "process.kill(process.pid, 'SIGTERM'); setTimeout(() => {}, 5000);";
    const linuxRunnerResult = await createSpawnRunner()([process.execPath, "-e", killSelf]);
    assert.equal(linuxRunnerResult.code, 1);
    assert.equal(linuxRunnerResult.signal, "SIGTERM", "Linux spawn runner propagates closeSignal");
    const darwinChild = createDarwinSpawnChild()([process.execPath, "-e", killSelf]);
    const darwinResult = await darwinChild.done;
    assert.equal(darwinResult.exitCode, 1);
    assert.equal(darwinResult.signal, "SIGTERM", "Darwin spawn child propagates closeSignal");

    // Linux contained launcher over the real spawn runner, through a
    // systemd-run --wait wrapper shim: the shim spawns the payload as
    // its child (like systemd-run spawns the unit's main process) and,
    // when the payload dies by signal, exits itself with a NUMERIC
    // status (128 + signal number) and no close signal of its own —
    // exactly what production sees from `systemd-run --wait`, whose
    // close signal describes the systemd-run client, not the adapter.
    // The shim records the payload's ExecMainCode/ExecMainStatus the
    // way systemd would (signal / signal number) and the systemctl
    // double serves them, so the launcher must recover the adapter
    // signal by querying the unit, not from the wrapper's close.
    const realSpawnRunner = createSpawnRunner();
    const linuxStatusFile = join(root, "linux-execmain-status.txt");
    const systemdRunShim = join(root, "systemd-run-shim.mjs");
    writeFileSync(systemdRunShim, [
      `#!${process.execPath}`,
      'import { spawn } from "node:child_process";',
      'import { writeFileSync } from "node:fs";',
      'import { constants } from "node:os";',
      "const [statusFile, ...cmd] = process.argv.slice(2);",
      "const child = spawn(cmd[0], cmd.slice(1), { stdio: 'inherit' });",
      "child.on('close', (code, signal) => {",
      "  if (signal) {",
      "    writeFileSync(statusFile, `signal\\n${constants.signals[signal]}\\n`);",
      "    process.exit(128 + (constants.signals[signal] ?? 1));",
      "  }",
      "  writeFileSync(statusFile, `exited\\n${code ?? 1}\\n`);",
      "  process.exit(code ?? 1);",
      "});",
      "",
    ].join("\n"));
    const linuxBudget = createLinuxBudget();
    const linuxLauncher = createLinuxUnitLauncher({
      budget: linuxBudget,
      runner: async (argv, callbacks) => {
        if (argv[0] === "systemctl" && argv.includes("show") && argv.some((a) => a.includes("ExecMain"))) {
          let code = "exited";
          let status = "1";
          try {
            const [recordedCode, recordedStatus] = readFileSync(linuxStatusFile, "utf8").trim().split("\n");
            if (recordedCode && recordedStatus) { code = recordedCode; status = recordedStatus; }
          } catch { /* no recorded main-process status yet */ }
          return { code: 0, stdout: `ExecMainCode=${code}\nExecMainStatus=${status}\n`, stderr: "" };
        }
        if (argv[0] === "systemctl" && argv.includes("show")) {
          return { code: 0, stdout: "LoadState=loaded\nCPUWeight=10\nMemoryMax=4G\n", stderr: "" };
        }
        if (argv[0] === "systemd-run") {
          return realSpawnRunner(
            [process.execPath, systemdRunShim, linuxStatusFile, ...argv.slice(argv.indexOf("--") + 1)],
            callbacks,
          );
        }
        if (argv[0] === "systemctl" && argv.includes("stop")) return { code: 0, stdout: "", stderr: "" };
        return { code: 1, stdout: "", stderr: `unexpected argv: ${argv.join(" ")}` };
      },
    });
    const linuxHandle = await linuxLauncher.launch({
      jobId: "job-fail-signal-linux", weight: "light", wait: true,
      command: [process.execPath, "-e", killSelf],
    });
    const linuxDone = await linuxHandle.done;
    assert.notEqual(linuxDone.exitCode, 0, "wrapper numeric exit status is nonzero");
    assert.equal(linuxDone.signal, "SIGTERM", "LinuxUnitLauncher recovers the adapter signal through the systemd-run wrapper");
    await linuxHandle.stop();

    // Darwin contained launcher over the real spawn child (fake
    // keep-awake so no caffeinate/timers are needed).
    const darwinBudget = createDarwinBudget({ totalUnits: 4, pressureSampler: () => ({ freePercent: 60 }) });
    const darwinLauncher = createDarwinLauncher({
      budget: darwinBudget,
      keepAwake: { acquire: () => ({ release() {} }) },
    });
    const darwinHandle = await darwinLauncher.launch({
      jobId: "job-fail-signal-darwin", weight: "light", wait: true,
      command: [process.execPath, "-e", killSelf],
    });
    const darwinDone = await darwinHandle.done;
    assert.equal(darwinDone.exitCode, 1);
    assert.equal(darwinDone.signal, "SIGTERM", "DarwinLauncher done carries the signal");
    await darwinHandle.stop();

    // Full worker, contained through the Darwin launcher + real spawn
    // child: a stub adapter that writes its line then kills itself
    // with SIGTERM. The persisted failure must name the signal.
    const signalStubBin = join(root, "stub-adapter-signal.mjs");
    writeFileSync(signalStubBin, [
      `#!${process.execPath}`,
      'import { writeSync } from "node:fs";',
      'writeSync(2, "stub-adapter: signalled-boom\\n");',
      "process.kill(process.pid, 'SIGTERM');",
      "setTimeout(() => {}, 5000);",
      "",
    ].join("\n"));
    chmodSync(signalStubBin, 0o755);
    const signalLaunch = createLaunchAdapter("claude", { parentEnv: PARENT_ENV });
    const signalAdapter = {
      runtime: "claude",
      buildLaunch: (spec) => signalLaunch.buildLaunch({ ...spec, binary: signalStubBin }),
      run: (spec, options) => signalLaunch.run({ ...spec, binary: signalStubBin }, options),
    };
    const signalBudget = createDarwinBudget({ totalUnits: 4, pressureSampler: () => ({ freePercent: 60 }) });
    const signalLauncher = createDarwinLauncher({
      budget: signalBudget,
      keepAwake: { acquire: () => ({ release() {} }) },
    });
    const signalWorker = createLocalWorker({
      pullNode: pull,
      adapter: signalAdapter,
      dispatcher: d,
      budget: signalBudget,
      launcher: signalLauncher,
      workspaces: [root],
      scratchRoot,
      deck: { url: "https://deck.example.test", runToken: "z9q" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });
    const signalJob = makeJob("job-fail-signal-1", "idem-fail-signal-1", workspace);
    await d.submit({ principal: LEADER, job: signalJob });
    const signalOutcome = await signalWorker.runNext();
    assert.equal(signalOutcome.status, "failed");
    assert.equal(signalOutcome.failure?.signal, "SIGTERM", "persisted failure carries the killing signal");
    assert.match(signalOutcome.reason ?? "", /signal SIGTERM/, "reason names the signal");
    assert.match(signalOutcome.failure?.stderrTail ?? "", /stub-adapter: signalled-boom/);
    const signalStatus = await d.status({ principal: LEADER, jobId: "job-fail-signal-1" });
    assert.equal(signalStatus.failure?.signal, "SIGTERM", "status API carries the killing signal");
    assert.equal(signalStatus.snapshot.failure?.signal, "SIGTERM");

    // Cap-boundary secret (same fixture test): a 112-byte credential
    // echoed to stderr with padding after it, sized so the 64 KiB raw
    // byte cut lands INSIDE the credential. Pre-redaction capping would
    // keep only the credential's suffix, which exact-value scrubbing
    // can no longer recognize; the stored tail must carry [redacted]
    // and no credential suffix fragment.
    const BOUNDARY_SECRET = "SENSITIVEVALUE".repeat(8); // 112 bytes
    assert.equal(Buffer.byteLength(BOUNDARY_SECRET, "utf8"), 112);
    const boundaryStubBin = join(root, "stub-adapter-boundary.mjs");
    writeFileSync(boundaryStubBin, [
      `#!${process.execPath}`,
      'import { writeSync } from "node:fs";',
      'writeSync(2, "x".repeat(2000));',
      'writeSync(2, process.env.ANTHROPIC_API_KEY ?? "");',
      // 65,490 bytes after the credential: the last-64-KiB cut lands
      // 46 bytes before the credential ends (66 bytes into it), and
      // with no newline in the stream the partial-line drop cannot
      // hide the suffix.
      'writeSync(2, "y".repeat(65490));',
      "process.exit(1);",
      "",
    ].join("\n"));
    chmodSync(boundaryStubBin, 0o755);
    const boundaryLaunch = createLaunchAdapter("claude", {
      parentEnv: { ...PARENT_ENV, ANTHROPIC_API_KEY: BOUNDARY_SECRET },
    });
    const boundaryResult = await boundaryLaunch.run({
      prompt: "boundary fixture",
      mode: "edit",
      sandbox: "workspace-write",
      workspaceRoot: root,
      scratchDir: root,
      binary: boundaryStubBin,
      deck: { url: "https://deck.example.test", deckId: "deck-boundary-1", runToken: "boundary-run-token" },
      grantRef: "grant-ref-boundary-1",
    });
    assert.equal(boundaryResult.exitCode, 1);
    const boundaryTail = boundaryResult.failure?.stderrTail ?? "";
    assert.ok(Buffer.byteLength(boundaryTail, "utf8") <= 64 * 1024, "boundary tail stays capped");
    assert.ok(!boundaryTail.includes(BOUNDARY_SECRET), "boundary credential is not stored in clear");
    assert.ok(
      !boundaryTail.includes(BOUNDARY_SECRET.slice(66)),
      "credential suffix past the raw byte cut is not stored",
    );
    assert.ok(boundaryTail.includes("[redacted]"), "boundary credential is replaced by [redacted]");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("a Linux claim never waits or fails for local room: it runs on the first claim even with many jobs running", async () => {
  // 2026-12-22 production shape: the node refused or queued claims for a
  // 4-unit budget and a 2 GiB slice-headroom floor while model runs are
  // cloud-side. The Linux budget now has no unit, CPU or memory gate.
  const root = tempRoot("no-local-throttle");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const order = [];
  const budget = createLinuxBudget();
  // Far more running work than the old 4-unit budget allowed.
  for (let i = 0; i < 6; i += 1) budget.reserve({ jobId: `job-busy-${i}`, weight: "heavy" });
  const plans = [];
  const cli = fakeCli({ onPlan: (plan) => plans.push(plan) });
  const launcher = fakeLauncher(budget, order, cli);
  const adapter = createLaunchAdapter("claude", {
    parentEnv: PARENT_ENV,
    spawnFn: cli,
  });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [root], scratchRoot,
    });
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-unthrottled-1", "idem-unthrottled-1", workspace) });
    tick(1_000);
    const done = await worker.runNext();
    assert.equal(done.status, "completed", "no local room gate: the job runs at once");
    assert.equal(plans.length, 1, "adapter executed exactly once");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-unthrottled-1" })).status, "completed");
    assert.equal(budget.runningJobIds().length, 6);
  } finally {
    for (let i = 0; i < 6; i += 1) budget.release(`job-busy-${i}`);
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// Each runtime gets its own test so a failure on one CLI never masks
// another (red-first evidence per runtime, not a loop that stops early).
async function runEffortJob(runtime, assertArgv) {
  const root = tempRoot(`effort-${runtime}`);
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  const budget = createLinuxBudget();
  const plans = [];
  const cli = fakeCli({ onPlan: (plan) => plans.push(plan) });
  const launcher = fakeLauncher(budget, [], cli);
  const adapter = createLaunchAdapter(runtime, { parentEnv: PARENT_ENV, spawnFn: cli });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [root], scratchRoot, skillServers: [],
    });
    const job = makeJob(`job-effort-${runtime}`, `idem-effort-${runtime}`, workspace);
    job.clientId = runtime;
    job.effort = "high";
    delete job.resumeSessionId;
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
    const outcome = await worker.runNext();
    assert.equal(outcome.status, "completed", `${runtime} outcome: ${outcome.reason ?? ""}`);
    assert.equal(plans.length, 1, `${runtime} launched exactly once`);
    assertArgv(plans[0].argv);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
}

test("node submits {clientId: codex, effort: high} and argv contains -c model_reasoning_effort=\"high\"", async () => {
  await runEffortJob("codex", (argv) => {
    assert.ok(argv.includes('model_reasoning_effort="high"'), `codex argv: ${argv.join(" ")}`);
    const i = argv.indexOf("-c");
    assert.ok(i >= 0 && argv[i + 1] === 'model_reasoning_effort="high"', `codex argv: ${argv.join(" ")}`);
  });
});

test("node runs a codex job with resumeSessionId (the node always passes a scratchDir) instead of run_setup_failed", async () => {
  // The node hands every launch its run dir as scratchDir. codex exec resume
  // has no --add-dir, so the adapter used to refuse the pair and every codex
  // resume failed at setup. The scratch dir still reaches the run as TMPDIR,
  // which Codex's workspace-write sandbox keeps writable.
  const root = tempRoot("resume-codex");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  const budget = createLinuxBudget();
  const plans = [];
  const cli = fakeCli({ onPlan: (plan) => plans.push(plan) });
  const launcher = fakeLauncher(budget, [], cli);
  const adapter = createLaunchAdapter("codex", { parentEnv: PARENT_ENV, spawnFn: cli });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, budget, launcher,
      workspaces: [root], scratchRoot, skillServers: [],
    });
    const job = makeJob("job-resume-codex", "idem-resume-codex", workspace);
    job.clientId = "codex";
    job.mode = "edit";
    job.resumeSessionId = "thread-codex-resume-1";
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
    const outcome = await worker.runNext();
    assert.notEqual(outcome.failure?.code, "run_setup_failed", `codex resume: ${outcome.reason ?? ""}`);
    assert.equal(outcome.status, "completed", `codex resume: ${outcome.reason ?? ""}`);
    assert.equal(plans.length, 1);
    const argv = plans[0].argv;
    assert.deepEqual(argv.slice(0, 3), ["codex", "exec", "resume"]);
    assert.deepEqual(argv.slice(-2), ["thread-codex-resume-1", "-"]);
    assert.ok(!argv.includes("--add-dir"), `codex resume argv: ${argv.join(" ")}`);
    assert.ok(plans[0].env.TMPDIR?.startsWith(scratchRoot), `TMPDIR: ${plans[0].env.TMPDIR}`);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("node submits {clientId: claude, effort: high} and argv contains --effort high", async () => {
  await runEffortJob("claude", (argv) => {
    const i = argv.indexOf("--effort");
    assert.ok(i >= 0 && argv[i + 1] === "high", `claude argv: ${argv.join(" ")}`);
  });
});

test("node submits {clientId: muse, effort: high} and argv contains --reasoning-effort high", async () => {
  await runEffortJob("muse", (argv) => {
    const i = argv.indexOf("--reasoning-effort");
    assert.ok(i >= 0 && argv[i + 1] === "high", `muse argv: ${argv.join(" ")}`);
  });
});

test("cursor effort is refused at submit with a named error", async () => {
  // Cursor has no effort flag: refused at submit with a named validation
  // error, never queued and then silently dropped at launch.
  const root = tempRoot("effort-cursor");
  const { dispatcher: d } = harness();
  try {
    const job = makeJob("job-effort-cursor", "idem-effort-cursor", join(root, "ws"));
    job.clientId = "cursor";
    job.effort = "high";
    await assert.rejects(
      d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job }),
      (error) => error?.code === "invalid_job"
        && /effort/.test(error.message)
        && /cursor/.test(error.message)
        && /no effort flag|unsupported/.test(error.message),
    );
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("aliased clientId with effort is refused at submit (runtime cannot be determined)", async () => {
  // Regression (NOT-1379 round 2): a non-runtime clientId such as
  // "client-deck-1" must not bypass submit-time validation. The node
  // maps it to its defaultRuntime (possibly Cursor), so admission
  // refuses the effort instead of letting it fail after claim.
  const root = tempRoot("effort-aliased");
  const { dispatcher: d } = harness();
  try {
    const job = makeJob("job-effort-aliased", "idem-effort-aliased", join(root, "ws"));
    job.clientId = "client-deck-1";
    job.effort = "high";
    await assert.rejects(
      d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job }),
      (error) => error?.code === "invalid_job"
        && /clientId must be one of/.test(error.message),
    );
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// -- input-file delivery into the checkout (NOT-1457) ------------------------

const INPUT_REPO = "not-so-fat/agent-runner";
const INPUT_SHA = "a".repeat(40);
const INPUT_TOKEN = "ghs_input_job_token";
const sha256Of = (buf) => createHash("sha256").update(buf).digest("hex");

async function stageInputBytes(d, buf, path) {
  const sha256 = sha256Of(buf);
  for (let offset = 0; offset < buf.length; offset += 4194304) {
    // eslint-disable-next-line no-await-in-loop
    await d.stageInputFile({
      principal: OWNER, sha256, sizeBytes: buf.length, offset,
      dataBase64: buf.subarray(offset, offset + 4194304).toString("base64"),
    });
  }
  return { path, sha256, sizeBytes: buf.length };
}

function repoInputJob(id, inputFiles) {
  const job = makeJob(id, `idem-${id}`, join(tmpdir(), `agent-runner-input-${id}`));
  delete job.resumeSessionId;
  job.workspace = { repository: INPUT_REPO, ref: "main", sha: INPUT_SHA };
  if (inputFiles !== undefined) job.inputFiles = inputFiles;
  return job;
}

function fakeInputPreparer(scratchRoot) {
  const fake = createFakeGit({
    refs: { [INPUT_REPO]: { main: INPUT_SHA } },
    credentials: { [INPUT_TOKEN]: { repository: INPUT_REPO, branches: ["main"], canPush: true } },
  });
  const preparer = createWorkspacePreparer({
    scratchRoot,
    now: () => NOW,
    runGit: fake.runGit,
    credentialProvider: async (request) => ({
      token: INPUT_TOKEN, repository: request.repository, ref: request.ref,
      sha: request.sha ?? INPUT_SHA, canPush: true, expiresAt: NOW + 3_600_000,
    }),
  });
  return { fake, preparer };
}

function capturingAdapter(onRun, events = []) {
  const state = { runs: 0, spec: null };
  const adapter = {
    runtime: "claude",
    buildLaunch() {},
    async run(spec, helpers) {
      state.runs += 1;
      state.spec = spec;
      await onRun?.(spec, state, helpers);
      return { exitCode: 0, events };
    },
  };
  return { adapter, state };
}

function walkFiles(dir, prefix = "") {
  const out = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (prefix === "" && entry.name === ".git") continue;
    const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) out.push(...walkFiles(join(dir, entry.name), rel));
    else out.push(rel);
  }
  return out;
}

async function logEventsOf(d, jobId) {
  const read = await d.readEvents({ principal: OWNER, jobId, afterSeq: 0 });
  return read.events
    .filter((e) => e.kind === "log")
    .map((e) => JSON.parse(e.payload.text));
}

test("input files: node delivers two staged files (9 MiB + nested) byte-identical into the fake-git checkout, excluded, with one inputs_ready event", async () => {
  const root = tempRoot("input-deliver");
  const wsScratch = join(root, "ws-scratch");
  const workerScratch = join(root, "worker-scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const { fake, preparer } = fakeInputPreparer(wsScratch);
  const big = Buffer.alloc(9 * 1024 * 1024);
  for (let i = 0; i < big.length; i += 1) big[i] = i % 251;
  const small = Buffer.from("nested input payload\n");
  const captured = {};
  const { adapter, state } = capturingAdapter((spec) => {
    captured.bigSha = sha256Of(readFileSync(join(spec.workspaceRoot, "inputs/big.bin")));
    captured.small = readFileSync(join(spec.workspaceRoot, "nested/dir/small.txt"), "utf8");
    captured.exclude = readFileSync(join(spec.workspaceRoot, ".git/info/exclude"), "utf8");
    captured.files = walkFiles(spec.workspaceRoot).sort();
  });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: preparer,
      workspaces: [root], scratchRoot: workerScratch,
    });
    const entries = [
      await stageInputBytes(d, big, "inputs/big.bin"),
      await stageInputBytes(d, small, "nested/dir/small.txt"),
    ];
    let readCalls = 0;
    const originalRead = d.readInputFile.bind(d);
    d.readInputFile = async (...args) => { readCalls += 1; return originalRead(...args); };
    await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job: repoInputJob("job-input-deliver", entries),
    });
    tick(1_000);
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "completed", outcome.reason);
    assert.equal(state.runs, 1, "client launched exactly once, after delivery");
    assert.equal(captured.bigSha, sha256Of(big), "9 MiB file byte-identical to the staged bytes");
    assert.equal(captured.small, small.toString("utf8"), "nested file byte-identical");
    assert.equal(readCalls, 4, "9 MiB in three chunks plus the nested file, through the dispatcher handle");
    // The checkout is clean before the client runs: every file beyond
    // the tracked README is exactly a delivered, excluded path —
    // nothing untracked-and-unexcluded can be committed by accident.
    // (The fake git has no `status` command, so this case cannot run a
    // literal `git status --porcelain`; the real-git case below asserts
    // that output is "" in a real checkout. Here the equivalent fact is
    // pinned directly: the untracked set and the excluded set are the
    // same set, so `git status --porcelain` would be empty.)
    assert.deepEqual(captured.files, ["README.md", "inputs/big.bin", "nested/dir/small.txt"]);
    const excluded = captured.exclude.split("\n").filter(Boolean);
    assert.deepEqual(excluded, ["/inputs/big.bin", "/nested/dir/small.txt"]);
    const untracked = captured.files.filter((f) => f !== "README.md").sort();
    assert.deepEqual(
      untracked,
      excluded.map((line) => line.slice(1)).sort(),
      "every untracked file is excluded and nothing else is excluded: git status --porcelain is empty",
    );
    const events = await logEventsOf(d, "job-input-deliver");
    assert.deepEqual(
      events.filter((e) => e.kind === "workspace" && e.status === "inputs_ready"),
      [{ kind: "workspace", status: "inputs_ready", files: 2, bytes: big.length + small.length }],
    );
    assert.equal(outcome.published, true, "edit run pushed through the prepared workspace");
    assert.equal(fake.remoteRefs()[INPUT_REPO].main, INPUT_SHA);
    assert.deepEqual(readdirSync(wsScratch), [], "prepared scratch disposed");
    assert.deepEqual(readdirSync(workerScratch), [], "worker scratch disposed");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("input files: git status is empty before the client runs and the client's commit (without the inputs) is pushed", async () => {
  const root = tempRoot("input-realgit");
  const wsScratch = join(root, "ws-scratch");
  const workerScratch = join(root, "worker-scratch");
  const bare = join(root, "remote.git");
  const git = (args, cwd) => {
    const res = spawnSync("git", args, { cwd, encoding: "utf8" });
    assert.equal(res.status, 0, `git ${args.join(" ")}: ${res.stderr}`);
    return res.stdout;
  };
  git(["init", "--bare", "-b", "main", bare], root);
  const seedDir = join(root, "seed");
  git(["init", "-b", "main", seedDir], root);
  git(["config", "user.email", "fixture@example.test"], seedDir);
  git(["config", "user.name", "Fixture"], seedDir);
  writeFileSync(join(seedDir, "README.md"), "seed\n");
  git(["add", "-A"], seedDir);
  git(["commit", "-m", "seed"], seedDir);
  git(["remote", "add", "origin", bare], seedDir);
  git(["push", "origin", "HEAD:refs/heads/main"], seedDir);
  const seedSha = git(["rev-parse", "HEAD"], seedDir).trim();

  // A real-git preparer double: clones the local bare remote into the
  // per-run scratch and returns the same prepared handle shape the
  // workspace preparer returns (no network, no credential).
  const realGitPreparer = {
    async prepare(job) {
      mkdirSync(wsScratch, { recursive: true });
      const runDir = mkdtempSync(join(wsScratch, "agent-runner-ws-"));
      const checkout = join(runDir, "checkout");
      git(["clone", "--quiet", bare, checkout], runDir);
      git(["config", "user.email", "fixture@example.test"], checkout);
      git(["config", "user.name", "Fixture"], checkout);
      const sha = git(["rev-parse", "HEAD"], checkout).trim();
      return {
        kind: "github", path: checkout, repository: INPUT_REPO, ref: "main",
        branch: "main", sha, checkoutSha: sha, canPush: true,
        async currentHead() { return git(["rev-parse", "HEAD"], checkout).trim(); },
        async isAncestor(a, b) {
          const res = spawnSync("git", ["merge-base", "--is-ancestor", a, b], { cwd: checkout, encoding: "utf8" });
          return res.status === 0;
        },
        async push() {
          git(["push", "origin", "HEAD:refs/heads/main"], checkout);
          return { repository: INPUT_REPO, branch: "main", sha: git(["rev-parse", "HEAD"], checkout).trim() };
        },
        async dispose() { rmSync(runDir, { recursive: true, force: true }); },
      };
    },
  };

  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const big = Buffer.alloc(9 * 1024 * 1024, 7);
  const small = Buffer.from("real git nested input\n");
  const captured = {};
  const { adapter, state } = capturingAdapter((spec) => {
    // Before the client does anything, the delivered inputs are
    // invisible to git: status is empty. Then the client makes a
    // real commit — `git add -A` must not sweep the inputs in.
    captured.statusBefore = git(["status", "--porcelain"], spec.workspaceRoot);
    captured.bigSha = sha256Of(readFileSync(join(spec.workspaceRoot, "inputs/big.bin")));
    captured.small = readFileSync(join(spec.workspaceRoot, "nested/dir/small.txt"), "utf8");
    writeFileSync(join(spec.workspaceRoot, "client-change.txt"), "client change\n");
    git(["add", "-A"], spec.workspaceRoot);
    captured.staged = git(["diff", "--cached", "--name-only"], spec.workspaceRoot);
    git(["commit", "-m", "client change"], spec.workspaceRoot);
    captured.head = git(["rev-parse", "HEAD"], spec.workspaceRoot).trim();
  });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: realGitPreparer,
      workspaces: [root], scratchRoot: workerScratch,
    });
    const entries = [
      await stageInputBytes(d, big, "inputs/big.bin"),
      await stageInputBytes(d, small, "nested/dir/small.txt"),
    ];
    const job = repoInputJob("job-input-realgit", entries);
    job.workspace = { repository: INPUT_REPO, ref: "main", sha: seedSha };
    await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job,
    });
    tick(1_000);
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "completed", outcome.reason);
    assert.equal(state.runs, 1);
    assert.equal(captured.statusBefore, "", "git status --porcelain empty before the client ran");
    assert.equal(captured.bigSha, sha256Of(big));
    assert.equal(captured.small, small.toString("utf8"));
    assert.ok(captured.staged.includes("client-change.txt"));
    assert.ok(!captured.staged.includes("big.bin") && !captured.staged.includes("small.txt"),
      "the inputs were not staged for the client's commit");
    assert.equal(outcome.published, true);
    assert.equal(outcome.pushedSha, captured.head);
    const remoteTree = git(["--git-dir", bare, "ls-tree", "-r", "--name-only", "main"], root);
    assert.ok(remoteTree.split("\n").includes("client-change.txt"), "pushed commit carries the client's change");
    assert.ok(remoteTree.split("\n").includes("README.md"));
    assert.ok(!remoteTree.includes("inputs/big.bin") && !remoteTree.includes("nested/dir/small.txt"),
      "pushed commit does not contain the input files");
    assert.deepEqual(readdirSync(wsScratch), [], "prepared scratch disposed");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

async function runInputDeliveryFailure({ id, staged, wrapPreparer, wrapRead }) {
  const root = tempRoot(`input-fail-${id}`);
  const wsScratch = join(root, "ws-scratch");
  const workerScratch = join(root, "worker-scratch");
  mkdirSync(wsScratch, { recursive: true });
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const { preparer: realPreparer } = fakeInputPreparer(wsScratch);
  const preparer = wrapPreparer ? wrapPreparer(realPreparer, root) : realPreparer;
  const { adapter, state } = capturingAdapter(() => {});
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: preparer,
      workspaces: [root], scratchRoot: workerScratch,
    });
    const entries = [];
    for (const { buf, path } of staged) {
      // eslint-disable-next-line no-await-in-loop
      entries.push(await stageInputBytes(d, buf, path));
    }
    if (wrapRead) wrapRead(d);
    await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job: repoInputJob(id, entries),
    });
    tick(1_000);
    const outcome = await worker.runNext();
    return { root, d, wsScratch, workerScratch, outcome, runs: state.runs, entries };
  } catch (error) {
    d.close();
    rmSync(root, { recursive: true, force: true });
    throw error;
  }
}

test("input files: a path that already exists in the checkout fails workspace_input_failed, never launches, leaves no scratch", async () => {
  const { root, d, wsScratch, workerScratch, outcome, runs } = await runInputDeliveryFailure({
    id: "job-input-exists",
    staged: [{ buf: Buffer.from("replacement readme\n"), path: "README.md" }],
  });
  try {
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure.code, "workspace_input_failed");
    assert.equal(outcome.workspaceError.code, "workspace_input_failed");
    assert.ok(outcome.reason.includes("README.md"), outcome.reason);
    assert.equal(runs, 0, "client never launched");
    assert.deepEqual(readdirSync(wsScratch), []);
    assert.deepEqual(readdirSync(workerScratch), []);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("input files: a checksum mismatch from the dispatcher handle fails workspace_input_failed, never launches, leaves no scratch", async () => {
  const { root, d, wsScratch, workerScratch, outcome, runs } = await runInputDeliveryFailure({
    id: "job-input-checksum",
    staged: [{ buf: Buffer.from("checksum me perfectly\n"), path: "data.bin" }],
    wrapRead: (dispatcher) => {
      const original = dispatcher.readInputFile.bind(dispatcher);
      dispatcher.readInputFile = async (args) => {
        const piece = await original(args);
        const bytes = Buffer.from(piece.dataBase64, "base64");
        if (bytes.length > 0) bytes[0] ^= 0xff;
        return { ...piece, dataBase64: bytes.toString("base64") };
      };
    },
  });
  try {
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure.code, "workspace_input_failed");
    assert.ok(outcome.reason.includes("data.bin"), outcome.reason);
    assert.match(outcome.reason, /sha256 mismatch/);
    assert.equal(runs, 0, "client never launched");
    assert.deepEqual(readdirSync(wsScratch), []);
    assert.deepEqual(readdirSync(workerScratch), []);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("input files: a symlink parent out of the checkout fails workspace_input_failed, never launches, leaves no scratch", async () => {
  const { root, d, wsScratch, workerScratch, outcome, runs } = await runInputDeliveryFailure({
    id: "job-input-symlink",
    staged: [{ buf: Buffer.from("must not escape\n"), path: "linkdir/input.bin" }],
    wrapPreparer: (realPreparer, caseRoot) => ({
      prepare: async (job, options) => {
        const prepared = await realPreparer.prepare(job, options);
        const outside = join(caseRoot, "outside");
        mkdirSync(outside, { recursive: true });
        writeFileSync(join(outside, "keep.txt"), "keep\n");
        symlinkSync(outside, join(prepared.path, "linkdir"));
        return prepared;
      },
    }),
  });
  try {
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure.code, "workspace_input_failed");
    assert.ok(outcome.reason.includes("linkdir/input.bin"), outcome.reason);
    assert.equal(runs, 0, "client never launched");
    assert.equal(existsSync(join(root, "outside/input.bin")), false, "nothing written outside the checkout");
    assert.equal(readFileSync(join(root, "outside/keep.txt"), "utf8"), "keep\n");
    assert.deepEqual(readdirSync(wsScratch), []);
    assert.deepEqual(readdirSync(workerScratch), []);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("input files: canceling during delivery stops between chunks, ends canceled, never launches, leaves no scratch", async () => {
  const root = tempRoot("input-cancel");
  const wsScratch = join(root, "ws-scratch");
  const workerScratch = join(root, "worker-scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const { preparer } = fakeInputPreparer(wsScratch);
  const { adapter, state } = capturingAdapter(() => {});
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: preparer,
      workspaces: [root], scratchRoot: workerScratch,
    });
    // 9 MiB arrives as three 4 MiB chunks; cancel after the first chunk
    // lands. Delivery must notice before fetching the next chunk —
    // not after delivering all bytes and launching the client.
    const big = Buffer.alloc(9 * 1024 * 1024, 3);
    const entries = [await stageInputBytes(d, big, "inputs/big.bin")];
    let readCalls = 0;
    const originalRead = d.readInputFile.bind(d);
    d.readInputFile = async (...args) => {
      readCalls += 1;
      const piece = await originalRead(...args);
      if (readCalls === 1) worker.cancel("job-input-cancel");
      return piece;
    };
    await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job: repoInputJob("job-input-cancel", entries),
    });
    tick(1_000);
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "canceled", outcome.reason);
    assert.equal(outcome.failure, null, "a canceled job carries no failure");
    assert.equal(outcome.workspaceError?.code, "workspace_aborted");
    assert.ok(outcome.reason.includes("inputs/big.bin"), outcome.reason);
    assert.equal(readCalls, 1, "delivery stopped between chunks instead of fetching the rest");
    assert.equal(state.runs, 0, "client never launched");
    const events = await logEventsOf(d, "job-input-cancel");
    assert.ok(!events.some((e) => e.status === "inputs_ready"), "no inputs_ready event");
    assert.deepEqual(readdirSync(wsScratch), []);
    assert.deepEqual(readdirSync(workerScratch), []);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("input files: a job with no inputFiles makes no readInputFile call and its event stream is unchanged", async () => {
  const root = tempRoot("input-absent");
  const wsScratch = join(root, "ws-scratch");
  const workerScratch = join(root, "worker-scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const { preparer } = fakeInputPreparer(wsScratch);
  const { adapter, state } = capturingAdapter((spec, _state, helpers) => {
    helpers.onEvent({ kind: "message", text: "plain run" });
  });
  try {
    const { worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: preparer,
      workspaces: [root], scratchRoot: workerScratch,
    });
    let readCalls = 0;
    const originalRead = d.readInputFile.bind(d);
    d.readInputFile = async (...args) => { readCalls += 1; return originalRead(...args); };
    await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job: repoInputJob("job-input-absent", undefined),
    });
    tick(1_000);
    const outcome = await worker.runNext();

    assert.equal(outcome.status, "completed", outcome.reason);
    assert.equal(state.runs, 1);
    assert.equal(readCalls, 0, "no readInputFile call without declared input files");
    const events = await logEventsOf(d, "job-input-absent");
    assert.ok(!events.some((e) => e.status === "inputs_ready"), "no inputs_ready event");
    assert.deepEqual(events, [
      { kind: "workspace", status: "prepared", repository: INPUT_REPO, ref: "main", sha: INPUT_SHA },
      { kind: "message", text: "plain run" },
    ]);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// -- local headroom gate (NOT-1728) -------------------------------------------

test("headroom local gate: saturated sample blocks the claim, last-second pressure refuses before spawn, recovery launches once", async () => {
  const root = tempRoot("headroom");
  const workspace = join(root, "ws");
  const scratchRoot = join(root, "scratch");
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const order = [];
  const budget = createLinuxBudget();
  const plans = [];
  const cli = fakeCli({ onPlan: (plan) => plans.push(plan) });
  const launcher = fakeLauncher(budget, order, cli);
  const adapter = createLaunchAdapter("claude", { parentEnv: PARENT_ENV, spawnFn: cli });

  // Mutable sampler double: healthy unless the test saturates it.
  // `flipAtCall` simulates pressure landing between the pre-claim
  // check (healthy) and the pre-launch re-check (saturated).
  let saturated = true;
  let calls = 0;
  let flipAtCall = Number.POSITIVE_INFINITY;
  const headroomSampler = () => {
    calls += 1;
    const over = saturated || calls >= flipAtCall;
    return {
      contract: "runner.fleet.headroom.v1",
      observedAt: Date.now(),
      load1: over ? 17.7 : 0.4,
      cpuCount: 4,
      availableMemoryMiB: over ? 128 : 4096,
      swapUsedMiB: over ? 9000 : 0,
      runningJobIds: [],
      accounts: [],
    };
  };

  try {
    const token = await d.createEnrolmentToken({ nodeId: "node-vps-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-vps-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      },
      snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES }),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    const worker = createLocalWorker({
      pullNode: pull,
      adapter,
      dispatcher: d,
      budget,
      launcher,
      workspaces: [root],
      scratchRoot,
      deck: { url: "https://deck.example.test", deckId: "node-default" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
      headroomSampler,
    });

    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-headroom-1", "idem-headroom-1", workspace) });
    tick();

    // Saturated at claim time: nothing claimed, nothing launched,
    // no attempt burned — the job simply stays queued.
    assert.equal(await worker.runNext(), null, "saturated node does not claim");
    assert.equal(plans.length, 0, "nothing spawned while saturated");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-headroom-1" })).status, "queued");

    // Healthy at claim, pressure lands before launch: the claim is
    // refused before spawn and released back to queued.
    saturated = false;
    flipAtCall = calls + 2; // pre-claim verdict passes, pre-launch verdict refuses
    const refused = await worker.runNext();
    assert.equal(refused.status, "queued", "last-second refusal requeues instead of failing");
    assert.match(refused.headroomWait ?? "", /awaiting headroom/);
    assert.equal(plans.length, 0, "refusal happened before spawn");
    const queued = await d.status({ principal: OWNER, jobId: "job-headroom-1" });
    assert.equal(queued.status, "queued");
    assert.match(queued.snapshot.reason ?? "", /awaiting headroom/);

    // Recovery: the same job ID launches exactly once.
    flipAtCall = Number.POSITIVE_INFINITY;
    const recovered = await worker.runNext();
    assert.equal(recovered.status, "completed", recovered.reason);
    assert.equal(plans.length, 1, "launched exactly once after recovery");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-headroom-1" })).status, "completed");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("headroom OS sampler: cached reading keeps its observedAt and a fresh gate re-read catches last-second pressure", async () => {
  const { createOsHeadroomSampler, evaluateHeadroom } = await import("../src/headroom.js");
  const meminfo = (availableKb) => [
    "MemTotal:       16384000 kB",
    `MemAvailable:    ${availableKb} kB`,
    "SwapTotal:       2097152 kB",
    "SwapFree:        2097152 kB",
    "",
  ].join("\n");
  let t = NOW;
  let text = meminfo(4194304); // 4096 MiB available
  const sampler = createOsHeadroomSampler({
    platform: "linux",
    now: () => t,
    readFile: () => text,
    load1Of: () => 0.4,
    cpuCountOf: () => 4,
  });
  const first = sampler({ runningJobIds: [] });
  assert.equal(first.availableMemoryMiB, 4096);
  assert.equal(first.observedAt, NOW);

  // Pressure lands inside the cache window. A plain call serves the
  // cache unchanged — crucially WITHOUT restamping observedAt, so the
  // reading ages honestly instead of looking freshly measured.
  t += 4_000;
  text = meminfo(131072); // 128 MiB available: below the 512 MiB floor
  const cached = sampler({ runningJobIds: [] });
  assert.equal(cached.observedAt, NOW, "cached reading keeps its original observedAt (never restamped)");
  assert.equal(cached.availableMemoryMiB, 4096, "within the cache window the cached figure is served unchanged");

  // The admission gates (pre-claim / pre-launch) demand a fresh
  // re-read: the crossed boundary shows up immediately.
  const fresh = sampler({ runningJobIds: [], fresh: true });
  assert.equal(fresh.availableMemoryMiB, 128, "fresh gate re-reads the OS figures past the cache");
  assert.equal(fresh.observedAt, NOW + 4_000);
  const verdict = evaluateHeadroom(fresh, { now: () => t });
  assert.equal(verdict.ok, false, "last-second pressure refuses");
  assert.match(verdict.refusalReason, /below minimum/);
});

test("headroom local gate: real OS sampler cache cannot hide last-second pressure from the PullNode claim gate", async () => {
  const { createOsHeadroomSampler } = await import("../src/headroom.js");
  const root = tempRoot("headroom-cache");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const { dispatcher: d, tick } = harness();
  const intervals = intervalCapture();
  const meminfo = (availableKb) => [
    "MemTotal:       16384000 kB",
    `MemAvailable:    ${availableKb} kB`,
    "SwapTotal:       2097152 kB",
    "SwapFree:        2097152 kB",
    "",
  ].join("\n");
  let text = meminfo(4194304);
  const headroomSampler = createOsHeadroomSampler({
    platform: "linux",
    readFile: () => text,
    load1Of: () => 0.4,
    cpuCountOf: () => 4,
  });

  try {
    // Warm the sampler cache with the healthy reading (as an earlier
    // heartbeat/poll would), then enrol the pull node over it.
    assert.equal(headroomSampler({ runningJobIds: [] }).availableMemoryMiB, 4096);
    const token = await d.createEnrolmentToken({ nodeId: "node-vps-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-vps-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      },
      snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES }),
      headroomSampler,
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-headroom-cache-1", "idem-headroom-cache-1", workspace) });
    tick();

    // Memory collapses inside the sampler's cache window: the cached
    // healthy figure must not admit the claim.
    text = meminfo(131072);
    assert.equal(await pull.claimNext(), null, "fresh pre-claim gate re-reads past the cache and refuses");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-headroom-cache-1" })).status, "queued");

    // Recovery: the same job ID claims once the pressure clears.
    text = meminfo(4194304);
    assert.equal((await pull.claimNext())?.jobId, "job-headroom-cache-1", "same ID claims once on recovery");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("local admission gate serializes exclusive admission sections", async () => {
  const { createLocalAdmissionGate } = await import("../src/headroom.js");
  const gate = createLocalAdmissionGate();
  const order = [];
  const first = gate.runExclusive(async () => {
    order.push("first:start");
    await new Promise((resolve) => { setTimeout(resolve, 10); });
    order.push("first:end");
  });
  const second = gate.runExclusive(async () => {
    order.push("second:start");
  });
  await Promise.all([first, second]);
  assert.deepEqual(order, ["first:start", "first:end", "second:start"]);
});

// -- Node profile / doctor (NOT-1835) ----------------------------------------
// One node-profile/1 served by the dispatcher (standalone default when
// none is configured); the shared check runs under the job identity at
// startup and every five minutes; nonconformance is report-only fleet
// state with one deduplicated incident per episode.

function fakeBinary(dir, name, versionLine) {
  const path = join(dir, name);
  writeFileSync(path, `#!/bin/sh\necho '${versionLine}'\n`);
  chmodSync(path, 0o755);
  return path;
}

function profileBinDir(root, { gh = true } = {}) {
  const bin = join(root, "bin");
  mkdirSync(bin, { recursive: true });
  if (gh) fakeBinary(bin, "gh", "gh version 2.62.0 (2024-11-14)");
  fakeBinary(bin, "git", "git version 2.47.1");
  fakeBinary(bin, "claude", "2.0.55 (Claude Code)");
  fakeBinary(bin, "codex", "codex-cli 0.77.0");
  fakeBinary(bin, "cursor-agent", "1.0.0");
  fakeBinary(bin, "muse", "muse 1.2.3");
  return bin;
}

// A literal sanitized-shape profile report, deliberately NOT produced
// by runNodeProfileCheck: the incident test below drives only
// pre-existing surfaces (dispatcher enrol/heartbeat/fleet events and
// the pull node's claim), so on a tree without the node-profile
// feature it fails on the incident assertions themselves (no stored
// profile, no node_nonconforming event) rather than on a module-load
// error. Report production from the real check is covered above.
function profileReportFixture(conforms, nodeId = "node-profile-1") {
  const check = (name, ok, reason, version = null) => ({
    name,
    required: true,
    ok,
    status: ok ? "yes" : "no",
    reason,
    line: `${name}: ${ok ? "yes" : "no"}: ${reason}`,
    version: ok ? version : null,
  });
  return {
    id: "node-profile/1",
    version: "1.0.0",
    nodeId,
    conforms,
    status: conforms ? "conforms" : "failed",
    reason: conforms ? null : "version-unavailable",
    checkedAt: NOW,
    checks: [
      check("tools.gh", conforms, conforms ? "gh version 2.62.0 (2024-11-14)" : "binary not found", "gh version 2.62.0 (2024-11-14)"),
      check("tools.git", true, "git version 2.47.1", "git version 2.47.1"),
      check("tools.node", true, "v22.0.0", "v22.0.0"),
      check("path", true, "1 entry"),
      check("home.writable", true, "writable"),
      check("scratch.writable", true, "writable"),
    ],
    capabilities: [],
  };
}

test("node profile: missing gh yields conforms false and the tools.gh line; restoring gh clears it", () => {
  assertNodeProfileModuleLoaded();
  const root = tempRoot("node-profile");
  try {
    const home = join(root, "home");
    const scratch = join(root, "scratch");
    mkdirSync(home, { recursive: true });
    mkdirSync(scratch, { recursive: true });
    const bin = profileBinDir(root, { gh: false });
    const deps = { nodeId: "node-doctor-1", env: { PATH: bin }, homeDir: home, scratchDir: scratch, now: () => NOW };

    const failing = runNodeProfileCheck(DEFAULT_NODE_PROFILE, deps);
    assert.equal(failing.id, NODE_PROFILE_ID);
    assert.equal(failing.conforms, false);
    assert.equal(failing.status, "failed");
    assert.ok(NODE_PROFILE_FAILURE_REASONS.includes(failing.reason), `fixed v2 reason: ${failing.reason}`);
    const ghCheck = failing.checks.find((c) => c.name === "tools.gh");
    assert.equal(ghCheck.line, "tools.gh: no: binary not found");
    assert.equal(ghCheck.ok, false);
    // The published v2 report carries the same fixed failure.
    const v2 = toNodeReportV2(failing);
    assert.equal(v2.contractVersion, "2.0.0");
    assert.equal(v2.profile.status, "failed");
    assert.equal(v2.profile.reason, failing.reason);
    // Optional capabilities stay separate: none offered, yet the only
    // conformance failures are the missing required tool's.
    assert.deepEqual(failing.checks.filter((c) => c.required && !c.ok).map((c) => c.name), ["tools.gh"]);

    fakeBinary(bin, "gh", "gh version 2.62.0 (2024-11-14)");
    const passing = runNodeProfileCheck(DEFAULT_NODE_PROFILE, deps);
    assert.equal(passing.conforms, true);
    assert.equal(passing.status, "conforms");
    assert.equal(passing.reason, null);
    assert.equal(passing.checks.find((c) => c.name === "tools.gh").line.startsWith("tools.gh: yes:"), true);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("node profile: a non-numeric served version is invalid and never reaches a v2 report", () => {
  assertNodeProfileModuleLoaded();
  const root = tempRoot("node-profile-version");
  try {
    const home = join(root, "home");
    const scratch = join(root, "scratch");
    mkdirSync(home, { recursive: true });
    mkdirSync(scratch, { recursive: true });
    const bin = profileBinDir(root, { gh: true });
    const deps = { nodeId: "node-version-1", env: { PATH: bin }, homeDir: home, scratchDir: scratch, now: () => NOW };
    // The v2 contract's version shape (contract/node-report.schema.json).
    const v2Version = /^[0-9]+\.[0-9]+\.[0-9]+$/;

    // "future" (any non-numeric version) is a malformed profile, not
    // an accepted version: validation rejects it, normalization
    // refuses it, and the check reports unsupported-profile under
    // the understood fallback version instead of copying it through.
    const future = { ...structuredClone(DEFAULT_NODE_PROFILE), version: "future" };
    const verdict = validateNodeProfile(future);
    assert.equal(verdict.ok, false, `version "future" must be invalid, got ${JSON.stringify(verdict)}`);
    assert.ok(verdict.errors.some((e) => e.includes("version")), JSON.stringify(verdict));
    assert.throws(() => normalizeNodeProfile(future), /version/);

    const report = runNodeProfileCheck(future, deps);
    assert.equal(report.conforms, false);
    assert.equal(report.reason, "unsupported-profile");
    assert.match(report.version, v2Version, `report version must stay v2-valid, got ${report.version}`);
    const v2 = toNodeReportV2(report);
    assert.match(v2.profile.version, v2Version, `v2 profile version must match the contract, got ${v2.profile.version}`);
    assert.equal(v2.profile.status, "failed");
    assert.equal(v2.profile.reason, "unsupported-profile");

    // The projection and the storage sanitizer refuse to propagate a
    // malformed version even from a hand-built report.
    const direct = toNodeReportV2({ nodeId: "n", version: "future", conforms: false, reason: "unsupported-profile", capabilities: [] });
    assert.match(direct.profile.version, v2Version, `direct v2 version must fall back, got ${direct.profile.version}`);
    const passing = runNodeProfileCheck(DEFAULT_NODE_PROFILE, deps);
    assert.equal(passing.conforms, true);
    assert.equal(sanitizeNodeProfileReport({ ...passing, version: "future" }), null);
    // Fleet snapshot validation likewise rejects a hand-built profile
    // carrying a non-numeric version (the projection sanitizes it to
    // null, but a snapshot assembled by hand must not validate either).
    const snapshot = buildFleetSnapshot({ now: NOW, nodes: [{ nodeId: "node-version-1", heartbeatAt: NOW }] });
    snapshot.nodes[0].profile = { ...passing, version: "future" };
    const fleetVerdict = validateFleetSnapshot(snapshot);
    assert.equal(fleetVerdict.ok, false, `fleet profile version "future" must be invalid, got ${JSON.stringify(fleetVerdict)}`);
    assert.ok(fleetVerdict.errors.some((e) => e.includes(".profile")), JSON.stringify(fleetVerdict));

    // A well-shaped but unimplemented version still validates as a
    // profile shape and is reported unsupported at check time, with
    // its served version preserved (and v2-valid).
    const futureSemver = { ...structuredClone(DEFAULT_NODE_PROFILE), version: "9.9.9" };
    assert.equal(validateNodeProfile(futureSemver).ok, true);
    const unsupported = runNodeProfileCheck(futureSemver, deps);
    assert.equal(unsupported.reason, "unsupported-profile");
    assert.equal(unsupported.version, "9.9.9");
    assert.equal(toNodeReportV2(unsupported).profile.version, "9.9.9");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("node doctor prints the tools.gh line and exits nonzero; restoring gh exits zero", () => {
  const root = tempRoot("node-doctor");
  try {
    const home = join(root, "home");
    const scratch = join(root, "scratch");
    mkdirSync(home, { recursive: true });
    mkdirSync(scratch, { recursive: true });
    const bin = profileBinDir(root, { gh: false });
    const env = { PATH: bin, HOME: home, TMPDIR: scratch };
    const missing = spawnSync(process.execPath, [BIN, "node", "doctor"], { encoding: "utf8", env });
    assert.equal(missing.status, 1, missing.stdout + missing.stderr);
    assert.ok(missing.stdout.includes("tools.gh: no: binary not found"), `doctor stdout must include the tools.gh line, got: ${missing.stdout} ${missing.stderr}`);
    assert.ok(missing.stdout.includes("conforms: false"), `doctor stdout must include conforms: false, got: ${missing.stdout} ${missing.stderr}`);

    fakeBinary(bin, "gh", "gh version 2.62.0 (2024-11-14)");
    const restored = spawnSync(process.execPath, [BIN, "node", "doctor"], { encoding: "utf8", env });
    assert.equal(restored.status, 0, restored.stdout + restored.stderr);
    assert.ok(restored.stdout.includes("conforms: true"), restored.stdout);
    assert.ok(!restored.stdout.includes("tools.gh: no: binary not found"), restored.stdout);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("dispatcher serves the standalone node-profile/1 default; checker fetches the served profile", async () => {
  assertNodeProfileModuleLoaded();
  const { dispatcher: d } = harness();
  try {
    assert.equal(DEFAULT_NODE_PROFILE.id, "node-profile/1");
    assert.equal(NODE_PROFILE_CHECK_INTERVAL_MS, 300_000);
    assert.deepEqual(await d.getNodeProfile(), structuredClone(DEFAULT_NODE_PROFILE));

    const root = tempRoot("node-profile-fetch");
    try {
      const home = join(root, "home");
      const scratch = join(root, "scratch");
      mkdirSync(home, { recursive: true });
      const bin = profileBinDir(root, { gh: false });
      const checker = createNodeProfileChecker({
        fetchProfile: async () => ({ ...structuredClone(DEFAULT_NODE_PROFILE), version: "9.9.9" }),
        nodeId: "node-doctor-1",
        env: { PATH: bin },
        homeDir: home,
        scratchDir: scratch,
        now: () => NOW,
      });
      const report = await checker.refresh();
      assert.equal(report.conforms, false);
      assert.equal(report.reason, "unsupported-profile");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  } finally {
    d.close();
  }
});

test("node profile: a failed served-profile fetch is nonconforming, never false conformance to the default", async () => {
  assertNodeProfileModuleLoaded();
  const root = tempRoot("node-profile-fetch-failure");
  try {
    const home = join(root, "home");
    const scratch = join(root, "scratch");
    mkdirSync(home, { recursive: true });
    mkdirSync(scratch, { recursive: true });
    // gh and git are present, so checking only the standalone default
    // would (falsely) report conformance even though the dispatcher's
    // configured profile — which may require more — was never received.
    const bin = profileBinDir(root, { gh: true });
    const deps = { nodeId: "node-fetch-1", env: { PATH: bin }, homeDir: home, scratchDir: scratch, now: () => NOW };

    let mode = "throw";
    const checker = createNodeProfileChecker({
      ...deps,
      fetchProfile: async () => {
        if (mode === "throw") throw new Error("dispatcher unreachable");
        if (mode === "null") return null;
        return structuredClone(DEFAULT_NODE_PROFILE);
      },
    });

    const thrown = await checker.refresh();
    assert.equal(thrown.conforms, false, `thrown fetch must not conform to the default, got ${JSON.stringify(thrown.checks)}`);
    assert.equal(thrown.reason, "probe-failed");
    assert.ok(
      thrown.checks.some((c) => c.line === "profile: no: profile fetch failed"),
      JSON.stringify(thrown.checks),
    );
    assert.equal(sanitizeNodeProfileReport(thrown) !== null, true, "fetch-failure report must be storable");
    assert.equal(toNodeReportV2(thrown).profile.status, "failed");
    assert.equal(toNodeReportV2(thrown).profile.reason, "probe-failed");

    mode = "null";
    const empty = await checker.refresh();
    assert.equal(empty.conforms, false, "an empty fetch result is also a failed fetch");
    assert.equal(empty.reason, "probe-failed");

    // Recovery: a successful fetch checks the served profile again.
    mode = "ok";
    const recovered = await checker.refresh();
    assert.equal(recovered.conforms, true, JSON.stringify(recovered.checks));

    // Standalone (no fetcher configured) still checks the default.
    const standalone = createNodeProfileChecker({ ...deps });
    assert.equal((await standalone.refresh()).conforms, true);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("node doctor with a configured dispatcher that cannot be fetched exits nonzero instead of default conformance", () => {
  const root = tempRoot("node-doctor-fetch-failure");
  try {
    const home = join(root, "home");
    const scratch = join(root, "scratch");
    mkdirSync(home, { recursive: true });
    mkdirSync(scratch, { recursive: true });
    const bin = profileBinDir(root, { gh: true });
    const env = { PATH: bin, HOME: home, TMPDIR: scratch, AGENT_RUNNER_DISPATCHER: "http://127.0.0.1:9" };
    const result = spawnSync(process.execPath, [BIN, "node", "doctor"], { encoding: "utf8", env, timeout: 30_000 });
    assert.equal(result.status, 1, result.stdout + result.stderr);
    assert.ok(result.stdout.includes("profile: no: profile fetch failed"), `doctor stdout must include the fetch-failure line, got: ${result.stdout} ${result.stderr}`);
    assert.ok(result.stdout.includes("conforms: false"), `doctor stdout must include conforms: false, got: ${result.stdout} ${result.stderr}`);
    assert.ok(!result.stdout.includes("conforms: true"), result.stdout);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("repeated profile failures emit one node_nonconforming per incident; recovery and recurrence emit a new one; jobs still flow", async () => {
  // Literal report fixtures (see profileReportFixture): this test
  // drives the dispatcher/pull surfaces that predate the profile
  // feature, so a tree without the feature fails here on the
  // incident assertions below, not on a module load.
  const root = tempRoot("node-profile-fleet");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const failing = profileReportFixture(false);
  const passing = profileReportFixture(true);

  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  let reported = failing;
  try {
    const token = await d.createEnrolmentToken({ nodeId: "node-profile-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-profile-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runnerVersion: PROTOCOL_VERSION,
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
        nodeProfile: failing,
      },
      snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, nodeProfile: reported }),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-profile-1", "idem-profile-1", workspace) });

    const nonconformingEvents = async () =>
      (await d.readFleetHealthEvents({})).events.filter((e) => e.type === "node_nonconforming");

    let snapshot = await d.fleetSnapshot({});
    const fleetNode = snapshot.nodes.find((n) => n.nodeId === "node-profile-1");
    assert.equal(
      fleetNode?.profile?.conforms,
      false,
      `fleet must store the failing profile report, got profile=${JSON.stringify(fleetNode?.profile ?? null)}`,
    );
    assert.ok(
      fleetNode.profile.checks.some((c) => c.line === "tools.gh: no: binary not found"),
      JSON.stringify(fleetNode.profile),
    );
    assert.equal((await nonconformingEvents()).length, 1, "first failing report must emit exactly one node_nonconforming incident");

    // Repeating the same failing observation emits nothing further.
    await pull.heartbeatNow();
    snapshot = await d.fleetSnapshot({});
    assert.equal((await nonconformingEvents()).length, 1);

    // Report only: an otherwise eligible job still flows to this node.
    const claim = await pull.claimNext();
    assert.equal(claim?.jobId, "job-profile-1");

    // Recovery rearms the incident without a new event...
    reported = passing;
    await pull.heartbeatNow();
    snapshot = await d.fleetSnapshot({});
    assert.equal(
      snapshot.nodes.find((n) => n.nodeId === "node-profile-1")?.profile?.conforms,
      true,
      `recovery report must be stored as conforming, got profile=${JSON.stringify(snapshot.nodes.find((n) => n.nodeId === "node-profile-1")?.profile ?? null)}`,
    );
    assert.equal((await nonconformingEvents()).length, 1);

    // ...and a recurrence is a new incident.
    reported = failing;
    await pull.heartbeatNow();
    snapshot = await d.fleetSnapshot({});
    assert.equal((await nonconformingEvents()).length, 2);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("unsupported served profile id still publishes a storable node_nonconforming report; jobs still flow", async () => {
  assertNodeProfileModuleLoaded();
  const root = tempRoot("node-profile-unsupported");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const home = join(root, "home");
  const scratch = join(root, "scratch");
  mkdirSync(home, { recursive: true });
  mkdirSync(scratch, { recursive: true });
  const bin = profileBinDir(root, { gh: true });

  // A dispatcher serving a profile id this build does not understand:
  // the checker must still publish a failed unsupported-profile report
  // the dispatcher can store, not a report heartbeat refuses.
  const checker = createNodeProfileChecker({
    fetchProfile: async () => ({
      ...structuredClone(DEFAULT_NODE_PROFILE),
      id: "node-profile/2",
      version: "9.9.9",
    }),
    nodeId: "node-profile-unsupported-1",
    env: { PATH: bin },
    homeDir: home,
    scratchDir: scratch,
    now: () => NOW,
  });
  const unsupported = await checker.refresh();
  assert.equal(unsupported.conforms, false);
  assert.equal(unsupported.reason, "unsupported-profile");
  assert.equal(unsupported.version, "9.9.9", "served version is preserved for the fleet");
  assert.ok(
    sanitizeNodeProfileReport(unsupported) !== null,
    `unsupported-profile report must be storable by the dispatcher, got id=${unsupported.id}`,
  );
  // The unknown-id allowance is failure-only: an unknown id claiming
  // conformance (or a different failure) is never stored as evidence.
  assert.equal(sanitizeNodeProfileReport({ ...unsupported, id: "node-profile/2", conforms: true, reason: null }), null);
  assert.equal(sanitizeNodeProfileReport({ ...unsupported, id: "node-profile/2", reason: "version-unavailable" }), null);

  const { dispatcher: d } = harness();
  const intervals = intervalCapture();
  try {
    const token = await d.createEnrolmentToken({ nodeId: "node-profile-unsupported-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-profile-unsupported-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runnerVersion: PROTOCOL_VERSION,
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
        nodeProfile: unsupported,
      },
      snapshot: () => ({ runtimeCapabilities: ALL_RUNTIME_CAPABILITIES, nodeProfile: unsupported }),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job: makeJob("job-profile-unsupported-1", "idem-profile-unsupported-1", workspace) });

    const nonconformingEvents = async () =>
      (await d.readFleetHealthEvents({})).events.filter((e) => e.type === "node_nonconforming");

    let snapshot = await d.fleetSnapshot({});
    const fleetNode = snapshot.nodes.find((n) => n.nodeId === "node-profile-unsupported-1");
    assert.equal(fleetNode.profile.conforms, false);
    assert.equal(fleetNode.profile.reason, "unsupported-profile");
    assert.equal((await nonconformingEvents()).length, 1);

    // Repeating the same failing observation emits nothing further...
    await pull.heartbeatNow();
    assert.equal((await nonconformingEvents()).length, 1);

    // ...and report-only still holds: an eligible job flows.
    const claim = await pull.claimNext();
    assert.equal(claim?.jobId, "job-profile-unsupported-1");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("public index loads and exports the one NODE_PROFILE_FAILURE_REASONS", async () => {
  // Regression (tack-install CI): NOT-1834 defined the fixed v2 failure
  // reasons in adapters.js while NOT-1835 defined the same constant in
  // node-profile.js, so the merged index re-exported it twice and the
  // installed package core failed to load. One definition, exported
  // once, with every surface agreeing on the same frozen list.
  const index = await import("../src/index.js");
  const adapters = await import("../src/adapters.js");
  assertNodeProfileModuleLoaded();
  assert.equal(index.NODE_PROFILE_FAILURE_REASONS, NODE_PROFILE_FAILURE_REASONS);
  assert.equal(adapters.NODE_PROFILE_FAILURE_REASONS, NODE_PROFILE_FAILURE_REASONS);
  assert.deepEqual([...NODE_PROFILE_FAILURE_REASONS], ["unsupported-profile", "probe-failed", "version-unavailable"]);
});
// -- measured node report v2 facts (NOT-1833) --------------------------------

function toolBinDir(scripts) {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-toolbin-"));
  for (const [name, body] of Object.entries(scripts)) {
    const path = join(dir, name);
    writeFileSync(path, `#!/bin/sh\n${body}\n`);
    chmodSync(path, 0o755);
  }
  const home = mkdtempSync(join(tmpdir(), "agent-runner-toolhome-"));
  return { dir, home, env: { PATH: dir, HOME: home } };
}

const TOOL_SCRIPTS = {
  claude: `if [ "$1" = "--version" ]; then echo "claude 2.0.59 (Claude Code)"; exit 0; fi\nexit 0`,
  codex: `if [ "$1" = "--version" ]; then echo "codex-cli 0.57.0"; exit 0; fi\nexit 0`,
  "cursor-agent": `echo '{"hasAccessToken":true}'`,
  muse: "exit 0",
  gh: `echo "gh version 2.62.0 (2024-11-14)"`,
  git: `echo "git version 2.47.1"`,
  node: `echo "v22.14.0"`,
  // Like real `docker version`: the plain form prints the Client
  // section first (99.0.0 here), while `--format {{.Server.Version}}`
  // prints only the daemon's version.
  docker: `if [ "$1" = "version" ] && [ "$2" = "--format" ]; then echo "24.0.7"; exit 0; fi\necho "Client: Docker version 99.0.0, API version 1.47"`,
  xcodebuild: `printf 'Xcode 16.2\\nBuild version 16C5032\\n'`,
};

function measuredReport(env) {
  return discoverLocalCapabilities({
    env,
    platform: "darwin",
    arch: "arm64",
    osRelease: () => "27.3.0",
    workerMcpServers: {
      browser: { command: "browser-mcp", tools: { edit: [...BROWSER_EDIT_TOOLS], readonly: [] } },
    },
  });
}

async function enrolHeartbeatFleet(d, nodeId, report) {
  const token = await d.createEnrolmentToken({ nodeId });
  const enrolled = await d.enrolNodeWithToken({
    enrolmentToken: token.enrolmentToken,
    nodeId,
    capabilities: ["read", "write"],
    labels: { host: "vps" },
    os: "linux/x64",
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: report,
  });
  await d.heartbeatNode({
    nodeId,
    credential: enrolled.credential,
    runtimeCapabilities: report,
    runnerVersion: PROTOCOL_VERSION,
  });
  return d.fleetSnapshot({ principal: OWNER });
}

test("measured node report: working docker fixture gives container true, absent or unusable docker gives container false, versions normalized, fleet shows capabilities and versions", async () => {
  const root = tempRoot("node-report-v2");
  const { dispatcher: d } = harness();
  try {
    // Working fixture: every tool answers `--version`, docker's daemon
    // answers, and Xcode reports its version as the job user would see it.
    const working = measuredReport(toolBinDir(TOOL_SCRIPTS).env);
    assert.equal(working.container, true);
    assert.deepEqual(working.versions, {
      claude: "2.0.59", codex: "0.57.0", gh: "2.62.0", git: "2.47.1", node: "22.14.0",
    });
    assert.equal(working.clients.claude.version, "2.0.59", "existing client report preserved, plus its version");
    assert.equal(working.clients.codex.version, "0.57.0");
    assert.equal(working.clients.claude.state, "yes", "existing sign-in report preserved");
    assert.deepEqual(working.tools, ["browser"], "existing tool report preserved");
    assert.deepEqual(working.nodeReport, {
      contractVersion: "2.0.0",
      profile: { version: "1.0.0", status: "conforms", reason: null },
      capabilities: [
        { name: "os", version: "darwin-27.3.0" },
        { name: "arch", version: "arm64" },
        { name: "container", version: "24.0.7" },
        { name: "browser", version: null },
        { name: "xcode", version: "16.2" },
      ],
    });

    // Absent docker: no binary on PATH at all.
    const absentScripts = { ...TOOL_SCRIPTS };
    delete absentScripts.docker;
    const absent = measuredReport(toolBinDir(absentScripts).env);
    assert.equal(absent.container, false);
    assert.equal(absent.failures.container, "binary-not-found");
    assert.ok(!absent.nodeReport.capabilities.some((c) => c.name === "container"));

    // Unusable daemon: the binary exists but cannot reach a daemon.
    const unusable = measuredReport(toolBinDir({
      ...TOOL_SCRIPTS,
      docker: `echo "Cannot connect to the Docker daemon" >&2\nexit 1`,
    }).env);
    assert.equal(unusable.container, false);
    assert.equal(unusable.failures.container, "daemon-unavailable");
    assert.ok(!unusable.nodeReport.capabilities.some((c) => c.name === "container"));

    // Enrolment + heartbeat carry the measured report into fleet --json.
    const fleet = await enrolHeartbeatFleet(d, "node-measured-1", working);
    assert.deepEqual(validateFleetSnapshot(fleet), { ok: true, errors: [] });
    const node = fleet.nodes.find((n) => n.nodeId === "node-measured-1");
    assert.ok(node, "fleet snapshot carries the measured node");
    assert.equal(node.container, true);
    assert.deepEqual(node.versions, working.versions);
    assert.deepEqual(node.nodeReport, { ...working.nodeReport, nodeId: "node-measured-1" });
    assert.deepEqual(node.runtimeCapabilities.versions, working.versions);
    assert.deepEqual(node.runtimeCapabilities.tools, ["browser"]);
    assert.equal(node.runtimeCapabilities.clients.claude.version, "2.0.59");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("measured node report: marker text in probe stdout/stderr never reaches the report or fleet output; failures use fixed reasons", async () => {
  const STDOUT_MARKER = "MARKER_STDOUT_SECRET";
  const STDERR_MARKER = "MARKER_STDERR_SECRET";
  const GLUED_MARKER = "MARKERGLUEDSECRET";
  const root = tempRoot("node-report-markers");
  const { dispatcher: d } = harness();
  try {
    const report = measuredReport(toolBinDir({
      ...TOOL_SCRIPTS,
      claude: `if [ "$1" = "--version" ]; then echo "claude 2.0.59-${GLUED_MARKER}"; echo "${STDERR_MARKER}" >&2; exit 0; fi\necho "${STDERR_MARKER}" >&2\nexit 0`,
      gh: `echo "${STDOUT_MARKER}"; echo "${STDERR_MARKER}" >&2; exit 1`,
      git: `echo "${STDOUT_MARKER}"; exit 0`,
      docker: `if [ "$1" = "version" ] && [ "$2" = "--format" ]; then echo "24.0.7"; exit 0; fi\necho "${STDOUT_MARKER} Client: Docker version 99.0.0"; echo "${STDERR_MARKER}" >&2; exit 0`,
    }).env);

    // Only the normalized version token survives a chatty probe.
    assert.equal(report.versions.claude, "2.0.59");
    assert.equal(report.container, true);
    assert.deepEqual(
      report.nodeReport.capabilities.find((c) => c.name === "container"),
      { name: "container", version: "24.0.7" },
    );
    // Failing / versionless probes report fixed reasons, never raw output.
    assert.equal(report.versions.gh, null);
    assert.equal(report.versions.git, null);
    assert.equal(report.failures.gh, "probe-failed");
    assert.equal(report.failures.git, "version-unavailable");
    const FIXED = new Set(["binary-not-found", "daemon-unavailable", "probe-failed", "version-unavailable", "unsupported-profile"]);
    for (const reason of Object.values(report.failures ?? {})) assert.ok(FIXED.has(reason), reason);
    assert.ok(!JSON.stringify(report).includes(STDOUT_MARKER), "report carries no stdout marker");
    assert.ok(!JSON.stringify(report).includes(STDERR_MARKER), "report carries no stderr marker");
    assert.ok(!JSON.stringify(report).includes(GLUED_MARKER), "report carries no marker glued onto a version");
    // The sanitizer alone also strips markers smuggled into version fields.
    const sanitized = sanitizeRuntimeCapabilities({
      ...report,
      versions: { ...report.versions, gh: STDOUT_MARKER },
    });
    assert.equal(sanitized.versions.gh, null);
    assert.ok(!JSON.stringify(sanitized).includes(STDOUT_MARKER));

    // Neither the stored report nor fleet output contains the markers.
    const fleet = await enrolHeartbeatFleet(d, "node-markers-1", report);
    assert.deepEqual(validateFleetSnapshot(fleet), { ok: true, errors: [] });
    const fleetJson = JSON.stringify(fleet);
    assert.ok(!fleetJson.includes(STDOUT_MARKER), "fleet output carries no stdout marker");
    assert.ok(!fleetJson.includes(STDERR_MARKER), "fleet output carries no stderr marker");
    assert.ok(!fleetJson.includes(GLUED_MARKER), "fleet output carries no marker glued onto a version");
    const node = fleet.nodes.find((n) => n.nodeId === "node-markers-1");
    assert.equal(node.runtimeCapabilities.failures.gh, "probe-failed");

    // Defense in depth at the fleet projection itself: a node record
    // already poisoned with marker text in version/failure fields is
    // re-sanitized before it can be shown.
    const poisoned = buildFleetSnapshot({
      now: NOW,
      nodes: [{
        nodeId: "node-poison",
        state: "active",
        available: true,
        heartbeatAt: NOW,
        runtimeCapabilities: {
          ...report,
          versions: { ...report.versions, gh: STDOUT_MARKER },
          clients: { ...report.clients, claude: { ...report.clients.claude, version: STDERR_MARKER } },
          failures: { gh: STDOUT_MARKER },
          nodeReport: {
            ...report.nodeReport,
            capabilities: [
              { name: "os", version: STDOUT_MARKER },
              { name: "container", version: `${STDERR_MARKER} 24.0.7` },
            ],
          },
        },
      }],
    });
    assert.deepEqual(validateFleetSnapshot(poisoned), { ok: true, errors: [] });
    const poisonedJson = JSON.stringify(poisoned);
    assert.ok(!poisonedJson.includes(STDOUT_MARKER), "fleet projection strips stdout marker");
    assert.ok(!poisonedJson.includes(STDERR_MARKER), "fleet projection strips stderr marker");
    const poisonNode = poisoned.nodes[0];
    assert.equal(poisonNode.versions.gh, null);
    assert.deepEqual(poisonNode.nodeReport.capabilities, [
      { name: "os", version: null },
      { name: "container", version: "24.0.7" },
    ]);
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("measured node report: normalizeVersion bounds the suffix so glued marker text cannot ride a version token", () => {
  // Ordinary bounded suffixes survive.
  assert.equal(normalizeVersion("tool 1.2.3-beta.1"), "1.2.3-beta.1");
  assert.equal(normalizeVersion("tool 1.2.3+build.20240101"), "1.2.3+build.20240101");
  assert.equal(normalizeVersion("v22.14.0"), "22.14.0");
  // Marker text glued onto a version is dropped with the suffix: the
  // numeric core is kept, the alphanumeric payload never leaves.
  assert.equal(normalizeVersion("2.0.59-MARKERSECRET"), "2.0.59");
  const longSuffix = "2.0.59-" + "A".repeat(4096);
  const bounded = normalizeVersion(longSuffix);
  assert.equal(bounded, "2.0.59");
  assert.ok(bounded.length <= 64, "normalized token is length-bounded");
  // A many-segment suffix cannot smuggle payload either.
  assert.equal(normalizeVersion("1.2.3-" + "secretsegment.".repeat(20) + "x"), "1.2.3");
});

test("measured node report: a version probe that ignores SIGTERM is hard-killed at its timeout, not left hanging", () => {
  // Regression (PR #145 CI): the node-shutdown suite's fake claude
  // ignores SIGTERM, so the new `claude --version` startup probe wedged
  // node enrolment forever — execFileSync's timeout sends SIGTERM by
  // default, which such a binary simply ignores. The probe timeout
  // must be a hard bound. (`auth` still exits 0, like the real CLI
  // probe path and the shutdown fake.)
  const { env } = toolBinDir({
    claude: `if [ "$1" = "--version" ]; then trap '' TERM; while :; do :; done; fi\nexit 0`,
  });
  const startedAt = Date.now();
  const report = discoverLocalCapabilities({ env, probeTimeoutMs: 400 });
  const elapsedMs = Date.now() - startedAt;
  assert.ok(elapsedMs < 10_000, `discovery returned promptly (${elapsedMs}ms) despite a SIGTERM-ignoring probe`);
  assert.equal(report.versions.claude, null);
  assert.equal(report.failures.claude, "probe-failed");
});

// -- claim repository credentials (NOT-1936, A-2) -----------------------------

const CLAIM_REPO = "example-owner/example-repo";
const CLAIM_SHA = "c".repeat(40);
const CLAIM_EXACT_TOKEN = "github_pat_synthetic_exact_999";
const CLAIM_WILDCARD_TOKEN = "github_pat_synthetic_wildcard_888";
const REFUSED_TOKEN = "github_pat_synthetic_refused_777";
const CLASSIC_TOKEN = "ghp_synthetic_classic_666";
const CLAIM_NODE_LOGIN_TOKEN = "github_pat_synthetic_node_login_555";

function claimRepoJob(id) {
  const job = structuredClone(GOLDEN_VECTORS.deckEditJob);
  job.id = id;
  job.mode = "readonly";
  job.workspace = { repository: CLAIM_REPO, ref: "main", sha: CLAIM_SHA };
  delete job.result;
  return job;
}

function claimStubPull(completions, logs) {
  return {
    nodeId: "node-claim-1",
    async heartbeatNow() { return {}; },
    async claimNext() { return null; },
    async appendLog(record) { logs.push(record); return {}; },
    async appendArtifact() { return {}; },
    async complete(record) { completions.push(record); return { status: record.status }; },
    forgetRunning() {},
    start() {},
    stop() {},
  };
}

test("claim repository credential: missing, classic and refused matches each fail once naming the owner, with zero retries or node-login fallback", async (t) => {
  const root = tempRoot("claim-credential-refusals");
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const cases = [
    {
      name: "missing token",
      repositoryCredential: { pattern: "example-owner/*", token: null, refused: true },
      scanToken: null,
      expectGitCalls: 0,
      match: /owner example-owner is missing/,
    },
    {
      name: "classic token",
      repositoryCredential: { pattern: CLAIM_REPO, token: CLASSIC_TOKEN },
      scanToken: CLASSIC_TOKEN,
      expectGitCalls: 0,
      match: /owner example-owner is a classic/,
    },
    {
      name: "refused by git",
      repositoryCredential: { pattern: CLAIM_REPO, token: REFUSED_TOKEN },
      scanToken: REFUSED_TOKEN,
      expectGitCalls: 1,
      match: /example-owner\/example-repo/,
    },
  ];
  for (const [index, scenario] of cases.entries()) {
    await t.test(scenario.name, async () => {
      const workerScratch = join(root, `worker-${index}`);
      // The refused token is deliberately not a granted credential in
      // the fake remote, so git itself refuses it (401 shape).
      const fake = createFakeGit({
        refs: { [CLAIM_REPO]: { main: CLAIM_SHA } },
        credentials: {
          [CLAIM_NODE_LOGIN_TOKEN]: { repository: CLAIM_REPO, branches: ["main"], canPush: true },
        },
      });
      let ghCalls = 0;
      let adapterRuns = 0;
      const preparer = claimTestPreparer({ PATH: process.env.PATH }, {
        runGit: fake.runGit,
        ghTokenFor: async () => { ghCalls += 1; return CLAIM_NODE_LOGIN_TOKEN; },
      });
      // The node's run scratch lives under the fixture root; the
      // preparer's own scratch is cleaned by the preparer itself.
      const completions = [];
      const logs = [];
      const { adapter } = capturingAdapter(async () => { adapterRuns += 1; });
      const worker = createLocalWorker({
        pullNode: claimStubPull(completions, logs),
        adapter,
        workspacePreparer: preparer,
        scratchRoot: workerScratch,
      });
      const job = claimRepoJob(`job-claim-refused-${index}`);
      const outcome = await worker.runClaimed({
        jobId: job.id,
        attemptId: `attempt-claim-${index}`,
        fencingToken: 3,
        job,
        repositoryCredential: scenario.repositoryCredential,
      });
      // One named failure, exactly one completion, no launch. On a
      // tree without the fix the claim credential is ignored, the
      // node login is read, the adapter runs and the run completes —
      // this is the assertion that fails there.
      assert.equal(outcome.status, "failed", `${scenario.name} match must fail once naming the owner, got status=${outcome.status} reason=${outcome.reason} ghCalls=${ghCalls} adapterRuns=${adapterRuns}`);
      assert.equal(outcome.workspaceError.code, "workspace_auth_failed");
      assert.match(outcome.reason, scenario.match);
      assert.match(outcome.reason, /example-owner/, "the failure names the repository owner");
      assert.equal(completions.length, 1, "exactly one completion");
      assert.equal(completions[0].status, "failed");
      assert.equal(completions[0].reason, outcome.reason);
      assert.equal(adapterRuns, 0, "the client never launches");
      // Zero retries and zero fallback: the node login is never read,
      // git sees at most the single refused attempt presenting only
      // the claim token, and missing/classic matches never reach git.
      assert.equal(ghCalls, 0, "no fallback to the node login");
      assert.equal(fake.calls.length, scenario.expectGitCalls, `expected ${scenario.expectGitCalls} git call(s), got ${fake.calls.length}`);
      if (scenario.scanToken) {
        const presented = fake.calls.map((c) => c.env?.AGENT_RUNNER_JOB_GIT_TOKEN);
        assert.ok(presented.every((token) => token === scenario.scanToken), `only the claim token may be presented, got ${JSON.stringify(presented)}`);
        // The synthetic token is absent from the job outcome, the
        // completion handed to the dispatcher and the streamed logs.
        // (This pre-launch failure stages no transcript artifact; the
        // actual transcript.log scan lives in the dispatcher claim
        // test below, through the outbox.)
        const surfaces = JSON.stringify({ outcome, completions, logs });
        assert.ok(!surfaces.includes(scenario.scanToken), "the claim token must not appear in outcome, completion or logs");
      }
    });
  }
});

test("dispatcher claim carries only the matched repository credential, absent from the job row, events and transcript", async () => {
  const root = tempRoot("claim-credential-dispatcher");
  const workerScratch = join(root, "worker-scratch");
  // File-backed dispatcher so this test can scan the ACTUAL stored
  // job row and event rows in SQLite (not a status projection).
  const dbPath = join(root, "dispatcher.db");
  const { dispatcher: d, tick } = harness({ path: dbPath });
  const intervals = intervalCapture();
  const BRANCH = "runner/issue/session";
  const fake = createFakeGit({
    refs: { [CLAIM_REPO]: { [BRANCH]: CLAIM_SHA } },
    credentials: {
      [CLAIM_EXACT_TOKEN]: { repository: CLAIM_REPO, branches: [BRANCH], canPush: true },
    },
  });
  const presentedTokens = [];
  let ghCalls = 0;
  const preparer = claimTestPreparer({ PATH: process.env.PATH }, {
    ghTokenFor: async () => { ghCalls += 1; return CLAIM_NODE_LOGIN_TOKEN; },
    async runGit(argv, options) {
      presentedTokens.push(options?.env?.AGENT_RUNNER_JOB_GIT_TOKEN ?? null);
      return fake.runGit(argv, options);
    },
  });
  // The adapter writes the declared result into the prepared
  // checkout so the worker's outbox staging (below) can stage it,
  // exactly as a real client run would.
  const { adapter, state } = capturingAdapter(async (spec) => {
    writeFileSync(join(spec.workspaceRoot, "result.json"), `${JSON.stringify({ ok: true })}\n`);
  });
  // Recording outbox double: staging reads the source file bytes
  // exactly as a fenced outbox would, so the transcript scan below
  // covers the ACTUAL transcript.log artifact the worker writes and
  // stages (src/node.js writes join(runDir, "transcript.log") and
  // stages it as kind "transcript"), not a reconstruction from log
  // events in SQLite.
  const stagedArtifacts = [];
  const outbox = {
    async stage({ jobId, kind, sourcePath, mediaType, resultFileName }) {
      const bytes = readFileSync(sourcePath, "utf8");
      stagedArtifacts.push({ jobId, kind, sourcePath, mediaType, resultFileName, bytes });
      return { stagedRef: `outbox:${jobId}:${kind}`, mediaType, sizeBytes: Buffer.byteLength(bytes) };
    },
    async inspect() { return { status: "staged", artifacts: [] }; },
    async publish() { return { status: "published" }; },
  };
  try {
    // Seeding exists only on the fixed tree. On a pre-fix tree the
    // store is absent, so the claim below carries no repository
    // credential and the claim assertions fail behaviorally (the
    // defect), before any preparer/export assertion can mask it.
    if (typeof d.setRepositoryCredential === "function") {
      d.setRepositoryCredential({ pattern: "example-owner/*", token: CLAIM_WILDCARD_TOKEN });
      d.setRepositoryCredential({ pattern: CLAIM_REPO, token: CLAIM_EXACT_TOKEN });
    }
    const { pull, worker } = await setupWorker({
      dispatcher: d, intervals, adapter, workspacePreparer: preparer,
      workspaces: [root], scratchRoot: workerScratch, outbox,
    });
    // Capture every log record the worker streams to the dispatcher,
    // so the final scan covers the worker's log surface directly
    // (not only the events later read back through the dispatcher).
    const capturedLogs = [];
    const originalAppendLog = d.appendLog.bind(d);
    d.appendLog = async (record) => { capturedLogs.push(record); return originalAppendLog(record); };
    const job = makeJob("job-claim-dispatch-1", "idem-claim-dispatch-1", join(root, "ws"));
    delete job.resumeSessionId;
    job.workspace = { repository: CLAIM_REPO, ref: BRANCH, sha: CLAIM_SHA };
    const submitted = await d.submit({
      principal: OWNER,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
      job,
    });
    assert.ok(!JSON.stringify(submitted).includes(CLAIM_EXACT_TOKEN), "submit/record carries no repository token");
    tick(5_000);

    const claim = await pull.claimNext();
    assert.ok(claim, "the node claims the repository job");
    // Deliver only the match: the exact grant, not the wildcard. On
    // a tree without the fix there is no match on the claim at all.
    assert.equal(claim.repositoryCredential?.pattern, CLAIM_REPO, `claim must carry the exact-match pattern, got ${JSON.stringify(claim.repositoryCredential ?? null)}`);
    assert.equal(claim.repositoryCredential?.token, CLAIM_EXACT_TOKEN, "claim must carry the exact grant token");
    // The token is absent from the carried job, the claim snapshot,
    // and every stored-job surface read back through the dispatcher.
    assert.ok(!JSON.stringify(claim.job).includes(CLAIM_EXACT_TOKEN), "claim job carries no token");
    assert.ok(!JSON.stringify(claim.snapshot).includes(CLAIM_EXACT_TOKEN), "claim snapshot carries no token");
    const stored = await d.status({ principal: OWNER, jobId: job.id });
    assert.ok(!JSON.stringify(stored).includes(CLAIM_EXACT_TOKEN), "status projection carries no token");
    assert.ok(!JSON.stringify(stored).includes(CLAIM_WILDCARD_TOKEN), "status projection carries no other grant");

    const outcome = await worker.runClaimed(claim);
    assert.equal(outcome.status, "completed", `matched claim must complete in the prepared checkout, got status=${outcome.status} reason=${outcome.reason}`);
    assert.equal(state.runs, 1, "adapter ran once in the prepared checkout");
    assert.equal(ghCalls, 0, "matched claim never reads the node login");
    assert.ok(presentedTokens.length >= 1);
    assert.ok(presentedTokens.every((token) => token === CLAIM_EXACT_TOKEN), `only the exact grant presented to git, got ${JSON.stringify(presentedTokens)}`);

    // Zero-hit scan of the ACTUAL stored surfaces, read back from
    // the dispatcher's SQLite file (not status/event projections):
    // the jobs row, every events row and the worker's streamed log
    // records — plus, below, the actual transcript artifact file.
    const read = await d.readEvents({ principal: OWNER, jobId: job.id, afterSeq: 0 });
    assert.ok(!JSON.stringify(read).includes(CLAIM_EXACT_TOKEN), "events projection carries no token");
    const finalStatus = await d.status({ principal: OWNER, jobId: job.id });
    assert.ok(!JSON.stringify(finalStatus).includes(CLAIM_EXACT_TOKEN), "final status carries no token");

    const { DatabaseSync } = createRequire(import.meta.url)("node:sqlite");
    const reader = new DatabaseSync(dbPath);
    let jobRow;
    let eventRows;
    try {
      jobRow = reader.prepare("SELECT * FROM jobs WHERE job_id = ?").get(job.id);
      eventRows = reader.prepare("SELECT * FROM events WHERE job_id = ? ORDER BY seq").all(job.id);
    } finally {
      reader.close();
    }
    assert.ok(jobRow, "the actual stored job row exists in SQLite");
    const jobRowJson = JSON.stringify(jobRow);
    // Non-vacuous: the row really is this job (its stored job_json
    // names the repository), yet carries neither token.
    assert.ok(jobRowJson.includes(CLAIM_REPO), "stored job row corpus is the claimed job (non-vacuous scan)");
    assert.ok(!jobRowJson.includes(CLAIM_EXACT_TOKEN), "stored job row carries no exact token");
    assert.ok(!jobRowJson.includes(CLAIM_WILDCARD_TOKEN), "stored job row carries no wildcard token");

    assert.ok(eventRows.length > 0, "stored event rows exist (non-vacuous scan)");
    const eventsJson = JSON.stringify(eventRows);
    assert.ok(eventsJson.includes(CLAIM_REPO), "stored events corpus is this job's stream (non-vacuous scan)");
    assert.ok(!eventsJson.includes(CLAIM_EXACT_TOKEN), "stored events carry no exact token");
    assert.ok(!eventsJson.includes(CLAIM_WILDCARD_TOKEN), "stored events carry no wildcard token");

    assert.ok(capturedLogs.length > 0, "worker streamed log records were captured (non-vacuous scan)");
    const logsJson = JSON.stringify(capturedLogs);
    assert.ok(!logsJson.includes(CLAIM_EXACT_TOKEN), "streamed logs carry no exact token");
    assert.ok(!logsJson.includes(CLAIM_WILDCARD_TOKEN), "streamed logs carry no wildcard token");

    // The ACTUAL transcript artifact: during outbox staging the
    // worker wrote transcript.log under its per-run scratch dir and
    // staged it through the outbox above, which read that file's
    // bytes at stage time. Scan those staged file bytes — not a
    // reconstruction from SQLite log events.
    const transcriptStages = stagedArtifacts.filter((s) => s.kind === "transcript");
    assert.equal(transcriptStages.length, 1, `exactly one transcript artifact staged, got ${transcriptStages.length}`);
    const [transcriptStage] = transcriptStages;
    assert.equal(transcriptStage.jobId, job.id, "transcript artifact is this job's");
    assert.ok(
      transcriptStage.sourcePath.endsWith(join("transcript.log")),
      `transcript staged from the worker's transcript.log file, got ${transcriptStage.sourcePath}`,
    );
    const transcript = transcriptStage.bytes;
    assert.ok(transcript.length > 0, "transcript artifact is non-empty (non-vacuous scan)");
    assert.ok(transcript.includes(CLAIM_REPO), "transcript artifact corpus is this run's stream (non-vacuous scan)");
    assert.ok(!transcript.includes(CLAIM_EXACT_TOKEN), "transcript artifact carries no exact token");
    assert.ok(!transcript.includes(CLAIM_WILDCARD_TOKEN), "transcript artifact carries no wildcard token");
    assert.ok(!transcript.includes(CLAIM_NODE_LOGIN_TOKEN), "transcript artifact carries no node-login token");
    assert.ok(!JSON.stringify(outcome).includes(CLAIM_EXACT_TOKEN), "outcome carries no token");
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// NOT-1936 repair: a credential-store lookup that throws must fail
// the claim with a sanitized cause naming the owner — never be
// treated as "no match" (which would send the node to its login).
// Base-API only: createJobDispatcher + claimNext exist on the old
// tree (the injected store option is ignored there), so that tree
// fails here behaviorally — the claim succeeds with no credential —
// instead of at module load. The store's error message deliberately
// embeds the synthetic token to prove it never surfaces.
test("repository credential lookup failure fails the claim sanitized naming the owner, with no fallback claim", async () => {
  const root = tempRoot("claim-credential-lookup-failure");
  let t = NOW;
  let n = 0;
  const POLLUTED_TOKEN = "github_pat_synthetic_lookup_pollution_000";
  const d = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
    repositoryCredentialStore: {
      resolveForRepository() {
        const error = new Error(`store exploded with ${POLLUTED_TOKEN} inside`);
        error.code = "store_unavailable";
        throw error;
      },
    },
  });
  seedDeckKey(d, GOLDEN_VECTORS.deckEditJob.deckId);
  try {
    const intervals = intervalCapture();
    const token = await d.createEnrolmentToken({ nodeId: "node-lookup-1" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-lookup-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        capacity: { totalWeight: 10, availableWeight: 10 },
        labels: { host: "vps" },
        os: "linux/x64",
        runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
      },
      snapshot: () => ({ capacity: { totalWeight: 10, availableWeight: 10 }, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES }),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    const job = makeJob("job-claim-lookup-1", "idem-claim-lookup-1", join(root, "ws"));
    delete job.resumeSessionId;
    job.workspace = { repository: CLAIM_REPO, ref: "main", sha: CLAIM_SHA };
    await d.submit({ principal: OWNER, grant: structuredClone(GOLDEN_VECTORS.deckEditGrant), job });
    t += 5_000;
    await assert.rejects(
      pull.claimNext(),
      (error) => {
        assert.equal(error.code, "repository_credential_lookup_failed");
        assert.match(error.message, /owner example-owner/, "the claim failure names the repository owner");
        assert.match(error.message, /store_unavailable/, "the sanitized cause carries the store error code");
        assert.ok(!error.message.includes(POLLUTED_TOKEN), "the claim failure never echoes the polluted store message");
        return true;
      },
    );
    // Rolled back: no attempt was burned and no fallback claim was
    // delivered — the job is still queued for a later claim.
    const status = await d.status({ principal: OWNER, jobId: job.id });
    assert.equal(status.status, "queued", `job stays queued after the failed claim, got ${status.status}: ${status.reason}`);
    if (typeof d.hasRepositoryCredential === "function") {
      assert.throws(
        () => d.hasRepositoryCredential(CLAIM_REPO),
        (error) => error.code === "repository_credential_lookup_failed" && !error.message.includes(POLLUTED_TOKEN),
      );
    }
  } finally {
    d.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// NOT-1936 repair: a credential refused by git during PUSH (the
// clone succeeds, the adapter runs, the publish push is refused)
// fails the completed edit as workspace_auth_failed naming the
// owner — once, with no retry and no node-login fallback.
test("claim repository credential refused during push fails once as workspace_auth_failed naming the owner", async (t) => {
  const root = tempRoot("claim-credential-push-refused");
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const BRANCH = "runner/issue/session";
  const fake = createFakeGit({
    refs: { [CLAIM_REPO]: { [BRANCH]: CLAIM_SHA } },
    credentials: {
      [CLAIM_EXACT_TOKEN]: { repository: CLAIM_REPO, branches: ["main"], canPush: true },
      [CLAIM_NODE_LOGIN_TOKEN]: { repository: CLAIM_REPO, branches: [BRANCH], canPush: true },
    },
  });
  let ghCalls = 0;
  const preparer = claimTestPreparer({ PATH: process.env.PATH }, {
    runGit: fake.runGit,
    ghTokenFor: async () => { ghCalls += 1; return CLAIM_NODE_LOGIN_TOKEN; },
  });
  const completions = [];
  const logs = [];
  const { adapter, state } = capturingAdapter(async () => {});
  const worker = createLocalWorker({
    pullNode: claimStubPull(completions, logs),
    adapter,
    workspacePreparer: preparer,
    scratchRoot: join(root, "worker-scratch"),
  });
  const job = claimRepoJob("job-claim-push-refused");
  job.mode = "edit";
  job.workspace = { repository: CLAIM_REPO, ref: BRANCH, sha: CLAIM_SHA };
  delete job.result;
  const outcome = await worker.runClaimed({
    jobId: job.id,
    attemptId: "attempt-claim-push-refused",
    fencingToken: 3,
    job,
    repositoryCredential: { pattern: CLAIM_REPO, token: CLAIM_EXACT_TOKEN },
  });
  // On a tree without the fix the node login (which the fake remote
  // grants a push) is used instead and the run completes — the
  // behavioral defect this assertion catches there.
  assert.equal(outcome.status, "failed", `refused push must fail once as workspace_auth_failed, got status=${outcome.status} reason=${outcome.reason} ghCalls=${ghCalls}`);
  assert.equal(state.runs, 1, "the adapter ran once; only the publish push was refused");
  assert.match(outcome.reason, /^workspace_auth_failed: /, `push refusal must fail as workspace_auth_failed, got ${outcome.reason}`);
  assert.match(outcome.reason, /example-owner/, "the push refusal names the repository owner");
  assert.equal(completions.length, 1, "exactly one completion");
  assert.equal(completions[0].status, "failed");
  assert.equal(completions[0].reason, outcome.reason);
  assert.equal(ghCalls, 0, "no fallback to the node login");
  const pushAttempts = fake.calls.filter((c) => c.argv.includes("push")).length;
  assert.equal(pushAttempts, 1, "exactly one refused push attempt, no retry");
  const surfaces = JSON.stringify({ outcome, completions, logs });
  assert.ok(!surfaces.includes(CLAIM_EXACT_TOKEN), "the claim token appears in no outcome, completion or log");
});

test("NOT-2007: heartbeats keep leaving every 100ms while a really-blocking capability check runs (scaled 50s/15s)", { timeout: 120_000 }, async () => {
  // Real node service, real discovery probes against fake CLI commands
  // that really sleep (0.2s per invocation, ~8s per discovery round of
  // ~40 probes: the 50s check scaled against the 100ms heartbeat scaled
  // from 15s). Scaled small enough that on the pre-fix tree the setup
  // gates and the 3s observation window still complete well inside the
  // test timeout, so the pre-fix failure surfaces as the heartbeat
  // count/gap assertions below — not as a test timeout in setup.
  // On the pre-fix tree the discovery round runs synchronously inside
  // the heartbeat snapshot, so heartbeats gap by the whole round; with
  // the check in a worker they keep leaving on cadence carrying the
  // last finished report.
  const root = mkdtempSync(join(tmpdir(), "agent-runner-slow-check-"));
  const binDir = join(root, "bin");
  const homeDir = join(root, "home");
  mkdirSync(binDir, { recursive: true });
  mkdirSync(homeDir, { recursive: true });
  const countFile = join(root, "checks.count");
  const script = [
    "#!/bin/sh",
    'printf x >> "$FAKE_CHECK_COUNT"',
    'sleep "$FAKE_CHECK_SLEEP"',
    'if [ "$1" = "--version" ]; then echo "9.9.9"; exit 0; fi',
    'case "$*" in',
    '  *"auth status --json"*) echo \'{"account_id":"acct-1","planType":"max"}\'; exit 0 ;;',
    '  *"status --format json"*) echo \'{"hasAccessToken":true,"user":{"id":"u1"}}\'; exit 0 ;;',
    "esac",
    "exit 0",
    "",
  ].join("\n");
  for (const name of ["claude", "codex", "cursor-agent", "gh", "git", "node", "muse"]) {
    const path = join(binDir, name);
    writeFileSync(path, script);
    chmodSync(path, 0o755);
  }
  const countNow = () => {
    try { return readFileSync(countFile, "utf8").length; } catch { return 0; }
  };
  const until = async (check, label, timeoutMs = 60_000) => {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const value = await check();
      if (value) return value;
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  };
  const dispatcherState = join(root, "dispatcher-state");
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: dispatcherState,
    log: () => {},
    wakeHook: null,
    sweepIntervalMs: 300_000,
    dispatcherHost: process.platform === "darwin" ? "mac" : "vps",
  });
  const d = service.dispatcher;
  const beats = [];
  const originalHeartbeat = d.heartbeatNode.bind(d);
  d.heartbeatNode = async (args) => {
    beats.push({ at: Date.now(), caps: args.runtimeCapabilities ?? null });
    return originalHeartbeat(args);
  };
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const budget = createLinuxBudget();
    const launcher = {
      async launch() { throw new Error("no jobs in this test"); },
    };
    nodePromise = runNodeService({
      name: "node-slow-check",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "node-state"),
      workspaces: [root],
      pollMs: 25,
      heartbeatIntervalMs: 100,
      budget,
      launcher,
      capabilityProbeIntervalMs: 800,
      env: {
        PATH: `${binDir}:/usr/bin:/bin`,
        HOME: homeDir,
        FAKE_CHECK_SLEEP: "0.2",
        FAKE_CHECK_COUNT: countFile,
        AGENT_RUNNER_ADMIN_TOKEN: readFileSync(join(dispatcherState, "admin-token"), "utf8").trim(),
      },
      signal: controller.signal,
      log: () => {},
    });
    nodePromise.catch(() => {});
    await until(async () => {
      const node = await d.getNode({ nodeId: "node-slow-check" }).catch(() => null);
      return node?.runtimeCapabilities?.clients?.claude?.state === "yes" ? node : null;
    }, "node to enrol reporting claude yes");
    // Enrolment precedes the startup profile check and the first
    // heartbeat; wait for that first beat so the measurement window
    // starts once the pull loop is heartbeating. (A single beat, not
    // several: on a tree where the check blocks the heartbeat thread
    // a multi-beat gate would time out in setup and hide the defect
    // this test measures — the count/gap assertions below fail first.)
    await until(() => beats.length >= 1, "first heartbeat flowing");

    // Wait for a fresh background discovery round to be under way
    // (several probe invocations after the reset), then observe
    // heartbeats for 3s of that round: cadence 100ms, round ~5.6s.
    beats.length = 0;
    const countAtReset = countNow();
    await until(() => countNow() > countAtReset + 4, "background discovery round to start");
    const windowStart = Date.now();
    await new Promise((resolve) => setTimeout(resolve, 3_000));
    const windowBeats = beats.filter((beat) => beat.at >= windowStart);
    // 100ms cadence over a 3s window is ~30 beats: require at least 25
    // (at most a few missed) and no gap over 400ms (at most ~3 missed
    // in a row), so the assertion cannot pass on a cadence that has
    // slipped to a fraction of the scheduled rate.
    assert.ok(windowBeats.length >= 25, `expected ~30 heartbeats during the blocking check, got ${windowBeats.length}`);
    let maxGap = 0;
    for (let i = 1; i < windowBeats.length; i += 1) {
      maxGap = Math.max(maxGap, windowBeats[i].at - windowBeats[i - 1].at);
    }
    assert.ok(maxGap < 400, `heartbeat gap during the blocking check was ${maxGap}ms (cadence 100ms)`);
    assert.ok(
      windowBeats.every((beat) => beat.caps?.clients?.claude?.state === "yes"),
      "heartbeats during the check carry the last finished capability report",
    );
  } finally {
    controller.abort();
    if (nodePromise !== null) {
      await Promise.race([
        nodePromise.catch(() => {}),
        new Promise((resolve) => setTimeout(resolve, 15_000)),
      ]);
    }
    // Let any in-flight worker check finish so no thread outlives the test.
    const deadline = Date.now() + 20_000;
    let lastCount = countNow();
    let stableSince = Date.now();
    while (Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 250));
      const current = countNow();
      if (current !== lastCount) { lastCount = current; stableSince = Date.now(); }
      else if (Date.now() - stableSince > 1_500) break;
    }
    await service.close().catch(() => {});
    rmSync(root, { recursive: true, force: true });
  }
});

// NOT-2007 repair: a failed startup heartbeat through the real node
// service logs exactly one heartbeat-failed line (with time,
// duration, blocked time and error). The startup retry loop in
// runNodeService must not add a second, shorter line for the same
// heartbeat — heartbeatNow already logged the detailed one.
test("NOT-2007: a failed startup heartbeat logs exactly one heartbeat-failed line through runNodeService", { timeout: 120_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-startup-heartbeat-"));
  const binDir = join(root, "bin");
  const homeDir = join(root, "home");
  mkdirSync(binDir, { recursive: true });
  mkdirSync(homeDir, { recursive: true });
  const script = [
    "#!/bin/sh",
    'if [ "$1" = "--version" ]; then echo "9.9.9"; exit 0; fi',
    'case "$*" in',
    '  *"auth status --json"*) echo \'{"account_id":"acct-1","planType":"max"}\'; exit 0 ;;',
    '  *"status --format json"*) echo \'{"hasAccessToken":true,"user":{"id":"u1"}}\'; exit 0 ;;',
    "esac",
    "exit 0",
    "",
  ].join("\n");
  for (const name of ["claude", "codex", "cursor-agent", "gh", "git", "node", "muse"]) {
    const path = join(binDir, name);
    writeFileSync(path, script);
    chmodSync(path, 0o755);
  }
  const dispatcherState = join(root, "dispatcher-state");
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: dispatcherState,
    log: () => {},
    wakeHook: null,
    sweepIntervalMs: 300_000,
    dispatcherHost: process.platform === "darwin" ? "mac" : "vps",
  });
  const d = service.dispatcher;
  let heartbeatCalls = 0;
  const originalHeartbeat = d.heartbeatNode.bind(d);
  d.heartbeatNode = async (args) => {
    heartbeatCalls += 1;
    if (heartbeatCalls === 1) throw new Error("startup-boom");
    return originalHeartbeat(args);
  };
  const lines = [];
  const controller = new AbortController();
  let nodePromise = null;
  try {
    nodePromise = runNodeService({
      name: "node-startup-heartbeat",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "node-state"),
      workspaces: [root],
      pollMs: 25,
      heartbeatIntervalMs: 100,
      budget: createLinuxBudget(),
      launcher: {
        async launch() { throw new Error("no jobs in this test"); },
      },
      env: {
        PATH: `${binDir}:/usr/bin:/bin`,
        HOME: homeDir,
        AGENT_RUNNER_ADMIN_TOKEN: readFileSync(join(dispatcherState, "admin-token"), "utf8").trim(),
      },
      signal: controller.signal,
      log: (line) => lines.push(String(line)),
    });
    nodePromise.catch(() => {});
    // The startup loop retries after 5s; the retry succeeds and the
    // node logs that it is pulling. Wait for that, then stop.
    const deadline = Date.now() + 60_000;
    while (!lines.some((line) => line.includes("pulling from"))) {
      if (Date.now() > deadline) throw new Error(`timed out waiting for startup retry to succeed; lines: ${lines.join(" | ")}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    const failed = lines.filter((line) => line.includes("heartbeat failed"));
    assert.equal(failed.length, 1, `exactly one heartbeat-failed line for the failed startup heartbeat, got: ${lines.join(" | ")}`);
    assert.match(failed[0], /heartbeat failed at \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z durationMs=\d+ blockedMs=\d+ error=startup-boom/);
    assert.equal(
      lines.filter((line) => line.includes("first heartbeat failed")).length,
      0,
      `no second startup heartbeat line, got: ${lines.join(" | ")}`,
    );
  } finally {
    controller.abort();
    if (nodePromise !== null) {
      await Promise.race([
        nodePromise.catch(() => {}),
        new Promise((resolve) => setTimeout(resolve, 15_000)),
      ]);
    }
    await service.close().catch(() => {});
    rmSync(root, { recursive: true, force: true });
  }
});
