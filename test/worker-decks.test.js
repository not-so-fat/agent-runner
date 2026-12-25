// Shared worker-deck approvals (NOT-1485): dispatcher policy, local CLI,
// atomic import/export, managed grant binding, scoped read and
// transactional enforcement at admission and claim.
//
// Deterministic cases on doubles/virtual time only: file-backed SQLite
// dispatchers/stores, no live service calls.

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile, execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  GOLDEN_VECTORS,
  PROTOCOL_VERSION,
  createLeaderGrant,
} from "../src/protocol.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import {
  WorkerDeckError,
  WorkerDeckStore,
  createWorkerDeckStore,
  parseDeckCatalog,
} from "../src/worker-decks.js";
import { createGrantStore } from "../src/grants.js";
import { createOwnerRpcHandler, createRunnerHttpServer } from "../src/http.js";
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

const NOW = 1_700_000_000_000;

const LEADER = { id: "11111111-1111-4111-8111-111111111111", name: "leader" };
const PLANNER = { id: "22222222-2222-4222-8222-222222222222", name: "planner" };
const EXTRA = { id: "33333333-3333-4333-8333-333333333333", name: "extra" };
const THIRD = { id: "44444444-4444-4444-8444-444444444444", name: "third" };
const DORMANT = { id: "55555555-5555-4555-8555-555555555555", name: "dormant" };
const REUSED_PLANNER = { id: "66666666-6666-4666-8666-666666666666", name: "planner" };
const STANDALONE_DECK = GOLDEN_VECTORS.deckEditJob.deckId;

function tempDir() {
  return mkdtempSync(join(tmpdir(), "agent-runner-worker-decks-"));
}

function harness(path = ":memory:") {
  let n = 0;
  const dispatcher = createJobDispatcher({
    path,
    now: () => NOW,
    idGenerator: () => `id-${++n}`,
  });
  seedDeckKey(dispatcher, [LEADER.id, PLANNER.id, EXTRA.id, THIRD.id, DORMANT.id, REUSED_PLANNER.id, STANDALONE_DECK]);
  return dispatcher;
}

function leaderGrant(name, deckIds, callerDeckId) {
  return createLeaderGrant(name, {
    reference: `ref-${name}`,
    deckIds,
    ...(callerDeckId ? { callerDeckId } : {}),
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now: () => NOW,
  });
}

function submitJob(id, deckId) {
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: "edit",
    deckId,
    workspace: { path: GOLDEN_VECTORS.deckEditJob.workspace.path },
    prompt: `job ${id}`,
    wakeTarget: `wake-${id}`,
  };
}

const isJobCode = (code) => (error) => error instanceof JobError && error.code === code;
const isStoreCode = (code) => (error) => error instanceof WorkerDeckError && error.code === code;

async function enroll(dispatcher) {
  await dispatcher.enrollNode({
    nodeId: "node-1",
    capabilities: ["read", "write"],
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
}

// ---------------------------------------------------------------------------
// Criterion 1: show / replace / clear persist caller-first arrays; invalid
// targets, stale revisions and missing rows fail closed.
// ---------------------------------------------------------------------------

test("show, replace and clear persist ordered caller-first {id,name} arrays across restart", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  try {
    const store = createWorkerDeckStore({ path: dbPath, now: () => NOW });
    // Replace deduplicates by UUID, preserving first-seen order.
    const replaced = store.replace({ caller: LEADER, workers: [PLANNER, EXTRA, PLANNER] });
    assert.deepEqual(replaced.decks, [LEADER, PLANNER, EXTRA]);
    assert.equal(replaced.revision, 1);
    store.close();

    // Restart: a fresh store on the same file sees the same policy.
    const reopened = createWorkerDeckStore({ path: dbPath, now: () => NOW });
    const shown = reopened.show({ callerId: LEADER.id });
    assert.deepEqual(shown.decks, [LEADER, PLANNER, EXTRA]);
    assert.equal(shown.revision, 1);

    // Clear is an explicit empty worker list: the row survives (self-only)
    // and clearing again still shows [caller], never a missing-row error.
    const cleared = reopened.replace({ caller: LEADER, workers: [] });
    assert.deepEqual(cleared.decks, [LEADER]);
    assert.equal(cleared.revision, 2);
    reopened.close();

    const again = createWorkerDeckStore({ path: dbPath, now: () => NOW });
    assert.deepEqual(again.show({ callerId: LEADER.id }).decks, [LEADER]);
    again.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("invalid targets, stale revisions and missing migrated rows fail closed without writing", () => {
  const store = createWorkerDeckStore({ path: ":memory:", now: () => NOW });
  try {
    // A missing (never initialized or migrated) row is an error, not [].
    assert.throws(() => store.show({ callerId: LEADER.id }), isStoreCode("worker_deck_policy_missing"));

    // Self as an explicit worker target is rejected before writing.
    assert.throws(
      () => store.replace({ caller: LEADER, workers: [LEADER] }),
      isStoreCode("worker_deck_self_target"),
    );
    assert.throws(() => store.show({ callerId: LEADER.id }), isStoreCode("worker_deck_policy_missing"));

    // Non-UUID / non-pair worker entries are rejected before writing.
    assert.throws(
      () => store.replace({ caller: LEADER, workers: [{ id: "planner", name: "planner" }] }),
      isStoreCode("validation"),
    );
    assert.throws(() => store.show({ callerId: LEADER.id }), isStoreCode("worker_deck_policy_missing"));

    // Explicit self-only initialization, then a revision-CAS replace.
    const initialized = store.init({ caller: LEADER });
    assert.deepEqual(initialized.decks, [LEADER]);
    assert.equal(initialized.revision, 1);
    // Re-initializing an existing caller is inert.
    assert.equal(store.init({ caller: LEADER }).revision, 1);

    assert.throws(
      () => store.replace({ caller: LEADER, workers: [PLANNER], expectedRevision: 99 }),
      isStoreCode("worker_deck_revision_conflict"),
    );
    // The stale write stored nothing.
    assert.deepEqual(store.show({ callerId: LEADER.id }).decks, [LEADER]);

    const replaced = store.replace({ caller: LEADER, workers: [PLANNER], expectedRevision: 1 });
    assert.equal(replaced.revision, 2);
    assert.deepEqual(replaced.decks, [LEADER, PLANNER]);
  } finally {
    store.close();
  }
});

test("agent-runner worker-decks CLI: replace, show --json, clear, missing row and catalog names", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const bin = fileURLToPath(new URL("../bin/agent-runner.js", import.meta.url));
  const run = (args) => execFileSync(process.execPath, [bin, "worker-decks", ...args, "--db", dbPath], {
    encoding: "utf8",
    env: { ...process.env, AGENT_RUNNER_STATE_DIR: dir },
  });
  const runFail = (args) => {
    try {
      execFileSync(process.execPath, [bin, "worker-decks", ...args, "--db", dbPath], {
        encoding: "utf8",
        env: { ...process.env, AGENT_RUNNER_STATE_DIR: dir },
        stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (error) {
      return { status: error.status, stderr: String(error.stderr ?? "") };
    }
    throw new Error("expected worker-decks to fail");
  };
  try {
    // Show of a missing row fails closed.
    const missing = runFail([LEADER.id]);
    assert.equal(missing.status, 1);
    assert.match(missing.stderr, /worker_deck_policy_missing/);

    // Replace with validated name=UUID pairs; output is the caller-first array.
    const replaced = JSON.parse(run([`${LEADER.name}=${LEADER.id}`, `${PLANNER.name}=${PLANNER.id}`, `${EXTRA.name}=${EXTRA.id}`]));
    assert.deepEqual(replaced, [LEADER, PLANNER, EXTRA]);

    const shown = JSON.parse(run([LEADER.id, "--json"]));
    assert.deepEqual(shown, [LEADER, PLANNER, EXTRA]);

    // Names resolve through the versioned catalog fixture; an ambiguous
    // catalog (one name, two UUIDs) is rejected.
    const catalogPath = fileURLToPath(new URL("./fixtures/worker-decks/catalog.json", import.meta.url));
    const byName = JSON.parse(run(["leader", "planner", "--catalog", catalogPath]));
    assert.deepEqual(byName, [LEADER, PLANNER]);
    const ambiguousPath = join(dir, "ambiguous.json");
    writeFileSync(ambiguousPath, JSON.stringify([{ id: PLANNER.id, name: "planner" }, { id: REUSED_PLANNER.id, name: "planner" }]));
    const ambiguous = runFail(["leader", "planner", "--catalog", ambiguousPath]);
    assert.match(ambiguous.stderr, /worker_deck_ambiguous/);

    // --clear persists self-only.
    const cleared = JSON.parse(run([LEADER.id, "--clear"]));
    assert.deepEqual(cleared, [LEADER]);
    assert.deepEqual(JSON.parse(run([LEADER.id, "--json"])), [LEADER]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// Criterion 2: two grants share policy; a third caller cannot use the same
// deck key; clear blocks stale admissions and queued claims while self,
// standalone grants and running sessions survive.
// ---------------------------------------------------------------------------

test("two bound grants share caller policy, a third caller is refused despite the planner key, and clear blocks stale work", async () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const dispatcher = harness(dbPath);
  try {
    const policies = dispatcher.workerDecks;
    policies.init({ caller: LEADER });
    policies.replace({ caller: LEADER, workers: [PLANNER] });
    policies.init({ caller: THIRD });

    const personal = leaderGrant("personal", [LEADER.id, PLANNER.id], LEADER.id);
    const other = leaderGrant("other", [LEADER.id, PLANNER.id], LEADER.id);
    const third = leaderGrant("third", [THIRD.id, PLANNER.id], THIRD.id);

    // Both leaders bound to the shared caller can submit to planner by UUID.
    const a = await dispatcher.submit({
      principal: { ownerId: "leader:personal" }, job: submitJob("job-shared-a", PLANNER.id), grant: personal,
    });
    assert.equal(a.status, "queued");
    const b = await dispatcher.submit({
      principal: { ownerId: "leader:other" }, job: submitJob("job-shared-b", PLANNER.id), grant: other,
    });
    assert.equal(b.status, "queued");

    // The third caller holds the same planner deck key in Runner (seeded
    // above) and a grant listing planner, but its caller policy is
    // self-only: admission fails and stores nothing.
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:third" }, job: submitJob("job-third", PLANNER.id), grant: third,
      }),
      isJobCode("worker_deck_not_approved"),
    );
    assert.equal((await dispatcher.list({ principal: { ownerId: "leader:third" } })).length, 0);

    // Running sessions survive a clear: claim job A, then clear, then the
    // fenced worker write for the running job still lands.
    await enroll(dispatcher);
    const claimA = await dispatcher.claimNext({ nodeId: "node-1" });
    assert.equal(claimA.jobId, "job-shared-a");
    policies.replace({ caller: LEADER, workers: [] });

    const logged = await dispatcher.appendLog({
      jobId: claimA.jobId,
      nodeId: "node-1",
      attemptId: claimA.attemptId,
      fencingToken: claimA.fencingToken,
      stream: "stdout",
      text: "still running after clear\n",
    });
    assert.equal(logged.event.kind, "log");

    // Stale UUID admissions fail even though the presented (pre-clear)
    // grants still list planner.
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:personal" }, job: submitJob("job-stale", PLANNER.id), grant: personal,
      }),
      isJobCode("worker_deck_not_approved"),
    );

    // The queued job B is blocked at claim (not claimed, stays queued);
    // a self job submitted after the clear is claimed instead.
    const selfJob = await dispatcher.submit({
      principal: { ownerId: "leader:other" }, job: submitJob("job-self", LEADER.id), grant: other,
    });
    assert.equal(selfJob.status, "queued");
    // The self grant must list the caller deck: other's grant lists
    // [leader, planner], and leader is the caller itself.
    const claimSelf = await dispatcher.claimNext({ nodeId: "node-1" });
    assert.equal(claimSelf.jobId, "job-self");
    const bAfter = await dispatcher.status({ principal: { ownerId: "leader:other" }, jobId: "job-shared-b" });
    assert.equal(bAfter.status, "queued");
  } finally {
    dispatcher.close();
  }

  // Restart: the clear still applies to stale grants; self still works.
  const restarted = harness(dbPath);
  try {
    const personal = leaderGrant("personal", [LEADER.id, PLANNER.id], LEADER.id);
    await assert.rejects(
      restarted.submit({
        principal: { ownerId: "leader:personal" }, job: submitJob("job-stale-2", PLANNER.id), grant: personal,
      }),
      isJobCode("worker_deck_not_approved"),
    );
    const selfJob = await restarted.submit({
      principal: { ownerId: "leader:personal" }, job: submitJob("job-self-2", LEADER.id), grant: personal,
    });
    assert.equal(selfJob.status, "queued");
  } finally {
    restarted.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("standalone (unbound) grants keep legacy grant-membership behaviour after a caller clear", async () => {
  const dispatcher = harness();
  try {
    dispatcher.workerDecks.init({ caller: LEADER });
    // Standalone grant: a non-leader subject with no caller binding.
    const standalone = structuredClone(GOLDEN_VECTORS.deckEditGrant);
    const job = submitJob("job-standalone", STANDALONE_DECK);
    const submitted = await dispatcher.submit({
      principal: { ownerId: standalone.subject.id }, job, grant: standalone,
    });
    assert.equal(submitted.status, "queued");
    // And a legacy unbound leader grant for a caller with no policy row and
    // no completed migration keeps working (pre-activation behaviour).
    const legacy = leaderGrant("legacy", [EXTRA.id]);
    const legacyJob = await dispatcher.submit({
      principal: { ownerId: "leader:legacy" }, job: submitJob("job-legacy", EXTRA.id), grant: legacy,
    });
    assert.equal(legacyJob.status, "queued");
  } finally {
    dispatcher.close();
  }
});

test("managed grant binding: issue binds caller, ensure preserves the reference when unchanged, authenticate carries the binding", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  try {
    const store = createGrantStore({ path: dbPath, now: () => NOW });
    const issued = store.issue({
      ownerId: "leader:personal",
      deckIds: [LEADER.id, PLANNER.id],
      callerId: LEADER.id,
      callerName: LEADER.name,
    });
    assert.equal(issued.deckId, LEADER.id);

    // Unchanged ensure does not rotate: the original reference still works.
    const ensured = store.ensure({
      ownerId: "leader:personal",
      deckIds: [LEADER.id, PLANNER.id],
      callerId: LEADER.id,
      callerName: LEADER.name,
    });
    assert.equal(ensured.unchanged, true);
    const grant = store.authenticate({ ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference });
    assert.equal(grant.callerDeckId, LEADER.id);
    assert.deepEqual(grant.deckIds, [LEADER.id, PLANNER.id]);

    // A changed deck list rotates; the old reference no longer works.
    const rotated = store.ensure({
      ownerId: "leader:personal",
      deckIds: [LEADER.id],
      callerId: LEADER.id,
      callerName: LEADER.name,
    });
    assert.equal(rotated.unchanged, false);
    assert.throws(
      () => store.authenticate({ ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference }),
      (error) => error.code === "owner_unauthorized",
    );

    // Unrelated standalone grants stay unbound.
    const standalone = store.issue({ ownerId: "leader:solo", deckIds: [EXTRA.id] });
    assert.equal(standalone.callerId ?? null, null);
    const soloGrant = store.authenticate({ ownerId: "leader:solo", grantId: standalone.grantId, reference: standalone.reference });
    assert.equal(soloGrant.callerDeckId, undefined);
    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// Criterion 3: atomic import preserves self-only and dormant callers,
// repeat is inert, conflict rolls back, export matches, scoped reads
// exclude ungranted additions.
// ---------------------------------------------------------------------------

test("atomic import preserves self-only and dormant callers, repeat is inert, conflict rolls back, export matches", () => {
  const store = createWorkerDeckStore({ path: ":memory:", now: () => NOW });
  try {
    const payload = {
      contract: "agent-runner-worker-decks/1",
      version: 1,
      migrationId: "legacy-deck-export-1",
      callers: [
        { caller: LEADER, workers: [PLANNER] },
        { caller: THIRD, workers: [] },
        { caller: DORMANT, workers: [] },
      ],
    };
    const first = store.importAll(payload);
    assert.deepEqual(
      { imported: first.imported, unchanged: first.unchanged },
      { imported: 3, unchanged: 0 },
    );
    assert.equal(store.isMigrationComplete(), true);
    assert.deepEqual(store.show({ callerId: THIRD.id }).decks, [THIRD]);
    assert.deepEqual(store.show({ callerId: DORMANT.id }).decks, [DORMANT]);

    // Identical rerun is inert: nothing imported, revisions unchanged.
    const revisions = [LEADER, THIRD, DORMANT].map((c) => store.show({ callerId: c.id }).revision);
    const second = store.importAll(payload);
    assert.deepEqual(
      { imported: second.imported, unchanged: second.unchanged },
      { imported: 0, unchanged: 3 },
    );
    assert.deepEqual([LEADER, THIRD, DORMANT].map((c) => store.show({ callerId: c.id }).revision), revisions);

    // Export matches the imported policy exactly (caller-first, ordered).
    const exported = store.exportAll();
    assert.equal(exported.contract, "agent-runner-worker-decks/1");
    const byId = new Map(exported.callers.map((row) => [row.caller.id, row]));
    assert.deepEqual(byId.get(LEADER.id).workers, [PLANNER]);
    assert.deepEqual(byId.get(THIRD.id).workers, []);
    assert.deepEqual(byId.get(DORMANT.id).workers, []);

    // A conflicting reimport (a changed caller plus a new caller) rolls
    // back entirely: the new caller is not inserted, the old row is intact.
    const conflict = structuredClone(payload);
    conflict.callers[0].workers = [EXTRA];
    conflict.callers.push({ caller: REUSED_PLANNER, workers: [] });
    assert.throws(() => store.importAll(conflict), isStoreCode("worker_deck_import_conflict"));
    assert.throws(() => store.show({ callerId: REUSED_PLANNER.id }), isStoreCode("worker_deck_policy_missing"));
    assert.deepEqual(store.show({ callerId: LEADER.id }).decks, [LEADER, PLANNER]);

    // Legacy Deck answer shape (caller-first arrays keyed by caller id)
    // imports into a fresh store.
    const legacy = JSON.parse(readFileSync(
      fileURLToPath(new URL("./fixtures/worker-decks/legacy-export.json", import.meta.url)),
      "utf8",
    ));
    const legacyStore = createWorkerDeckStore({ path: ":memory:", now: () => NOW });
    try {
      const result = legacyStore.importAll(legacy);
      assert.equal(result.imported, 2);
      assert.deepEqual(legacyStore.show({ callerId: LEADER.id }).decks, [LEADER, PLANNER]);
      assert.deepEqual(legacyStore.show({ callerId: THIRD.id }).decks, [THIRD]);
    } finally {
      legacyStore.close();
    }
  } finally {
    store.close();
  }
});

test("scoped reads return only the intersection of policy and grant, over HTTP and at the dispatcher", async () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const dispatcher = harness(dbPath);
  const grants = createGrantStore({ path: dbPath, now: () => NOW });
  try {
    dispatcher.workerDecks.replace({ caller: LEADER, workers: [PLANNER, EXTRA] });
    // The grant lists planner but not extra: the scoped read excludes the
    // ungranted addition even though policy approves it for the caller.
    const issued = grants.issue({
      ownerId: "leader:personal",
      deckIds: [LEADER.id, PLANNER.id],
      callerId: LEADER.id,
      callerName: LEADER.name,
    });
    const handler = createOwnerRpcHandler({ dispatcher, grants });
    const reply = await handler({
      type: "workerDecks.list",
      id: "msg-1",
      payload: {
        auth: { ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference },
      },
    });
    assert.deepEqual(reply.decks, [LEADER, PLANNER]);
    assert.equal(reply.callerId, LEADER.id);
    assert.equal(typeof reply.revision, "number");

    // Dispatcher-level scoped read agrees.
    const scoped = await dispatcher.listWorkerDecks({
      principal: { ownerId: "leader:personal" },
      grant: leaderGrant("personal", [LEADER.id, PLANNER.id], LEADER.id),
    });
    assert.deepEqual(scoped.decks, [LEADER, PLANNER]);
  } finally {
    grants.close();
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("agent-runner worker-decks CLI with owner credentials and no caller is the leader's scoped read", async () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const bin = fileURLToPath(new URL("../bin/agent-runner.js", import.meta.url));
  const dispatcher = harness(dbPath);
  const grants = createGrantStore({ path: dbPath, now: () => NOW });
  const http = createRunnerHttpServer({ dispatcher, grants });
  const cli = (args, env) => new Promise((resolve) => {
    execFile(process.execPath, [bin, "worker-decks", ...args], { encoding: "utf8", env }, (error, stdout, stderr) => {
      resolve({ status: error ? error.code : 0, stdout, stderr });
    });
  });
  try {
    dispatcher.workerDecks.replace({ caller: LEADER, workers: [PLANNER, EXTRA] });
    // An unbound leader grant (box's `grant issue` without --caller): the
    // caller is the grant's first deck, and extra is outside the grant.
    const issued = grants.issue({ ownerId: "leader:personal", deckIds: [LEADER.id, PLANNER.id] });
    const { port } = await http.listen("127.0.0.1:0");
    const base = { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_STATE_DIR: dir, AGENT_RUNNER_DISPATCHER: `127.0.0.1:${port}` };
    delete base.AGENT_RUNNER_LEADERS;
    delete base.AGENT_RUNNER_TRANSPORT;
    delete base.AGENT_RUNNER_GRANT_REFERENCE;
    delete base.AGENT_RUNNER_GRANT_ID;
    delete base.AGENT_RUNNER_OWNER_ID;
    const leaderEnv = {
      ...base,
      AGENT_RUNNER_OWNER_ID: "leader:personal",
      AGENT_RUNNER_GRANT_ID: issued.grantId,
      AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
    };

    const read = await cli(["--json"], leaderEnv);
    assert.equal(read.status, 0, read.stderr);
    assert.deepEqual(JSON.parse(read.stdout), [LEADER, PLANNER]);

    const meta = await cli(["--meta"], leaderEnv);
    assert.equal(meta.status, 0, meta.stderr);
    const parsed = JSON.parse(meta.stdout);
    assert.equal(parsed.callerId, LEADER.id);
    assert.equal(typeof parsed.revision, "number");
    assert.deepEqual(parsed.decks, [LEADER, PLANNER]);

    // A wrong reference is refused by the dispatcher, not answered.
    const forged = await cli(["--json"], { ...leaderEnv, AGENT_RUNNER_GRANT_REFERENCE: "not-the-reference" });
    assert.notEqual(forged.status, 0);
    assert.equal(forged.stdout, "");

    // Write flags need a caller; without owner credentials the caller is still required.
    const write = await cli(["--clear", "--json"], leaderEnv);
    assert.notEqual(write.status, 0);
    assert.match(write.stderr, /needs a caller deck/);
    const anonymous = await cli(["--json"], base);
    assert.notEqual(anonymous.status, 0);
    assert.match(anonymous.stderr, /requires a caller deck/);
  } finally {
    await http.close();
    grants.close();
    dispatcher.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("after migration completes, a bound caller with no migrated row fails closed; rename refresh never transfers approval to a reused name", async () => {
  const dispatcher = harness();
  try {
    const policies = dispatcher.workerDecks;
    policies.importAll({
      contract: "agent-runner-worker-decks/1",
      version: 1,
      migrationId: "m1",
      callers: [{ caller: LEADER, workers: [PLANNER] }],
    });
    // EXTRA's caller (4444... is THIRD; use EXTRA as a caller deck) has a
    // bound grant but no migrated row: admission fails closed.
    const bound = leaderGrant("newleader", [EXTRA.id, PLANNER.id], EXTRA.id);
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:newleader" }, job: submitJob("job-missing-row", EXTRA.id), grant: bound,
      }),
      isJobCode("worker_deck_policy_missing"),
    );

    // Rename: the catalog now calls planner UUID "planner-renamed" and a
    // brand-new deck reuses the name "planner". Refresh updates display
    // names by UUID only; approval stays with the original UUID.
    const catalog = parseDeckCatalog([
      { id: LEADER.id, name: "leader" },
      { id: PLANNER.id, name: "planner-renamed" },
      { id: REUSED_PLANNER.id, name: "planner" },
    ]);
    policies.refreshNames({ callerId: LEADER.id, catalog });
    const shown = policies.show({ callerId: LEADER.id });
    assert.deepEqual(shown.decks, [LEADER, { id: PLANNER.id, name: "planner-renamed" }]);

    const personal = leaderGrant("personal", [LEADER.id, PLANNER.id, REUSED_PLANNER.id], LEADER.id);
    const renamed = await dispatcher.submit({
      principal: { ownerId: "leader:personal" }, job: submitJob("job-renamed", PLANNER.id), grant: personal,
    });
    assert.equal(renamed.status, "queued");
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:personal" }, job: submitJob("job-reused", REUSED_PLANNER.id), grant: personal,
      }),
      isJobCode("worker_deck_not_approved"),
    );
  } finally {
    dispatcher.close();
  }
});

// ---------------------------------------------------------------------------
// Repair round 2: the CLI file forms used for cutover/rollback, the
// claim-block reason, bare-UUID write validation, and grant case
// preservation.
// ---------------------------------------------------------------------------

test("agent-runner worker-decks CLI: --export --out and --import <file> round-trip through files", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const dbPath2 = join(dir, "dispatcher2.db");
  const bin = fileURLToPath(new URL("../bin/agent-runner.js", import.meta.url));
  const run = (db, args, input) => execFileSync(process.execPath, [bin, "worker-decks", ...args, "--db", db], {
    encoding: "utf8",
    input,
    env: { ...process.env, AGENT_RUNNER_STATE_DIR: dir },
  });
  try {
    JSON.parse(run(dbPath, [`${LEADER.name}=${LEADER.id}`, `${PLANNER.name}=${PLANNER.id}`]));
    // Stdout export is the baseline the file form must match exactly.
    const stdoutExport = JSON.parse(run(dbPath, ["--export"]));
    assert.equal(stdoutExport.callers.length, 1);

    // The file form docs/worker-decks.md prescribes for cutover/rollback.
    const outPath = join(dir, "worker-decks-export.json");
    const exported = JSON.parse(run(dbPath, ["--export", "--out", outPath]));
    assert.equal(exported.callers, 1);
    assert.deepEqual(JSON.parse(readFileSync(outPath, "utf8")), stdoutExport);

    // Import the file into a fresh dispatcher database; identical rerun inert.
    const imported = JSON.parse(run(dbPath2, ["--import", outPath]));
    assert.deepEqual({ imported: imported.imported, unchanged: imported.unchanged }, { imported: 1, unchanged: 0 });
    assert.deepEqual(JSON.parse(run(dbPath2, [LEADER.id, "--json"])), [LEADER, PLANNER]);
    const rerun = JSON.parse(run(dbPath2, ["--import", outPath]));
    assert.deepEqual({ imported: rerun.imported, unchanged: rerun.unchanged }, { imported: 0, unchanged: 1 });

    // `--import -` reads the payload from stdin (the control that already worked).
    const dbPath3 = join(dir, "dispatcher3.db");
    const viaStdin = JSON.parse(run(dbPath3, ["--import", "-"], readFileSync(outPath, "utf8")));
    assert.equal(viaStdin.imported, 1);
    assert.deepEqual(JSON.parse(run(dbPath3, [LEADER.id, "--json"])), [LEADER, PLANNER]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("agent-runner worker-decks CLI: bare-UUID worker writes without a catalog fail closed", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  const bin = fileURLToPath(new URL("../bin/agent-runner.js", import.meta.url));
  const run = (args) => execFileSync(process.execPath, [bin, "worker-decks", ...args, "--db", dbPath], {
    encoding: "utf8",
    env: { ...process.env, AGENT_RUNNER_STATE_DIR: dir },
  });
  const runFail = (args) => {
    try {
      execFileSync(process.execPath, [bin, "worker-decks", ...args, "--db", dbPath], {
        encoding: "utf8",
        env: { ...process.env, AGENT_RUNNER_STATE_DIR: dir },
        stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (error) {
      return { status: error.status, stderr: String(error.stderr ?? "") };
    }
    throw new Error("expected worker-decks to fail");
  };
  try {
    // A bare UUID worker with no catalog is an unvalidated target: it might
    // not exist, so the write is rejected before anything is stored.
    const bare = runFail([`${LEADER.name}=${LEADER.id}`, PLANNER.id]);
    assert.equal(bare.status, 1);
    assert.match(bare.stderr, /worker_deck_unvalidated_target/);
    assert.throws(
      () => createWorkerDeckStore({ path: dbPath, now: () => NOW }).show({ callerId: LEADER.id }),
      isStoreCode("worker_deck_policy_missing"),
    );
    // The same worker as a validated name=uuid pair (Box's admin integration
    // supplies validated pairs) is accepted without a catalog.
    assert.deepEqual(JSON.parse(run([`${LEADER.name}=${LEADER.id}`, `${PLANNER.name}=${PLANNER.id}`])), [LEADER, PLANNER]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a job blocked at claim by a policy removal carries a worker_deck_not_approved reason", async () => {
  const dispatcher = harness();
  try {
    const policies = dispatcher.workerDecks;
    policies.init({ caller: LEADER });
    policies.replace({ caller: LEADER, workers: [PLANNER] });
    const grant = leaderGrant("personal", [LEADER.id, PLANNER.id], LEADER.id);
    const submitted = await dispatcher.submit({
      principal: { ownerId: "leader:personal" }, job: submitJob("job-blocked-reason", PLANNER.id), grant,
    });
    assert.equal(submitted.status, "queued");
    // Clear while queued; the next claim poll passes over the job and must
    // record why, instead of leaving it indistinguishable from capacity waits.
    policies.replace({ caller: LEADER, workers: [] });
    await enroll(dispatcher);
    assert.equal(await dispatcher.claimNext({ nodeId: "node-1" }), null);
    const after = await dispatcher.status({ principal: { ownerId: "leader:personal" }, jobId: "job-blocked-reason" });
    assert.equal(after.status, "queued");
    assert.match(after.reason ?? after.snapshot?.reason ?? "", /worker_deck_not_approved/);
  } finally {
    dispatcher.close();
  }
});

test("grant issue preserves deck UUID case exactly as provisioned", () => {
  const dir = tempDir();
  const dbPath = join(dir, "dispatcher.db");
  try {
    const store = createGrantStore({ path: dbPath, now: () => NOW });
    const UPPER = "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA";
    const issued = store.issue({ ownerId: "leader:personal", deckIds: [UPPER] });
    assert.deepEqual(issued.deckIds, [UPPER]);
    const grant = store.authenticate({ ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference });
    assert.deepEqual(grant.deckIds, [UPPER]);
    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
