// Focused checks for disposable GitHub workspaces with per-run
// credentials (NOT-1291): local Git repositories and doubles, no
// live service calls.
//
// Three deterministic cases: (1) fake git checks out the requested
// SHA, permits an authorized branch push, and no token appears in any
// argv, the remote URL/config, events, or the prepared handle; (2)
// ref drift, a cross-repository credential, a ref-mismatched
// credential, and an expired credential are each rejected with their
// named error and cleaned scratch; (3) non-code work requests no Git
// credential, and an authentication failure cleans scratch, returns
// the named error with no owner-credential fallback — verified both
// at the preparer and through LocalWorker (no launch, single failed
// completion).

import { test } from "node:test";
import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS } from "../src/protocol.js";
import { createLocalWorker } from "../src/node.js";
import {
  WORKSPACE_TOKEN_ENV,
  WorkspaceError,
  createFakeGit,
  createSpawnGitRunner,
  repositoryUrl,
  createWorkspacePreparer,
} from "../src/workspace.js";
// NOT-1936 modules are loaded guarded: a tree without
// src/repository-credentials.js (e.g. the pre-NOT-1936 base) must
// still load this file so every test runs and reports its own
// verdict instead of being masked by a load-time
// ERR_MODULE_NOT_FOUND. The claim tests assert the load first
// (after a base-API claim-plumbing check that fails behaviorally
// on the old tree), so they fail by name, not by crash.
let createRepositoryCredentialStore;
let nodeWorkspacePreparer;
let claimModuleLoadError = null;
try {
  ({ createRepositoryCredentialStore } = await import("../src/repository-credentials.js"));
} catch (error) {
  claimModuleLoadError = error;
}
try {
  ({ nodeWorkspacePreparer } = await import("../src/service.js"));
} catch (error) {
  claimModuleLoadError ??= error;
}
const assertClaimModulesLoaded = () => {
  assert.equal(claimModuleLoadError, null, `NOT-1936 claim modules must load (${claimModuleLoadError?.code ?? claimModuleLoadError})`);
  assert.equal(typeof createRepositoryCredentialStore, "function", "src/repository-credentials.js must export createRepositoryCredentialStore");
  assert.equal(typeof nodeWorkspacePreparer, "function", "src/service.js must export nodeWorkspacePreparer");
};

const NOW = 1_700_000_000_000;
const REPO = "not-so-fat/agent-runner";
const SHA_A = "a".repeat(40);
const SHA_B = "b".repeat(40);
const SHA_C = "c".repeat(40);
const TOKEN = "ghs_jobtoken_secret_1";
const OWNER_TOKEN = "ghs_owner_token_do_not_use";

function tempRoot(label) {
  return mkdtempSync(join(tmpdir(), `agent-runner-workspace-${label}-`));
}

function githubJob(overrides = {}) {
  const job = structuredClone(GOLDEN_VECTORS.deckEditJob);
  job.id = "job-ws-1";
  job.workspace = { ref: "main", repository: REPO, sha: SHA_A };
  return { ...job, ...overrides };
}

function credentialFor(request, overrides = {}) {
  return {
    token: TOKEN,
    repository: request.repository,
    ref: request.ref,
    sha: request.sha ?? SHA_A,
    canPush: true,
    expiresAt: NOW + 60_000,
    ...overrides,
  };
}

function fakeWith(token = TOKEN) {
  return createFakeGit({
    refs: { [REPO]: { main: SHA_A } },
    credentials: { [token]: { repository: REPO, branches: ["main"], canPush: true } },
  });
}

function readTreeNoToken(dir, token) {
  const stack = [dir];
  while (stack.length) {
    const current = stack.pop();
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) stack.push(path);
      else assert.ok(!readFileSync(path, "utf8").includes(token), `${path} must not contain the token`);
    }
  }
}

function assertNoTokenInCalls(fake, token) {
  for (const call of fake.calls) {
    assert.ok(!call.argv.join(" ").includes(token), `argv must not contain the token: ${call.argv.join(" ")}`);
  }
}

test("fake git checks out the requested SHA and permits an authorized branch push with no token leakage", async () => {
  const scratchRoot = tempRoot("happy");
  const fake = fakeWith();
  const requests = [];
  const preparer = createWorkspacePreparer({
    scratchRoot,
    now: () => NOW,
    runGit: fake.runGit,
    credentialProvider: async (request) => {
      requests.push(request);
      return credentialFor(request);
    },
  });
  const events = [];
  try {
    const prepared = await preparer.prepare(githubJob(), { onEvent: (e) => events.push(e) });
    assert.equal(prepared.kind, "github");
    assert.equal(prepared.sha, SHA_A);
    assert.equal(prepared.checkoutSha, SHA_A);
    assert.equal(prepared.branch, "main");
    assert.equal(prepared.canPush, true);
    assert.ok(readFileSync(join(prepared.path, "README.md"), "utf8").includes(SHA_A));

    // Exactly one grant request, for the exact repository and ref.
    assert.equal(requests.length, 1);
    assert.equal(requests[0].repository, REPO);
    assert.equal(requests[0].ref, "main");
    assert.equal(requests[0].sha, SHA_A);
    assert.equal(requests[0].jobId, "job-ws-1");
    // The grant binding is claim metadata passed by the caller, never a
    // job field: a direct prepare with none supplied carries null.
    assert.equal(requests[0].grantId, null);

    // The token travelled only in the git child env: clean remote
    // URL, isolated HOME inside the per-run scratch, helpers off.
    const clone = fake.calls.find((c) => c.argv.includes("clone"));
    assert.ok(clone.argv.includes(`https://github.com/${REPO}.git`));
    assert.equal(clone.env[WORKSPACE_TOKEN_ENV], TOKEN);
    assert.ok(clone.env.HOME.startsWith(prepared.scratchDir));
    assert.equal(clone.env.GIT_CONFIG_GLOBAL, join(prepared.scratchDir, "gitconfig"));
    assertNoTokenInCalls(fake, TOKEN);
    assert.ok(readFileSync(join(prepared.path, ".git", "config"), "utf8").includes(`https://github.com/${REPO}.git`));
    readTreeNoToken(prepared.scratchDir, TOKEN);
    assert.ok(!JSON.stringify(events).includes(TOKEN));
    assert.ok(!JSON.stringify(prepared).includes(TOKEN));
    assert.equal(prepared.token, undefined);

    // An unauthorized branch push is denied by name; the authorized
    // branch push lands on the fake remote.
    await assert.rejects(
      prepared.push({ branch: "other" }),
      (error) => error instanceof WorkspaceError && error.code === "workspace_push_denied",
    );
    assert.equal(fake.remoteRefs()[REPO].other, undefined);
    const pushed = await prepared.push();
    assert.equal(pushed.branch, "main");
    assert.equal(pushed.sha, SHA_A);
    assert.equal(fake.remoteRefs()[REPO].main, SHA_A);
    assertNoTokenInCalls(fake, TOKEN);

    await prepared.dispose();
    assert.equal(existsSync(prepared.path), false);
    assert.deepEqual(readdirSync(scratchRoot), []);
    // Disposal drops the per-run credential: pushing afterwards is
    // denied by name instead of using a retained token.
    await assert.rejects(
      prepared.push(),
      (error) => error instanceof WorkspaceError && error.code === "workspace_push_denied",
    );

    // A SHA ref checks out exactly that commit (detached), whether or
    // not a separate pinned SHA repeats it — never the default tip.
    const shaFake = createFakeGit({
      refs: { [REPO]: { main: SHA_A, feature: SHA_B } },
      credentials: { [TOKEN]: { repository: REPO, branches: ["main", "feature"], canPush: true } },
    });
    const shaPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: shaFake.runGit,
      credentialProvider: async (request) => ({
        token: TOKEN,
        repository: request.repository,
        ref: request.ref,
        sha: request.sha ?? request.ref,
        canPush: false,
        expiresAt: NOW + 60_000,
      }),
    });
    for (const workspace of [
      { repository: REPO, ref: SHA_B },
      { repository: REPO, ref: SHA_B, sha: SHA_B },
    ]) {
      const shaPrepared = await shaPreparer.prepare(githubJob({ id: "job-ws-sha-ref", workspace }));
      assert.equal(shaPrepared.sha, SHA_B);
      assert.equal(shaPrepared.checkoutSha, SHA_B);
      assert.equal(shaPrepared.branch, null);
      assert.ok(readFileSync(join(shaPrepared.path, "README.md"), "utf8").includes(SHA_B));
      assertNoTokenInCalls(shaFake, TOKEN);
      await shaPrepared.dispose();
    }
    assert.deepEqual(readdirSync(scratchRoot), []);
  } finally {
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});

test("ref drift and cross-repository or mismatched credentials are rejected by name with scratch cleaned", async () => {
  const scratchRoot = tempRoot("reject");
  try {
    // Ref drift: the branch moved after the SHA was pinned.
    const driftFake = createFakeGit({
      refs: { [REPO]: { main: SHA_B } },
      credentials: { [TOKEN]: { repository: REPO, branches: ["main"], canPush: true } },
    });
    const driftPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: driftFake.runGit,
      credentialProvider: async (request) => credentialFor(request),
    });
    const driftEvents = [];
    await assert.rejects(
      driftPreparer.prepare(githubJob({ id: "job-ws-drift" }), { onEvent: (e) => driftEvents.push(e) }),
      (error) =>
        error instanceof WorkspaceError &&
        error.code === "workspace_ref_drift" &&
        error.message.includes(SHA_A) &&
        error.message.includes(SHA_B) &&
        !error.message.includes(TOKEN),
    );
    assert.deepEqual(readdirSync(scratchRoot), []);
    assert.ok(!JSON.stringify(driftEvents).includes(TOKEN));

    // A SHA ref contradicted by a separately pinned SHA reports drift
    // after checkout, rather than silently checking out either one.
    const shaMismatchPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: createFakeGit({
        refs: { [REPO]: { main: SHA_A, feature: SHA_B } },
        credentials: { [TOKEN]: { repository: REPO, branches: ["main", "feature"], canPush: true } },
      }).runGit,
      credentialProvider: async (request) => ({
        token: TOKEN,
        repository: request.repository,
        ref: request.ref,
        sha: request.sha ?? request.ref,
        canPush: true,
        expiresAt: NOW + 60_000,
      }),
    });
    await assert.rejects(
      shaMismatchPreparer.prepare(
        githubJob({ id: "job-ws-sha-mismatch", workspace: { repository: REPO, ref: SHA_B, sha: SHA_A } }),
      ),
      (error) =>
        error instanceof WorkspaceError &&
        error.code === "workspace_ref_drift" &&
        error.message.includes(SHA_A) &&
        error.message.includes(SHA_B),
    );
    assert.deepEqual(readdirSync(scratchRoot), []);

    // Cross-repository credential: rejected before any git runs.
    const crossFake = fakeWith();
    const crossPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: crossFake.runGit,
      credentialProvider: async (request) => credentialFor(request, { repository: "someone-else/other-repo" }),
    });
    await assert.rejects(
      crossPreparer.prepare(githubJob({ id: "job-ws-cross" })),
      (error) => error instanceof WorkspaceError && error.code === "workspace_cross_repo_credential",
    );
    assert.equal(crossFake.calls.length, 0);
    assert.deepEqual(readdirSync(scratchRoot), []);

    // Ref-mismatched credential: scoped to a different branch.
    const refFake = fakeWith();
    const refPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: refFake.runGit,
      credentialProvider: async (request) => credentialFor(request, { ref: "develop" }),
    });
    await assert.rejects(
      refPreparer.prepare(githubJob({ id: "job-ws-ref" })),
      (error) => error instanceof WorkspaceError && error.code === "workspace_ref_mismatch",
    );
    assert.equal(refFake.calls.length, 0);

    // Expired credential at virtual time: authentication failure.
    const expiredPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: fakeWith().runGit,
      credentialProvider: async (request) => credentialFor(request, { expiresAt: NOW }),
    });
    await assert.rejects(
      expiredPreparer.prepare(githubJob({ id: "job-ws-expired" })),
      (error) => error instanceof WorkspaceError && error.code === "workspace_auth_failed",
    );
    assert.deepEqual(readdirSync(scratchRoot), []);
  } finally {
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});

function stubPull(completions) {
  return {
    nodeId: "node-ws-1",
    async heartbeatNow() { return {}; },
    async claimNext() { return null; },
    async appendLog() { return {}; },
    async appendArtifact() { return {}; },
    async complete(record) { completions.push(record); return { status: record.status }; },
    forgetRunning() {},
    start() {},
    stop() {},
  };
}

async function runSalvageCase(scratchRoot, workerScratch, { id, commit = false, divergentHead = false, uncommitted = false, mode = "edit", result, throwMessage = null, abortCaller = false }) {
  const fake = fakeWith();
  const preparer = createWorkspacePreparer({
    scratchRoot,
    now: () => NOW,
    runGit: fake.runGit,
    credentialProvider: async (request) => credentialFor(request),
  });
  const caller = new AbortController();
  const adapter = {
    runtime: "claude",
    buildLaunch() {},
    async run(spec) {
      if (commit) fake.advanceHead(spec.workspaceRoot, SHA_B);
      if (divergentHead) fake.replaceHead(spec.workspaceRoot, SHA_C);
      if (uncommitted) writeFileSync(join(spec.workspaceRoot, "wip.txt"), "work in progress, never committed\n");
      if (abortCaller) caller.abort();
      if (throwMessage) throw new Error(throwMessage);
      return result;
    },
  };
  const completions = [];
  const worker = createLocalWorker({
    pullNode: stubPull(completions),
    adapter,
    workspacePreparer: preparer,
    scratchRoot: workerScratch,
  });
  const job = githubJob({ id, mode });
  const outcome = await worker.runClaimed(
    { jobId: id, attemptId: `attempt-${id}`, fencingToken: 7, job },
    { signal: caller.signal },
  );
  return {
    outcome,
    completions,
    remoteMain: fake.remoteRefs()[REPO].main,
    pushCalls: fake.calls.filter((c) => c.argv.includes("push")).length,
  };
}

test("non-code work requests no Git credential; auth failure cleans scratch with a named error and no owner fallback", async () => {
  const scratchRoot = tempRoot("boundary");
  const workerScratch = join(scratchRoot, "worker-scratch");
  const BAD_TOKEN = "bad-token-not-granted";
  const previousOwnerToken = process.env.GH_TOKEN;
  process.env.GH_TOKEN = OWNER_TOKEN;
  try {
    // Non-code work at the preparer: no repository named, so the
    // credential provider and git are never touched.
    let providerCalls = 0;
    let prepareCalls = 0;
    const fake = fakeWith();
    const realPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: fake.runGit,
      credentialProvider: async (request) => { providerCalls += 1; return credentialFor(request); },
    });
    const countingPreparer = {
      prepare: async (...args) => { prepareCalls += 1; return realPreparer.prepare(...args); },
    };
    const localJob = structuredClone(GOLDEN_VECTORS.deckEditJob);
    localJob.id = "job-ws-local";
    localJob.workspace = { path: "/workspaces/deck-edit", ref: "main" };
    const localPrepared = await realPreparer.prepare(localJob);
    assert.equal(localPrepared.kind, "local");
    assert.equal(providerCalls, 0);
    assert.equal(fake.calls.length, 0);
    await localPrepared.dispose();

    // Through LocalWorker: a non-code job never engages the preparer
    // (hence no credential request) and completes normally.
    let adapterRuns = 0;
    const adapter = {
      runtime: "claude",
      buildLaunch() {},
      async run() { adapterRuns += 1; return { exitCode: 0, events: [] }; },
    };
    const completions = [];
    const worker = createLocalWorker({
      pullNode: stubPull(completions),
      adapter,
      workspacePreparer: countingPreparer,
      scratchRoot: workerScratch,
    });
    const localOutcome = await worker.runClaimed({
      jobId: localJob.id, attemptId: "attempt-ws-local", fencingToken: 7, job: localJob,
    });
    assert.equal(localOutcome.status, "completed");
    assert.equal(adapterRuns, 1);
    assert.equal(prepareCalls, 0);
    assert.equal(providerCalls, 0);

    // Authentication failure: the grant returns a token git rejects.
    // The run fails by name, nothing launches, both scratch trees are
    // cleaned, and the decoy owner credential in the environment is
    // never presented to git — the single job-scoped attempt only.
    const authFake = fakeWith();
    let authProviderCalls = 0;
    const authPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: authFake.runGit,
      credentialProvider: async (request) => {
        authProviderCalls += 1;
        return credentialFor(request, { token: BAD_TOKEN });
      },
    });
    const authCompletions = [];
    const authWorker = createLocalWorker({
      pullNode: stubPull(authCompletions),
      adapter,
      workspacePreparer: authPreparer,
      scratchRoot: workerScratch,
    });
    const authJob = githubJob({ id: "job-ws-auth" });
    const authOutcome = await authWorker.runClaimed({
      jobId: authJob.id, attemptId: "attempt-ws-auth", fencingToken: 7, job: authJob,
    });
    assert.equal(authOutcome.status, "failed");
    assert.match(authOutcome.reason, /^workspace_auth_failed: /);
    assert.equal(authOutcome.workspaceError.code, "workspace_auth_failed");
    assert.equal(authOutcome.workspaceKind, "github");
    assert.equal(adapterRuns, 1, "adapter must not launch after an auth failure");
    assert.equal(authProviderCalls, 1, "no fallback credential request");
    assert.equal(authCompletions.length, 1);
    assert.equal(authCompletions[0].status, "failed");
    assert.match(authCompletions[0].reason, /^workspace_auth_failed: /);
    assert.deepEqual(readdirSync(scratchRoot), ["worker-scratch"]);
    assert.ok(readdirSync(workerScratch).every((name) => !name.startsWith("agent-runner-ws-")));
    assert.deepEqual(readdirSync(workerScratch), []);

    const presentedTokens = authFake.calls.map((c) => c.env[WORKSPACE_TOKEN_ENV]);
    assert.ok(presentedTokens.length >= 1);
    assert.ok(presentedTokens.every((t) => t === BAD_TOKEN), `only the job token may be presented, got ${JSON.stringify(presentedTokens)}`);
    assert.ok(!presentedTokens.includes(OWNER_TOKEN));
    assertNoTokenInCalls(authFake, BAD_TOKEN);
    assertNoTokenInCalls(authFake, OWNER_TOKEN);
    const outcomeJson = JSON.stringify(authOutcome);
    assert.ok(!outcomeJson.includes(BAD_TOKEN));
    assert.ok(!outcomeJson.includes(OWNER_TOKEN));
    assert.ok(!JSON.stringify(authCompletions).includes(OWNER_TOKEN));

    // Cancellation interrupts a stalled credential request: prepare
    // settles promptly with the named abort error and clean scratch,
    // even though the provider never settles on its own.
    const stalledPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: fakeWith().runGit,
      credentialProvider: () => new Promise(() => {}),
    });
    const controller = new AbortController();
    const stalled = stalledPreparer.prepare(githubJob({ id: "job-ws-cancel" }), { signal: controller.signal });
    controller.abort();
    await assert.rejects(
      stalled,
      (error) => error instanceof WorkspaceError && error.code === "workspace_aborted",
    );
    assert.deepEqual(readdirSync(scratchRoot), ["worker-scratch"]);
    assert.ok(readdirSync(workerScratch).every((name) => !name.startsWith("agent-runner-ws-")));

    // An edit job whose credential cannot push fails closed by name
    // before launch, instead of completing and losing its edits to
    // disposal; its scratch is still cleaned.
    const readOnlyPreparer = createWorkspacePreparer({
      scratchRoot,
      now: () => NOW,
      runGit: fakeWith().runGit,
      credentialProvider: async (request) => credentialFor(request, { canPush: false }),
    });
    const deniedCompletions = [];
    const deniedWorker = createLocalWorker({
      pullNode: stubPull(deniedCompletions),
      adapter,
      workspacePreparer: readOnlyPreparer,
      scratchRoot: workerScratch,
    });
    const deniedJob = githubJob({ id: "job-ws-push-denied" });
    assert.equal(deniedJob.mode, "edit");
    const runsBefore = adapterRuns;
    const deniedOutcome = await deniedWorker.runClaimed({
      jobId: deniedJob.id, attemptId: "attempt-ws-denied", fencingToken: 7, job: deniedJob,
    });
    assert.equal(deniedOutcome.status, "failed");
    assert.match(deniedOutcome.reason, /^workspace_push_denied: /);
    assert.equal(deniedOutcome.workspaceError.code, "workspace_push_denied");
    assert.equal(adapterRuns, runsBefore, "adapter must not launch an edit job that cannot push");
    assert.equal(deniedCompletions.length, 1);
    assert.equal(deniedCompletions[0].status, "failed");
    assert.deepEqual(readdirSync(scratchRoot), ["worker-scratch"]);
    assert.deepEqual(readdirSync(workerScratch), []);
  } finally {
    if (previousOwnerToken === undefined) delete process.env.GH_TOKEN;
    else process.env.GH_TOKEN = previousOwnerToken;
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});

test("committed timed-out, failed and canceled edits publish exact HEAD with original reason; completed return preserved", async () => {
  const scratchRoot = tempRoot("salvage");
  const workerScratch = join(scratchRoot, "worker-scratch");
  try {

    // Timed-out edit with a commit ahead of the pin: the exact HEAD is
    // published during finalization and the original timeout reason and
    // failed status reach the single completion unchanged.
    const timedOut = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-timeout",
      commit: true,
      throwMessage: "adapter timed out after 1000ms",
    });
    assert.equal(timedOut.outcome.status, "failed");
    assert.equal(timedOut.outcome.reason, "adapter timed out after 1000ms");
    assert.equal(timedOut.outcome.published, true);
    assert.equal(timedOut.outcome.head, SHA_B);
    assert.equal(timedOut.outcome.pushedSha, SHA_B);
    assert.equal(timedOut.remoteMain, SHA_B);
    assert.equal(timedOut.pushCalls, 1);
    assert.equal(timedOut.completions.length, 1);
    assert.equal(timedOut.completions[0].status, "failed");
    assert.equal(timedOut.completions[0].reason, "adapter timed out after 1000ms");

    // Failed edit with a commit: same salvage publication, same rule.
    const failed = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-failed",
      commit: true,
      result: { exitCode: 1, stderrTail: "boom failure\n" },
    });
    assert.equal(failed.outcome.status, "failed");
    assert.match(failed.outcome.reason, /^adapter exited 1: boom failure$/);
    assert.equal(failed.outcome.published, true);
    assert.equal(failed.outcome.head, SHA_B);
    assert.equal(failed.outcome.pushedSha, SHA_B);
    assert.equal(failed.remoteMain, SHA_B);
    assert.equal(failed.completions[0].status, "failed");
    assert.equal(failed.completions[0].reason, failed.outcome.reason);

    // Canceled edit (caller abort) with a commit: publication still
    // lands during finalization even though the run signal is aborted,
    // and the terminal status/reason stay canceled.
    const canceled = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-canceled",
      commit: true,
      abortCaller: true,
      result: { exitCode: 130 },
    });
    assert.equal(canceled.outcome.status, "canceled");
    assert.equal(canceled.outcome.reason, "canceled");
    assert.equal(canceled.outcome.published, true);
    assert.equal(canceled.outcome.head, SHA_B);
    assert.equal(canceled.remoteMain, SHA_B);
    assert.equal(canceled.completions[0].status, "canceled");
    assert.equal(canceled.completions[0].reason, "canceled");

    // Successful return preserved: a completed committed edit still
    // completes, publishes the same HEAD, and reports it.
    const completed = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-completed",
      commit: true,
      result: { exitCode: 0 },
    });
    assert.equal(completed.outcome.status, "completed");
    assert.equal(completed.outcome.reason, null);
    assert.equal(completed.outcome.published, true);
    assert.equal(completed.outcome.head, SHA_B);
    assert.equal(completed.outcome.pushedSha, SHA_B);
    assert.equal(completed.remoteMain, SHA_B);
    assert.equal(completed.completions[0].status, "completed");
  } finally {
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});

test("uncommitted-only, unchanged and readonly unsuccessful runs publish nothing; divergent and unknown HEAD fail closed", async () => {
  const scratchRoot = tempRoot("salvage-nopublish");
  const workerScratch = join(scratchRoot, "worker-scratch");
  try {

    // Uncommitted-only failure: working-tree edits without a commit
    // ahead of the pin publish nothing (no push call at all).
    const uncommittedOnly = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-uncommitted",
      uncommitted: true,
      result: { exitCode: 1, stderrTail: "boom failure\n" },
    });
    assert.equal(uncommittedOnly.outcome.status, "failed");
    assert.match(uncommittedOnly.outcome.reason, /^adapter exited 1: boom failure$/);
    assert.equal(uncommittedOnly.outcome.published, false);
    assert.equal(uncommittedOnly.outcome.pushedSha, null);
    assert.equal(uncommittedOnly.pushCalls, 0);
    assert.equal(uncommittedOnly.remoteMain, SHA_A);

    // Unchanged failure: HEAD still equals the pin, so nothing publishes.
    const unchanged = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-unchanged",
      result: { exitCode: 1, stderrTail: "boom failure\n" },
    });
    assert.equal(unchanged.outcome.status, "failed");
    assert.equal(unchanged.outcome.published, false);
    assert.equal(unchanged.outcome.pushedSha, null);
    assert.equal(unchanged.pushCalls, 0);
    assert.equal(unchanged.remoteMain, SHA_A);

    // Readonly unsuccessful run: even a HEAD ahead of the pin is never
    // published — salvage is for edit jobs only.
    const readonlyFailed = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-readonly",
      mode: "readonly",
      commit: true,
      result: { exitCode: 1, stderrTail: "boom failure\n" },
    });
    assert.equal(readonlyFailed.outcome.status, "failed");
    assert.equal(readonlyFailed.outcome.published, false);
    assert.equal(readonlyFailed.outcome.pushedSha, null);
    assert.equal(readonlyFailed.pushCalls, 0);
    assert.equal(readonlyFailed.remoteMain, SHA_A);

    // Divergent HEAD: the agent replaced HEAD with an unrelated
    // commit (reset/rebase onto a foreign history), so HEAD differs
    // from the pin but the pin is NOT its ancestor. Different is not
    // ahead: nothing publishes, the original failure stands, and the
    // refusal is recorded as a publicationError.
    const divergent = await runSalvageCase(scratchRoot, workerScratch, {
      id: "job-ws-salvage-divergent",
      divergentHead: true,
      result: { exitCode: 1, stderrTail: "boom failure\n" },
    });
    assert.equal(divergent.outcome.status, "failed");
    assert.match(divergent.outcome.reason, /^adapter exited 1: boom failure$/);
    assert.equal(divergent.outcome.published, false);
    assert.equal(divergent.outcome.pushedSha, null);
    assert.equal(divergent.outcome.head, null);
    assert.equal(divergent.pushCalls, 0);
    assert.equal(divergent.remoteMain, SHA_A);
    assert.equal(divergent.outcome.publicationError.code, "workspace_push_failed");
    assert.match(divergent.outcome.publicationError.message, /not ahead of its checkout pin/);
    assert.equal(divergent.completions.length, 1);
    assert.equal(divergent.completions[0].status, "failed");
    assert.equal(divergent.completions[0].reason, divergent.outcome.reason);

    // Unknown HEAD (injected preparer without currentHead()): HEAD
    // movement ahead of the pin cannot be proven, so an unchanged
    // failed edit must fail closed — no push call, nothing reported
    // published, and the original failure reason intact.
    let unknownHeadPushCalls = 0;
    const unknownHeadPreparer = {
      async prepare() {
        return {
          kind: "github",
          path: join(scratchRoot, "unknown-head-checkout"),
          workspaceRoot: join(scratchRoot, "unknown-head-checkout"),
          repository: REPO,
          ref: "main",
          branch: "main",
          sha: SHA_A,
          checkoutSha: SHA_A,
          canPush: true,
          // Deliberately no currentHead: this handle cannot prove
          // HEAD moved ahead of its pin.
          async push() { unknownHeadPushCalls += 1; return { sha: SHA_B }; },
          async dispose() {},
        };
      },
    };
    const unknownHeadCompletions = [];
    const unknownHeadWorker = createLocalWorker({
      pullNode: stubPull(unknownHeadCompletions),
      adapter: {
        runtime: "claude",
        buildLaunch() {},
        async run() { return { exitCode: 1, stderrTail: "boom failure\n" }; },
      },
      workspacePreparer: unknownHeadPreparer,
      scratchRoot: workerScratch,
    });
    const unknownHeadOutcome = await unknownHeadWorker.runClaimed({
      jobId: "job-ws-salvage-unknown-head",
      attemptId: "attempt-job-ws-salvage-unknown-head",
      fencingToken: 7,
      job: githubJob({ id: "job-ws-salvage-unknown-head" }),
    });
    assert.equal(unknownHeadOutcome.status, "failed");
    assert.match(unknownHeadOutcome.reason, /^adapter exited 1: boom failure$/);
    assert.equal(unknownHeadOutcome.published, false);
    assert.equal(unknownHeadOutcome.pushedSha, null);
    assert.equal(unknownHeadPushCalls, 0);
    assert.equal(unknownHeadOutcome.publicationError.code, "workspace_push_failed");
    assert.match(unknownHeadOutcome.publicationError.message, /cannot prove HEAD moved/);
    assert.equal(unknownHeadCompletions.length, 1);
    assert.equal(unknownHeadCompletions[0].status, "failed");
    assert.equal(unknownHeadCompletions[0].reason, unknownHeadOutcome.reason);
  } finally {
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});


test("final push rejection preserves published edits and their result, never unrelated work", async (t) => {
  const root = tempRoot("final-push");
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const remote = join(root, "remote.git");
  const git = (cwd, ...args) => execFileSync("git", [
    "-c", "user.name=Worker", "-c", "user.email=worker@example.invalid", ...args,
  ], { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
  git(root, "init", "--bare", remote);
  git(root, "init", "-b", "main", "seed");
  const seed = join(root, "seed");
  git(seed, "commit", "--allow-empty", "-m", "pin");
  const bytes = '```agent-result\n{"schema":"agent-result/1","outcome":"done","summary":"fixed"}\n```\n';
  const spawnGit = createSpawnGitRunner();
  for (const scenario of ["ahead", "rebased", "unpublished"]) {
    await t.test(scenario, async () => {
      const branch = `runner/issue/${scenario}`;
      git(seed, "push", remote, `HEAD:refs/heads/${branch}`);
      let rejected = false;
      let staged;
      let tip;
      const completions = [];
      const worker = createLocalWorker({
        pullNode: stubPull(completions),
        scratchRoot: join(root, "worker"),
        workspacePreparer: createWorkspacePreparer({
          scratchRoot: join(root, "workspaces"), now: () => NOW,
          credentialProvider: async (request) => credentialFor(request),
          async runGit(argv, options) {
            const result = await spawnGit(argv.map(a => a === repositoryUrl(REPO) ? remote : a), options);
            if (argv.includes("push")) rejected = /non-fast-forward|fetch first/.test(result.stderr);
            return result;
          },
        }),
        adapter: {
          runtime: "claude", buildLaunch() {},
          async run({ workspaceRoot: cwd }) {
            git(cwd, "commit", "--allow-empty", "-m", scenario);
            git(cwd, "push", "origin", branch);
            if (scenario === "ahead") {
              git(seed, "fetch", remote, branch);
              git(seed, "checkout", "--detach", "FETCH_HEAD");
              git(seed, "commit", "--allow-empty", "-m", "later work");
              git(seed, "push", remote, `HEAD:refs/heads/${branch}`);
              git(seed, "checkout", "main");
            } else {
              git(cwd, "commit", "--amend", "--allow-empty", "-m", "rewritten " + scenario);
              if (scenario === "rebased") git(cwd, "push", "origin", "HEAD:refs/pull/823/head");
            }
            tip = git(remote, "rev-parse", branch);
            writeFileSync(join(cwd, "result.json"), bytes);
            return { exitCode: 0 };
          },
        },
        outbox: {
          async stage({ kind, sourcePath, resultFileName }) {
            if (resultFileName) staged = readFileSync(sourcePath, "utf8");
            return { stagedRef: "outbox:" + kind };
          },
          inspect() { return { status: "staged" }; },
          publish() {},
        },
      });
      const job = githubJob({ workspace: { repository: REPO, ref: branch, sha: git(remote, "rev-parse", branch) }, result: { path: "result.json" } });
      const outcome = await worker.runClaimed({ jobId: job.id, attemptId: "attempt-1", fencingToken: 7, job });
      assert.equal(rejected, true, outcome.reason);
      assert.equal(git(remote, "rev-parse", branch), tip);
      assert.equal(staged, bytes);
      assert.equal(completions[0].status, scenario === "unpublished" ? "failed" : "completed", outcome.reason);
      if (scenario === "unpublished") assert.match(outcome.reason, /^workspace_push_failed/);
      else {
        assert.equal(outcome.published, true);
        assert.equal(outcome.pushedSha, null);
        assert.ok(completions[0].artifactRefs.includes("outbox:result"));
      }
    });
  }
});

// NOT-1936 (A-2): the operator's repository credential rides the claim
// (exact owner/repo before owner/*, only the match delivered), the
// claiming node uses it in memory for a real clone and push, another
// owner gets its own grant, and an unmatched repository alone keeps
// the node login. Real git against local bare remotes; no live calls.
test("claim repository credential: exact beats wildcard, another owner gets its own grant, unmatched uses node login for real clone and push", async (t) => {
  const root = tempRoot("claim-credential");
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const OTHER_REPO = "other-owner/other-repo";
  const UNMATCHED_REPO = "unmatched-owner/unmatched-repo";
  const BRANCH = "runner/issue/session";
  const EXACT_TOKEN = "github_pat_synthetic_exact_111";
  const WILDCARD_TOKEN = "github_pat_synthetic_wildcard_222";
  const OTHER_TOKEN = "github_pat_synthetic_other_333";
  const NODE_LOGIN_TOKEN = "github_pat_synthetic_node_login_444";

  const git = (cwd, ...args) => execFileSync("git", [
    "-c", "user.name=Worker", "-c", "user.email=worker@example.invalid", ...args,
  ], { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();

  const remotes = new Map();
  const seedDir = join(root, "seed");
  git(root, "init", "-b", "main", "seed");
  git(seedDir, "commit", "--allow-empty", "-m", "pin");
  const seedSha = git(seedDir, "rev-parse", "HEAD");
  for (const repository of [REPO, OTHER_REPO, UNMATCHED_REPO]) {
    const remote = join(root, `${repository.replace("/", "-")}.git`);
    git(root, "init", "--bare", remote);
    git(seedDir, "push", remote, `HEAD:refs/heads/${BRANCH}`);
    remotes.set(repositoryUrl(repository), remote);
  }

  // Claim plumbing through the base WorkspacePreparer API (present
  // before NOT-1936): prepare(job, { claim }) must deliver the
  // claim's repository credential to the credential provider. The
  // provider records what it was delivered and falls back to a
  // second granted token so the clone itself can succeed on any
  // tree; the assertion below is then purely behavioral: on a tree
  // without the fix the delivered token is null (the claim is
  // dropped), on the fixed tree it is the exact claim token.
  {
    const PLUMBING_FALLBACK_TOKEN = "github_pat_synthetic_plumbing_fallback_000";
    const plumbingFake = createFakeGit({
      refs: { [REPO]: { [BRANCH]: seedSha } },
      credentials: {
        [EXACT_TOKEN]: { repository: REPO, branches: [BRANCH], canPush: true },
        [PLUMBING_FALLBACK_TOKEN]: { repository: REPO, branches: [BRANCH], canPush: true },
      },
    });
    let deliveredToken = null;
    const plumbingPreparer = createWorkspacePreparer({
      scratchRoot: root,
      now: () => NOW,
      runGit: plumbingFake.runGit,
      credentialProvider: async (request) => {
        deliveredToken = request.claim?.repositoryCredential?.token ?? null;
        const token = deliveredToken ?? PLUMBING_FALLBACK_TOKEN;
        return { token, repository: request.repository, ref: request.ref, sha: request.sha, canPush: true, expiresAt: NOW + 60_000 };
      },
    });
    const plumbingJob = githubJob({
      id: "job-claim-plumbing",
      workspace: { repository: REPO, ref: BRANCH, sha: seedSha },
    });
    const plumbingPrepared = await plumbingPreparer.prepare(plumbingJob, {
      claim: { repositoryCredential: { pattern: REPO, token: EXACT_TOKEN } },
    });
    assert.equal(
      deliveredToken,
      EXACT_TOKEN,
      "prepare(job, {claim}) must deliver claim.repositoryCredential.token to the credential provider",
    );
    assert.equal(plumbingPrepared.sha, seedSha, "claim credential cloned the requested ref");
    await plumbingPrepared.dispose();
  }

  assertClaimModulesLoaded();

  // Operator credentials, stored separately from any job (NOT-1936).
  const store = createRepositoryCredentialStore();
  t.after(() => store.close());
  store.set({ pattern: REPO, token: EXACT_TOKEN });
  store.set({ pattern: "not-so-fat/*", token: WILDCARD_TOKEN });
  store.set({ pattern: "other-owner/*", token: OTHER_TOKEN });
  assert.ok(!JSON.stringify(store.list()).includes(EXACT_TOKEN), "list must never return token material");
  assert.equal(store.resolveForRepository(REPO).token, EXACT_TOKEN, "exact match beats the owner wildcard");
  assert.equal(store.resolveForRepository(`${REPO.split("/")[0]}/another-repo`).token, WILDCARD_TOKEN);
  assert.equal(store.resolveForRepository(OTHER_REPO).token, OTHER_TOKEN);
  assert.equal(store.resolveForRepository(UNMATCHED_REPO), null);

  const spawnGit = createSpawnGitRunner();
  const presentedTokens = [];
  let ghCalls = 0;
  const preparer = nodeWorkspacePreparer({ PATH: process.env.PATH }, {
    ghTokenFor: async () => { ghCalls += 1; return NODE_LOGIN_TOKEN; },
    async runGit(argv, options) {
      presentedTokens.push(options?.env?.[WORKSPACE_TOKEN_ENV] ?? null);
      return spawnGit(argv.map((a) => remotes.get(a) ?? a), options);
    },
  });

  async function cloneCommitPush(repository, claim) {
    const job = githubJob({
      id: `job-claim-${repository.replace("/", "-")}`,
      workspace: { repository, ref: BRANCH, sha: seedSha },
    });
    assert.equal(job.mode, "edit");
    const events = [];
    const before = presentedTokens.length;
    const prepared = await preparer.prepare(job, {
      claim,
      scratchRoot: undefined,
      onEvent: (e) => events.push(e),
    }).catch((error) => { throw error; });
    try {
      git(prepared.path, "commit", "--allow-empty", "-m", "work");
      const head = git(prepared.path, "rev-parse", "HEAD");
      const pushed = await prepared.push();
      assert.equal(pushed.sha, head);
      const remoteHead = execFileSync("git", ["--git-dir", remotes.get(repositoryUrl(repository)), "rev-parse", BRANCH], { encoding: "utf8" }).trim();
      assert.equal(remoteHead, head, "real push landed the committed HEAD on the bare remote");
      assert.ok(!JSON.stringify(events).includes(presentedTokens[before]), "events carry no token");
      assert.ok(!JSON.stringify(prepared).includes(presentedTokens[before]), "prepared handle carries no token");
      for (const token of [EXACT_TOKEN, WILDCARD_TOKEN, OTHER_TOKEN, NODE_LOGIN_TOKEN]) {
        readTreeNoToken(prepared.scratchDir, token);
        assertNoTokenInCalls({ calls: [] }, token);
      }
      return { head, presented: presentedTokens.slice(before) };
    } finally {
      await prepared.dispose();
    }
  }

  // Exact match beats wildcard: only the exact grant is presented,
  // for both the real clone and the real push; the node login is
  // never read.
  const exact = await cloneCommitPush(REPO, { repositoryCredential: store.resolveForRepository(REPO) });
  assert.ok(exact.presented.length >= 2);
  assert.ok(exact.presented.every((token) => token === EXACT_TOKEN), `only the exact grant may be presented, got ${JSON.stringify(exact.presented)}`);
  assert.equal(ghCalls, 0, "a matched claim never reads the node login");

  // Another owner gets its own grant (its wildcard match).
  const other = await cloneCommitPush(OTHER_REPO, { repositoryCredential: store.resolveForRepository(OTHER_REPO) });
  assert.ok(other.presented.every((token) => token === OTHER_TOKEN), `other owner must present only its own grant, got ${JSON.stringify(other.presented)}`);
  assert.equal(ghCalls, 0);

  // No match at all: the claim carries no repository credential and
  // the node login is used exactly as before.
  const unmatched = await cloneCommitPush(UNMATCHED_REPO, {});
  assert.ok(unmatched.presented.every((token) => token === NODE_LOGIN_TOKEN), `unmatched repository must use the node login, got ${JSON.stringify(unmatched.presented)}`);
  assert.equal(ghCalls, 1, "node login is read once, only for the unmatched repository");
});

// NOT-1936: a credential refused by git during PUSH (not clone) is a
// refused matching credential — workspace_auth_failed naming the
// owner — with no second attempt. The fake remote grants this token
// a clone of the branch but denies the push (its branches list omits
// the branch), answering with the permission-denied shape real git
// gives for a refused push. Base-API only (WorkspacePreparer +
// fake git), so a tree without the fix fails here behaviorally with
// workspace_push_denied instead of the required code.
test("push refused by git fails as workspace_auth_failed naming the owner, once, with no token leak", async () => {
  const scratchRoot = tempRoot("push-refused");
  const REFUSED_PUSH_TOKEN = "github_pat_synthetic_push_refused_999";
  const BRANCH = "runner/issue/session";
  const fake = createFakeGit({
    refs: { [REPO]: { [BRANCH]: SHA_A } },
    // Clone is granted for the repository; push to BRANCH is not.
    credentials: { [REFUSED_PUSH_TOKEN]: { repository: REPO, branches: ["main"], canPush: true } },
  });
  let providerCalls = 0;
  const preparer = createWorkspacePreparer({
    scratchRoot,
    now: () => NOW,
    runGit: fake.runGit,
    credentialProvider: async (request) => {
      providerCalls += 1;
      return {
        token: REFUSED_PUSH_TOKEN,
        repository: request.repository,
        ref: request.ref,
        sha: request.sha,
        canPush: true,
        expiresAt: NOW + 60_000,
      };
    },
  });
  try {
    const job = githubJob({
      id: "job-push-refused",
      workspace: { repository: REPO, ref: BRANCH, sha: SHA_A },
    });
    const prepared = await preparer.prepare(job);
    assert.equal(prepared.sha, SHA_A, "clone with the credential succeeded");
    const pushesBefore = fake.calls.filter((c) => c.argv.includes("push")).length;
    await assert.rejects(
      prepared.push(),
      (error) => {
        assert.ok(error instanceof WorkspaceError);
        assert.equal(error.code, "workspace_auth_failed");
        assert.match(error.message, /not-so-fat/, "the refusal names the repository owner");
        assert.match(error.message, /not-so-fat\/agent-runner/);
        assert.ok(!error.message.includes(REFUSED_PUSH_TOKEN), "error never echoes the token");
        return true;
      },
    );
    const pushAttempts = fake.calls.filter((c) => c.argv.includes("push")).length - pushesBefore;
    assert.equal(pushAttempts, 1, "exactly one refused push attempt, no retry");
    assert.equal(providerCalls, 1, "exactly one credential request, no fallback request");
    assert.equal(fake.remoteRefs()[REPO][BRANCH], SHA_A, "the refused push published nothing");
    assertNoTokenInCalls(fake, REFUSED_PUSH_TOKEN);
    await prepared.dispose();
  } finally {
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});
