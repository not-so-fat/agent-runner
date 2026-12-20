// Focused checks for disposable GitHub workspaces with per-run
// credentials (NOT-1291): fake git, doubles and virtual time only, no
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
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS } from "../src/protocol.js";
import { createLocalWorker } from "../src/node.js";
import {
  WORKSPACE_TOKEN_ENV,
  WorkspaceError,
  createFakeGit,
  createWorkspacePreparer,
} from "../src/workspace.js";

const NOW = 1_700_000_000_000;
const REPO = "not-so-fat/agent-runner";
const SHA_A = "a".repeat(40);
const SHA_B = "b".repeat(40);
const TOKEN = "ghs_jobtoken_secret_1";
const OWNER_TOKEN = "ghs_owner_token_do_not_use";

function tempRoot(label) {
  return mkdtempSync(join(tmpdir(), `agent-runner-workspace-${label}-`));
}

function githubJob(overrides = {}) {
  const job = structuredClone(GOLDEN_VECTORS.deckEditJob);
  job.id = "job-ws-1";
  job.idempotencyKey = "idem-ws-1";
  job.createdAt = NOW;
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
    assert.equal(requests[0].grantId, GOLDEN_VECTORS.deckEditJob.grantId);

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
  } finally {
    if (previousOwnerToken === undefined) delete process.env.GH_TOKEN;
    else process.env.GH_TOKEN = previousOwnerToken;
    rmSync(scratchRoot, { recursive: true, force: true });
  }
});

