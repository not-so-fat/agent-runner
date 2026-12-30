// Production-service fixture matrix for the portable outbox return
// path (src/service.js): a job declaring `outboxReturn` runs on a
// node with NO access to the VPS filesystem (separate node root /
// state / workspaces), its exact result bytes are uploaded over the
// authenticated node transport under the claim fence, and they land
// once at the authorized VPS briefs destination — staged before the
// worker's cleanup removes its scratch dir, published before the
// completion reports success. The same matrix pins the failures:
// mismatched destination, wrong (stale) fence, lease expiry after
// claim (virtual time advanced to the lease boundary), conflicting
// retry bytes, post-terminal retry, missing result, symlink result,
// and a traversal `resultFileName` — none of which may write outside
// the allowed roots or report a successful delivery. Ordinary jobs
// without `outboxReturn` keep the legacy completion path.
//
// Everything is an isolated tmp fixture: real dispatcher + node
// services over loopback HTTP, a fake CLI/launcher standing in for
// the agent runtime and containment unit. No live services.

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import {
  existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync,
  statSync, symlinkSync, utimesSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";

import { createHttpNodeDispatcher } from "../src/http.js";
import { createLinuxBudget, unitNameForJobId } from "../src/linux-budget.js";
import { RESULT_KIND, TRANSCRIPT_KIND } from "../private/outbox.js";
import {
  createRemoteOutboxClient, runNodeService, startDispatcherService, writePrivateFile,
} from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

const OWNER = "leader-personal";
const PRINCIPAL = { ownerId: OWNER };
const RESULT_BYTES = '{  "portable" : true,\n  "note" : "verbatim bytes"\n}\n';
const RESULT_BYTES_A = `${JSON.stringify({ phase: "A", ok: true })}\n`;
// NOT-1753: exit-0 worker results whose outcome is blocked/failed.
const fencedAgentResult = (outcome, summary) =>
  "# Worker result\n\n```agent-result\n"
  + `${JSON.stringify({ schema: "agent-result/1", outcome, summary })}\n`
  + "```\n";
const BLOCKED_RESULT_BYTES = fencedAgentResult("blocked", "needs the missing credential");
const FAILED_RESULT_BYTES = fencedAgentResult("failed", "tests failed in parser");
// NOT-1753 repair: `result.path` and `outboxReturn.resultFileName` are
// accepted independently. The outcome (and summary) is decided from
// `result.path` (verdict.json here), so that file's bytes — not the
// default/outbox-named result.json — are the ones that must publish.
const BLOCKED_ALT_BYTES = fencedAgentResult("blocked", "blocked-alt: missing API key");
const FAILED_ALT_BYTES = fencedAgentResult("failed", "failed-alt: verdict says nope");
// NOT-1753 repair round 3: summary itself prefixed with the failure code.
const BLOCKED_PREFIXED_BYTES = fencedAgentResult("blocked", "worker_blocked: waiting for access");
const DECOY_RESULT_BYTES = fencedAgentResult("blocked", "decoy from result.json");
const SECRET = "SECRET-LEDGER-BYTES-DO-NOT-DELIVER";
const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");

// Healthy fresh headroom sample (NOT-1728): a production dispatcher is
// headroom-configured, so fixture nodes must report a
// runner.fleet.headroom.v1 sample (at enrolment and on each heartbeat)
// or required-sample admission refuses their claims. The spawnFn
// doubles here are not governed by host figures, so the sampler is a
// healthy double rather than the host OS sampler.
function healthyHeadroomSample(observedAt = Date.now(), runningJobIds = []) {
  return {
    contract: "runner.fleet.headroom.v1",
    observedAt,
    load1: 0.8,
    cpuCount: 4,
    availableMemoryMiB: 4096,
    swapUsedMiB: 0,
    runningJobIds: [...runningJobIds],
    accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
  };
}
const healthyHeadroomSampler = (nowFn = Date.now) => ({ runningJobIds = [] } = {}) =>
  healthyHeadroomSample(nowFn(), runningJobIds);

// Safe capability view for a node that can run Anthropic Claude work.
// The spawnFn doubles govern launches, so fixtures report this view
// explicitly (enrolment field / capabilityDiscovery override), exactly
// as a live reporting node would.
const CLAUDE_ANTHROPIC_CAPABILITIES = {
  clients: {
    claude: { binary: true, auth: true, available: true, provider: "anthropic", providers: ["anthropic"] },
    codex: { binary: false, auth: false, available: false, provider: null, providers: [] },
    cursor: { binary: false, auth: false, available: false, provider: null, providers: [] },
    muse: { binary: false, auth: false, available: false, provider: null, providers: [] },
  },
  meta: { available: false, source: null, provider: null },
  ember: false,
};

function makeJob(id, workspacePath, { outboxReturn } = {}) {
  const job = {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    prompt: "Say done.",
    mode: "edit",
    deckId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    workspace: { path: workspacePath },
    wakeTarget: id,
  };
  if (outboxReturn !== undefined) job.outboxReturn = outboxReturn;
  return job;
}

async function until(check, { timeoutMs = 15_000, label = "condition" } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

function walkFiles(dir) {
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    return entry.isDirectory() ? walkFiles(path) : [path];
  });
}

// Fake CLI keyed by workspace directory name; writes its result into
// the launch cwd (the authorized workspace), exactly like the real
// adapter's child would.
function fakeCli({ nodeRoot }) {
  return async (plan) => {
    const lines = [
      `{"type":"system","subtype":"init","session_id":"session-portable-1"}\n`,
      `{"type":"result","subtype":"success","result":"Done.","session_id":"session-portable-1"}\n`,
    ];
    switch (basename(plan.cwd)) {
      case "ok":
      case "mismatch":
        writeFileSync(join(plan.cwd, "result.json"), RESULT_BYTES);
        break;
      case "blocked":
        writeFileSync(join(plan.cwd, "result.json"), BLOCKED_RESULT_BYTES);
        break;
      case "failedoutcome":
        writeFileSync(join(plan.cwd, "result.json"), FAILED_RESULT_BYTES);
        break;
      case "blockedprefix":
        writeFileSync(join(plan.cwd, "result.json"), BLOCKED_PREFIXED_BYTES);
        break;
      case "blockedalt":
        // Only the declared result.path exists; no result.json at all.
        writeFileSync(join(plan.cwd, "verdict.json"), BLOCKED_ALT_BYTES);
        break;
      case "failedaltboth":
        // Both files exist: verdict.json decides (failed), result.json
        // is a decoy (blocked, different summary/bytes).
        writeFileSync(join(plan.cwd, "verdict.json"), FAILED_ALT_BYTES);
        writeFileSync(join(plan.cwd, "result.json"), DECOY_RESULT_BYTES);
        break;
      case "ordinary":
        writeFileSync(join(plan.cwd, "ran.txt"), "ran\n");
        break;
      case "missing":
        break;
      case "symlink":
        writeFileSync(join(nodeRoot, "secret.txt"), SECRET);
        symlinkSync(join(nodeRoot, "secret.txt"), join(plan.cwd, "result.json"));
        break;
      default:
        break;
    }
    return { exitCode: 0, lines };
  };
}

function fakeLauncher(budget, spawnFn, observe) {
  return {
    async launch({ jobId, weight, plan, helpers }) {
      const reservation = budget.reserve({ jobId, weight });
      const handle = {
        jobId, weight, reservation, unitName: unitNameForJobId(jobId),
        stopped: false,
        async stop() {
          observe?.(jobId);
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

test("production services: portable job returns exact result bytes to the VPS outbox once; failures never deliver", { timeout: 60_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-service-outbox-"));
  const vpsRoot = join(root, "vps");
  const nodeRoot = join(root, "node");
  const vpsState = join(vpsRoot, "state");
  const nodeState = join(nodeRoot, "state");
  const briefsRoot = join(vpsRoot, "briefs");
  const vpsOutboxRoot = join(vpsRoot, "outbox");
  const workspacesRoot = join(nodeRoot, "workspaces");
  mkdirSync(join(vpsRoot, "ledger"), { recursive: true });
  mkdirSync(workspacesRoot, { recursive: true });
  const ws = (name) => { const dir = join(workspacesRoot, name); mkdirSync(dir, { recursive: true }); return dir; };

  // Controllable dispatcher clock: the expired-lease case below
  // advances it to the claimed lease boundary (now >= leaseExpiresAt).
  let virtualNow = Date.now();
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: vpsState,
    log: () => {},
    now: () => virtualNow,
    briefsRoot,
    outboxRoot: vpsOutboxRoot,
    outboxForbiddenRoots: [join(vpsRoot, "ledger")],
  });
  seedDeckKey(service.dispatcher, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  assert.ok(service.outbox, "dispatcher service exposes the configured VPS outbox");
  const endpoint = `127.0.0.1:${service.address.port}`;
  const d = service.dispatcher;
  const controller = new AbortController();
  let nodePromise = null;
  let deckServer = null;
  const originalPath = process.env.PATH;

  const destDir = (jobId) => join(briefsRoot, OWNER, jobId);
  const statusOf = async (jobId) => (await d.status({ principal: PRINCIPAL, jobId })).status;
  const waitTerminal = async (jobId) => until(
    async () => {
      const status = await statusOf(jobId);
      return ["completed", "failed", "canceled", "lost"].includes(status) ? status : null;
    },
    { label: `job ${jobId} terminal` },
  );

  try {
    // -- Phase A: manual claim over the authenticated transport ----
    // Enrol the portable node exactly as production enrolment does,
    // claim a declared job, and drive the remote outbox client
    // against the real VPS staging receiver.
    const adminToken = readFileSync(join(vpsState, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const token = await adminProxy.createEnrolmentToken({ nodeId: "portable-node" });
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId: "portable-node",
      capabilities: ["read", "write"],
      runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { host: "vps" },
      os: "linux/x64",
      headroom: healthyHeadroomSample(virtualNow),
    });
    const credential = enrolled.credential;
    assert.equal(typeof credential, "string");
    writePrivateFile(join(nodeState, "nodes", "portable-node.credential"), `${credential}\n`);

    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-phase-a", ws("phaseA"), { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    const claim = await proxy.claimNext({ nodeId: "portable-node", credential });
    assert.equal(claim.jobId, "job-phase-a");
    const fence = {
      jobId: claim.jobId, nodeId: "portable-node",
      attemptId: claim.attemptId, fencingToken: claim.fencingToken,
      leaseExpiresAt: claim.leaseExpiresAt ?? claim.lease?.expiresAt ?? null,
    };
    const srcDir = join(nodeRoot, "srcs");
    mkdirSync(srcDir, { recursive: true });
    const resultSrc = join(srcDir, "result-src.json");
    writeFileSync(resultSrc, RESULT_BYTES_A);
    const transcriptSrc = join(srcDir, "transcript-src.log");
    writeFileSync(transcriptSrc, "transcript-a\n");

    const client = createRemoteOutboxClient({
      dispatcher: proxy, nodeId: "portable-node", credential, retryDelayMs: 1,
    });
    const rejectsCode = (promise, code) => assert.rejects(promise, (error) => error.code === code);

    // Mismatched destination: refused, nothing staged.
    await rejectsCode(client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath: resultSrc, destination: "evil", resultFileName: "result.json",
    }), "forbidden_destination");
    assert.equal(service.outbox.inspect({ jobId: claim.jobId }), null, "mismatched destination staged nothing");

    // Stale fence (wrong token): refused, nothing staged.
    await rejectsCode(client.stage({
      jobId: claim.jobId, leaderId: OWNER,
      fence: { ...fence, fencingToken: fence.fencingToken + 99 },
      kind: RESULT_KIND, sourcePath: resultSrc, destination: "briefs", resultFileName: "result.json",
    }), "stale_fence");
    assert.equal(service.outbox.inspect({ jobId: claim.jobId }), null, "stale fence staged nothing");

    // Correct staging; an identical retry deduplicates to the first entry.
    const entry1 = await client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath: resultSrc, destination: "briefs", resultFileName: "result.json",
    });
    assert.equal(entry1.stagedRef, `outbox:${claim.jobId}:result`);
    assert.equal(entry1.sha256, sha256(RESULT_BYTES_A));
    const entry2 = await client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath: resultSrc, destination: "briefs", resultFileName: "result.json",
    });
    assert.equal(entry2.deduplicated, true, "identical retry deduplicates");
    assert.equal(entry2.seq, entry1.seq);
    const transcriptEntry = await client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: TRANSCRIPT_KIND,
      sourcePath: transcriptSrc, mediaType: "text/plain", destination: "briefs",
    });
    // Different bytes for the staged kind conflict without overwriting.
    const resultSrc2 = join(srcDir, "result-src-2.json");
    writeFileSync(resultSrc2, RESULT_BYTES_A.replace("true", "false"));
    await rejectsCode(client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath: resultSrc2, destination: "briefs", resultFileName: "result.json",
    }), "outbox_conflict");
    const stagedView = service.outbox.inspect({ jobId: claim.jobId });
    assert.equal(stagedView.artifacts.filter((a) => a.kind === RESULT_KIND).length, 1);
    assert.equal(
      stagedView.artifacts.find((a) => a.kind === RESULT_KIND).sha256, entry1.sha256,
      "conflicting retry did not overwrite the accepted bytes",
    );

    const completedA = await proxy.complete({
      jobId: claim.jobId, nodeId: "portable-node", credential,
      attemptId: fence.attemptId, fencingToken: fence.fencingToken,
      status: "completed", exitCode: 0,
      artifactRefs: [entry1.stagedRef, transcriptEntry.stagedRef],
    });
    assert.equal(completedA.status, "completed");
    assert.equal(readFileSync(join(destDir("job-phase-a"), "result.json"), "utf8"), RESULT_BYTES_A);
    assert.equal(readFileSync(join(destDir("job-phase-a"), "transcript.log"), "utf8"), "transcript-a\n");
    const publishedA = service.outbox.inspect({ jobId: "job-phase-a" });
    assert.equal(publishedA.status, "published");
    assert.ok(publishedA.destination.startsWith(realpathSync(briefsRoot)), "destination resolved inside the VPS briefs root");

    // Post-terminal retry: refused, accepted bundle untouched.
    const beforeRetry = statSync(join(destDir("job-phase-a"), "result.json"));
    await rejectsCode(client.stage({
      jobId: claim.jobId, leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath: resultSrc, destination: "briefs", resultFileName: "result.json",
    }), "already_terminal");
    const afterRetry = statSync(join(destDir("job-phase-a"), "result.json"));
    assert.equal(afterRetry.mtimeMs, beforeRetry.mtimeMs, "retry did not rewrite the accepted result");
    assert.equal(readFileSync(join(destDir("job-phase-a"), "result.json"), "utf8"), RESULT_BYTES_A);

    // Expired lease: a correctly-fenced upload submitted at/after the
    // lease boundary is refused (virtual time advances to the claimed
    // leaseExpiresAt; the dispatcher fence check rejects now >= expiry)
    // and stages nothing.
    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-expired", ws("expired"), { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    const expiredClaim = await proxy.claimNext({ nodeId: "portable-node", credential });
    assert.equal(expiredClaim.jobId, "job-expired");
    const expiredFence = {
      jobId: expiredClaim.jobId, nodeId: "portable-node",
      attemptId: expiredClaim.attemptId, fencingToken: expiredClaim.fencingToken,
      leaseExpiresAt: expiredClaim.leaseExpiresAt ?? expiredClaim.lease?.expiresAt ?? null,
    };
    assert.ok(Number.isFinite(expiredFence.leaseExpiresAt), "claim carries a lease expiry");
    const expiredSrc = join(srcDir, "expired-src.json");
    writeFileSync(expiredSrc, RESULT_BYTES_A);
    virtualNow = expiredFence.leaseExpiresAt;
    await rejectsCode(client.stage({
      jobId: expiredClaim.jobId, leaderId: OWNER, fence: expiredFence, kind: RESULT_KIND,
      sourcePath: expiredSrc, destination: "briefs", resultFileName: "result.json",
    }), "stale_fence");
    assert.equal(service.outbox.inspect({ jobId: "job-expired" }), null, "expired-lease upload staged nothing");
    virtualNow = Date.now(); // realign with real time for the production-node phases (their sampler stamps real time)

    // -- Phase B: the production node daemon end to end -------------
    const stopObserved = {};
    // Exercise the daemon's real provider and Git transport offline. Redirect
    // only this fixture URL to a bare remote and refuse network transports.
    const remote = join(nodeRoot, "origin.git");
    const branch = "runner/issue/session";
    const git = (cwd, ...args) => execFileSync("git", [
      "-c", "user.name=Runner", "-c", "user.email=runner@example.org", ...args,
    ], { cwd, encoding: "utf8" }).trim();
    const seed = ws("seed");
    git(seed, "init", "-b", "main");
    git(seed, "commit", "--allow-empty", "-m", "base");
    const base = git(seed, "rev-parse", "HEAD");
    git(seed, "branch", branch);
    git(seed, "clone", "--bare", ".", remote);
    const fixtureToken = "github_pat_fixture";
    writeFileSync(join(nodeRoot, "gh"), `#!/bin/sh
[ "$*" = "auth token --hostname github.com" ] || exit 1
[ -z "$GH_TOKEN$GITHUB_TOKEN" ] || exit 1
cat "$GH_CONFIG_DIR/fixture"
`, { mode: 0o700 });
    writeFileSync(join(nodeRoot, "git"), `#!/bin/sh
export GIT_ALLOW_PROTOCOL=file
case " $* " in
  *" clone "*|*" push "*) [ "$AGENT_RUNNER_JOB_GIT_TOKEN" = "${fixtureToken}" ] || exit 1 ;;
esac
exec "$(dirname "$0")/real-git" -c "url.$(dirname "$0")/origin.git.insteadOf=https://github.com/test/project.git" "$@"
`, { mode: 0o700 });
    // A wrapper script, not a symlink named real-git: Apple's git shim
    // dispatches on argv[0] and fails to locate itself under that name.
    writeFileSync(join(nodeRoot, "real-git"), `#!/bin/sh\nexec "${execFileSync("which", ["git"], { encoding: "utf8" }).trim()}" "$@"\n`, { mode: 0o700 });
    process.env.PATH = nodeRoot + ":" + originalPath;
    const launches = [];
    const ordinaryCli = fakeCli({ nodeRoot });
    const cli = async (plan) => {
      launches.push(plan.cwd);
      const config = plan.argv.find(a => a.startsWith("--mcp-config="));
      const configValue = config.split("=").slice(1).join("=");
      assert.equal(JSON.parse(configValue.startsWith("{") ? configValue : readFileSync(configValue, "utf8")).mcpServers["agent-deck"].url, deckUrl);
      if (basename(plan.cwd) === "checkout") {
        assert.equal(git(plan.cwd, "rev-parse", "HEAD"), base);
        assert.ok(!JSON.stringify(plan.env).includes(fixtureToken));
        assert.ok(!readFileSync(join(plan.cwd, ".git/config"), "utf8").includes(fixtureToken));
        writeFileSync(join(plan.cwd, "change"), "edited");
        // A noninteractive session can edit and exit zero even when
        // staging needs approval. Only commit with explicit CLI grants.
        const index = plan.argv.indexOf("--allowedTools");
        if (index !== -1) {
          assert.ok(plan.argv[index + 1].split(",").includes("Bash"));
          assert.equal(plan.argv[plan.argv.indexOf("--effort") + 1], "high");
          git(plan.cwd, "add", "change");
          git(plan.cwd, "commit", "-m", "edit");
        }
        // Job-local remote settings must not redirect the credentialed push.
        git(plan.cwd, "remote", "set-url", "--push", "origin", "file:///missing");
      } else if (basename(plan.cwd).startsWith("agent-runner-run-")) {
        // Readonly: dontAsk with read built-ins and Deck read tools only
        // (plan mode would refuse the Agent Deck bootstrap).
        assert.ok(plan.argv.includes("dontAsk") && !plan.argv.includes("plan"));
        const allowed = plan.argv[plan.argv.indexOf("--allowedTools") + 1].split(",");
        assert.ok(allowed.includes("mcp__agent-deck__get_session_context") && !allowed.includes("Bash"));
      }
      return ordinaryCli(plan);
    };
    // Local-mode Deck endpoint double: the node preflights the bind
    // (initialize + notifications/initialized + DELETE) before launch.
    deckServer = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      let body = null;
      try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
      if (req.method === "DELETE") { res.writeHead(200, { "Content-Type": "application/json" }); return res.end("{}"); }
      if (body?.method === "initialize") {
        res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": "sess-outbox-local" });
        return res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { protocolVersion: "2024-11-05", capabilities: { tools: {} } } }));
      }
      if (body?.method === "notifications/initialized") { res.writeHead(202); return res.end(); }
      res.writeHead(400, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: body?.id ?? null, error: { code: -32000, message: "BAD_REQUEST" } }));
    });
    await new Promise((resolve) => deckServer.listen(0, "127.0.0.1", resolve));
    const deckUrl = `http://127.0.0.1:${deckServer.address().port}/mcp`;
    const budget = createLinuxBudget();
    nodePromise = runNodeService({
      name: "portable-node",
      endpoint,
      stateDir: nodeState,
      workspaces: [workspacesRoot],
      pollMs: 50,
      budget,
      launcher: fakeLauncher(budget, cli, (jobId) => {
        // Cleanup-time evidence: staging (the uploaded bytes on the
        // VPS) must already have landed before the worker stops its
        // containment / removes scratch — for the ok job.
        try {
          stopObserved[jobId] = readFileSync(join(vpsOutboxRoot, "staging", jobId, "result.json"), "utf8");
        } catch {
          stopObserved[jobId] = null;
        }
      }),
      spawnFn: cli,
      headroomSampler: healthyHeadroomSampler(),
      capabilityDiscovery: () => structuredClone(CLAUDE_ANTHROPIC_CAPABILITIES),
      env: { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_CLAUDE_MCP_URL: deckUrl, GH_CONFIG_DIR: nodeRoot, GH_TOKEN: "github_pat_ambient" },
      signal: controller.signal,
      log: () => {},
    });

    const repository = { repository: "test/project", ref: branch, sha: base };
    const submit = async (id, workspace) => {
      await d.submit({ principal: PRINCIPAL, job: { ...makeJob(id), workspace, mode: id === "job-scratch" ? "readonly" : "edit", effort: "high" } });
      return waitTerminal(id);
    };
    assert.equal(await submit("job-no-login", repository), "failed");
    assert.match((await d.status({ principal: PRINCIPAL, jobId: "job-no-login" })).reason, /workspace_auth_failed/);
    assert.deepEqual(launches, []);
    mkdirSync(join(nodeRoot, "scratch-outside"), { recursive: true });
    assert.equal(await submit("job-scratch", { path: join(nodeRoot, "scratch-outside") }), "completed");
    assert.match(basename(launches[0]), /^agent-runner-run-/);
    writeFileSync(join(nodeRoot, "fixture"), fixtureToken);
    assert.equal(await submit("job-main", { ...repository, ref: "main" }), "failed");
    assert.match((await d.status({ principal: PRINCIPAL, jobId: "job-main" })).reason, /workspace_push_denied/);
    assert.equal(launches.length, 1);
    assert.equal(await submit("job-repo", repository), "completed");
    assert.equal(git(remote, "show", branch + ":change"), "edited");
    assert.equal(git(remote, "rev-parse", branch + "^"), base);
    assert.equal(git(remote, "rev-parse", "main"), base);
    assert.equal(existsSync(launches[1]), false);

    // Happy portable job through the daemon.
    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-ok", ws("ok"), { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    assert.equal(await waitTerminal("job-ok"), "completed");
    assert.equal(readFileSync(join(destDir("job-ok"), "result.json"), "utf8"), RESULT_BYTES, "exact result bytes at the VPS path");
    assert.match(readFileSync(join(destDir("job-ok"), "transcript.log"), "utf8"), /session-portable-1/);
    assert.equal(stopObserved["job-ok"], RESULT_BYTES, "bytes arrived at the VPS staging root before cleanup");
    const manifestOk = JSON.parse(readFileSync(join(destDir("job-ok"), "manifest.json"), "utf8"));
    assert.equal(manifestOk.artifacts.result.sha256, sha256(RESULT_BYTES));
    assert.equal(manifestOk.artifacts.result.sizeBytes, Buffer.byteLength(RESULT_BYTES));

    // NOT-1753: exit-0 blocked/failed outcomes with declared
    // result.path + outboxReturn publish their original result and
    // manifest before the wake callback, while the terminal stays
    // failed with the matching code and summary.
    for (const [jobId, wsName, bytes, code, summary] of [
      ["job-blocked", "blocked", BLOCKED_RESULT_BYTES, "worker_blocked", "needs the missing credential"],
      ["job-failedoutcome", "failedoutcome", FAILED_RESULT_BYTES, "worker_failed", "tests failed in parser"],
      ["job-blockedprefix", "blockedprefix", BLOCKED_PREFIXED_BYTES, "worker_blocked", "worker_blocked: waiting for access"],
    ]) {
      await d.submit({
        principal: PRINCIPAL,
        job: {
          ...makeJob(jobId, ws(wsName)),
          result: { path: "result.json" },
          outboxReturn: { destination: "briefs", resultFileName: "result.json" },
        },
      });
      assert.equal(await waitTerminal(jobId), "failed", `${jobId} keeps its failed terminal`);
      const failedStatus = await d.status({ principal: PRINCIPAL, jobId });
      assert.equal(failedStatus.status, "failed");
      assert.equal(failedStatus.failure?.code, code);
      assert.equal(failedStatus.failure?.reason, summary);
      // The wake callback row exists (pending, activated after the
      // deferred rename) and the bundle is already durable at wake.
      const callbacks = await d.listCallbacks({ principal: PRINCIPAL, jobId });
      assert.equal(callbacks.length, 1);
      assert.equal(callbacks[0].terminalStatus, "failed");
      assert.equal(callbacks[0].status, "pending");
      assert.equal(readFileSync(join(destDir(jobId), "result.json"), "utf8"), bytes, `${jobId} published its original result bytes`);
      const manifest = JSON.parse(readFileSync(join(destDir(jobId), "manifest.json"), "utf8"));
      assert.equal(manifest.status, "published");
      assert.equal(manifest.artifacts.result.sha256, sha256(bytes));
      assert.equal(manifest.artifacts.result.sizeBytes, Buffer.byteLength(bytes));
      assert.equal(service.outbox.inspect({ jobId }).status, "published");
    }

    // NOT-1753 repair: differing paths — `result.path` is verdict.json
    // while `outboxReturn.resultFileName` is result.json. The node
    // decides worker_blocked/worker_failed from verdict.json, so
    // verdict.json's bytes are the result that must publish: alone
    // (no result.json exists) and alongside a decoy result.json.
    for (const [jobId, wsName, bytes, code, summary] of [
      ["job-blockedalt", "blockedalt", BLOCKED_ALT_BYTES, "worker_blocked", "blocked-alt: missing API key"],
      ["job-failedaltboth", "failedaltboth", FAILED_ALT_BYTES, "worker_failed", "failed-alt: verdict says nope"],
    ]) {
      await d.submit({
        principal: PRINCIPAL,
        job: {
          ...makeJob(jobId, ws(wsName)),
          result: { path: "verdict.json" },
          outboxReturn: { destination: "briefs", resultFileName: "result.json" },
        },
      });
      assert.equal(await waitTerminal(jobId), "failed", `${jobId} keeps its failed terminal`);
      const failedStatus = await d.status({ principal: PRINCIPAL, jobId });
      assert.equal(failedStatus.status, "failed");
      assert.equal(failedStatus.failure?.code, code);
      assert.equal(failedStatus.failure?.reason, summary);
      const callbacks = await d.listCallbacks({ principal: PRINCIPAL, jobId });
      assert.equal(callbacks.length, 1);
      assert.equal(callbacks[0].terminalStatus, "failed");
      assert.equal(callbacks[0].status, "pending");
      assert.equal(
        readFileSync(join(destDir(jobId), "result.json"), "utf8"), bytes,
        `${jobId} published the declared result.path bytes, not resultFileName bytes`,
      );
      const manifest = JSON.parse(readFileSync(join(destDir(jobId), "manifest.json"), "utf8"));
      assert.equal(manifest.status, "published");
      assert.equal(manifest.artifacts.result.sha256, sha256(bytes));
      assert.equal(manifest.artifacts.result.sizeBytes, Buffer.byteLength(bytes));
      assert.equal(service.outbox.inspect({ jobId }).status, "published");
    }

    // Ordinary job without outbox metadata: legacy completion path.
    await d.submit({ principal: PRINCIPAL, job: makeJob("job-ordinary", ws("ordinary")) });
    assert.equal(await waitTerminal("job-ordinary"), "completed");
    assert.ok(existsSync(join(workspacesRoot, "ordinary", "ran.txt")));
    assert.equal(existsSync(destDir("job-ordinary")), false, "ordinary job published no outbox bundle");

    // Declared result missing: failed completion, never a success.
    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-missing", ws("missing"), { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    assert.equal(await waitTerminal("job-missing"), "failed");
    const missingStatus = await d.status({ principal: PRINCIPAL, jobId: "job-missing" });
    assert.match(missingStatus.reason ?? "", /required result unavailable/);
    assert.equal(existsSync(destDir("job-missing")), false, "missing result published nothing");

    // Symlinked result: refused, secret bytes never delivered.
    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-symlink", ws("symlink"), { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    assert.equal(await waitTerminal("job-symlink"), "failed");
    assert.equal(existsSync(destDir("job-symlink")), false, "symlink result published nothing");
    for (const file of walkFiles(briefsRoot)) {
      assert.ok(!readFileSync(file, "utf8").includes(SECRET), `secret bytes must not appear under the briefs root (${file})`);
    }

    // Mismatched declared destination: delivery refused, job failed.
    await d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-mismatch", ws("mismatch"), { outboxReturn: { destination: "evil", resultFileName: "result.json" } }),
    });
    assert.equal(await waitTerminal("job-mismatch"), "failed");
    assert.equal(existsSync(destDir("job-mismatch")), false);
    assert.equal(existsSync(join(briefsRoot, "evil")), false, "nothing written to the mismatched destination");

    // Traversal declaration: rejected at submit, nothing escapes.
    await rejectsCode(d.submit({
      principal: PRINCIPAL,
      job: makeJob("job-traversal", ws("traversal"), { outboxReturn: { destination: "briefs", resultFileName: "../escape.json" } }),
    }), "invalid_job");
    assert.equal(existsSync(join(nodeRoot, "escape.json")), false);
    assert.equal(existsSync(join(workspacesRoot, "escape.json")), false);
  } finally {
    process.env.PATH = originalPath;
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    if (deckServer) await new Promise((resolve) => deckServer.close(resolve));
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("remote outbox client: bounded retry on transient failures, redacted errors, no retry on stale fence, symlink sources refused locally", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-remote-outbox-"));
  try {
    const src = join(root, "result.json");
    const bytes = '{"retry":true}\n';
    writeFileSync(src, bytes);
    const fence = { attemptId: "attempt-1", fencingToken: 7 };
    const coded = (code, message) => Object.assign(new Error(message), { code });

    // Transient failures then success: exactly the attempts used.
    let calls = 0;
    const flaky = {
      async stageOutboxArtifact(args) {
        calls += 1;
        if (calls < 3) throw coded("service_error", "transient");
        return {
          kind: "result", seq: 1, filename: "result.json", mediaType: "application/json",
          sha256: args.sha256, sizeBytes: args.sizeBytes, stagedRef: "outbox:job-x:result",
        };
      },
    };
    const client = createRemoteOutboxClient({
      dispatcher: flaky, nodeId: "node-1", credential: "cred-secret-value", retryDelayMs: 1,
    });
    const entry = await client.stage({
      jobId: "job-x", leaderId: OWNER, fence, kind: RESULT_KIND, sourcePath: src,
    });
    assert.equal(calls, 3);
    assert.equal(entry.stagedRef, "outbox:job-x:result");
    assert.equal(entry.sha256, sha256(bytes));

    // Persistent transient failure: bounded attempts, redacted error.
    let calls2 = 0;
    const alwaysDown = {
      async stageOutboxArtifact(args) {
        calls2 += 1;
        throw coded("service_error", `down cred-secret-value ${args.dataBase64}`);
      },
    };
    const client2 = createRemoteOutboxClient({
      dispatcher: alwaysDown, nodeId: "node-1", credential: "cred-secret-value",
      retryDelayMs: 1, maxAttempts: 3,
    });
    await assert.rejects(
      client2.stage({ jobId: "job-x", leaderId: OWNER, fence, kind: RESULT_KIND, sourcePath: src }),
      (error) => {
        assert.equal(error.code, "service_error");
        assert.ok(!error.message.includes("cred-secret-value"), "credential redacted from the surfaced error");
        assert.ok(!error.message.includes(Buffer.from(bytes).toString("base64")), "payload never echoed in the error");
        return true;
      },
    );
    assert.equal(calls2, 3, "retry is bounded at maxAttempts");

    // Deterministic refusal (stale fence): no retry.
    let calls3 = 0;
    const stale = {
      async stageOutboxArtifact() { calls3 += 1; throw coded("stale_fence", "stale"); },
    };
    const client3 = createRemoteOutboxClient({
      dispatcher: stale, nodeId: "node-1", credential: "cred-secret-value", retryDelayMs: 1,
    });
    await assert.rejects(
      client3.stage({ jobId: "job-x", leaderId: OWNER, fence, kind: RESULT_KIND, sourcePath: src }),
      (error) => error.code === "stale_fence",
    );
    assert.equal(calls3, 1);

    // Symlink source: refused locally, dispatcher never called.
    const link = join(root, "result-link.json");
    symlinkSync(src, link);
    await assert.rejects(
      client.stage({ jobId: "job-x", leaderId: OWNER, fence, kind: RESULT_KIND, sourcePath: link }),
      (error) => error.code === "symlink_rejected",
    );
    assert.equal(calls, 3, "symlink source never reached the transport");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("remote outbox client: intermediate symlink swap cannot redirect the read outside the authorized root", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-remote-outbox-swap-"));
  try {
    const workspace = join(root, "workspace");
    const sub = join(workspace, "sub");
    const outside = join(root, "outside");
    mkdirSync(sub, { recursive: true });
    mkdirSync(outside, { recursive: true });
    const GOOD = '{"authorized":true}\n';
    writeFileSync(join(sub, "result.json"), GOOD);
    writeFileSync(join(outside, "result.json"), SECRET);
    const sourcePath = join(sub, "result.json");
    const fence = { attemptId: "attempt-1", fencingToken: 7 };
    const uploads = [];
    const capturing = {
      async stageOutboxArtifact(args) {
        uploads.push(args);
        return {
          kind: "result", seq: 1, filename: "result.json", mediaType: "application/json",
          sha256: args.sha256, sizeBytes: args.sizeBytes, stagedRef: "outbox:job-swap:result",
        };
      },
    };
    const rejectsEscape = (promise) => assert.rejects(
      promise,
      (error) => ["forbidden_destination", "symlink_rejected"].includes(error.code),
    );

    // Pre-existing escape: the intermediate directory is already a
    // symlink to outside the authorized workspace root.
    rmSync(sub, { recursive: true, force: true });
    symlinkSync(outside, sub);
    const client = createRemoteOutboxClient({
      dispatcher: capturing, nodeId: "node-1", credential: "cred-secret-value", retryDelayMs: 1,
    });
    await rejectsEscape(client.stage({
      jobId: "job-swap", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    }));
    assert.equal(uploads.length, 0, "escaped bytes never reached the transport");

    // Check-then-open race: the authorized path is a real directory
    // when the client authorizes it, then a still-running descendant
    // swaps it for a symlink to outside before the open. The
    // descriptor-relative open beneath pinned directory descriptors
    // (and the descriptor-location binding) must refuse it, even
    // though a fresh lstat/open by pathname would happily resolve
    // the outside file (final-component O_NOFOLLOW only).
    rmSync(sub, { recursive: true, force: true });
    mkdirSync(sub, { recursive: true });
    writeFileSync(sourcePath, GOOD);
    let swapped = false;
    const racy = createRemoteOutboxClient({
      dispatcher: capturing, nodeId: "node-1", credential: "cred-secret-value", retryDelayMs: 1,
      beforeFileOpen: () => {
        if (swapped) return;
        swapped = true;
        rmSync(sub, { recursive: true, force: true });
        symlinkSync(outside, sub);
      },
    });
    await rejectsEscape(racy.stage({
      jobId: "job-swap", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    }));
    assert.equal(uploads.length, 0, "swapped-path bytes never reached the transport");
    for (const upload of uploads) {
      assert.ok(!Buffer.from(upload.dataBase64, "base64").includes(SECRET));
    }

    // Control: a real nested result inside the authorized root still
    // stages its exact bytes.
    rmSync(sub, { recursive: true, force: true });
    mkdirSync(sub, { recursive: true });
    writeFileSync(sourcePath, GOOD);
    const entry = await client.stage({
      jobId: "job-swap", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    });
    assert.equal(entry.sha256, sha256(GOOD));
    assert.equal(uploads.length, 1);
    assert.equal(Buffer.from(uploads[0].dataBase64, "base64").toString("utf8"), GOOD);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

// The pinned-cwd ("chdir") beneath-the-root walk is the mechanism
// macOS portable workers actually run: /dev/fd/<dirfd>/<name> is not an
// openat spelling there and /proc/self/fd does not exist, so the walk
// must open each component relative to a pinned cwd with O_NOFOLLOW +
// a verified identity chain. Forcing it here exercises that exact code
// path on any host (on a real Mac it is the "auto" selection): the
// control case stages exact bytes, symlink and real-directory swaps
// in the check-then-open window are refused with no upload, and the
// process cwd is restored after every outcome.
test("remote outbox client (portable chdir walk, the macOS mechanism): control stages, swaps refused, cwd restored", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-remote-outbox-chdir-"));
  const cwdBefore = process.cwd();
  try {
    assert.throws(
      () => createRemoteOutboxClient({
        dispatcher: { stageOutboxArtifact: async () => ({}) },
        nodeId: "node-1", credential: "cred", beneathMechanism: "bogus",
      }),
      (error) => error instanceof TypeError && /beneathMechanism/.test(error.message),
      "an unknown beneath mechanism is rejected, not silently ignored",
    );

    const workspace = join(root, "workspace");
    const sub = join(workspace, "sub");
    const outside = join(root, "outside");
    mkdirSync(sub, { recursive: true });
    mkdirSync(outside, { recursive: true });
    const GOOD = '{"portable":"chdir"}\n';
    writeFileSync(join(outside, "result.json"), SECRET);
    const sourcePath = join(sub, "result.json");
    const fence = { attemptId: "attempt-1", fencingToken: 7 };
    const uploads = [];
    const capturing = {
      async stageOutboxArtifact(args) {
        uploads.push(args);
        return {
          kind: "result", seq: 1, filename: "result.json", mediaType: "application/json",
          sha256: args.sha256, sizeBytes: args.sizeBytes, stagedRef: "outbox:job-chdir:result",
        };
      },
    };
    const portable = createRemoteOutboxClient({
      dispatcher: capturing, nodeId: "node-1", credential: "cred-secret-value",
      retryDelayMs: 1, beneathMechanism: "chdir",
    });
    const rejectsCode = (promise, codes) => assert.rejects(
      promise,
      (error) => codes.includes(error.code),
    );

    // Control: an ordinary nested result inside the authorized root
    // stages its exact bytes through the pinned-cwd walk.
    writeFileSync(sourcePath, GOOD);
    const entry = await portable.stage({
      jobId: "job-chdir", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    });
    assert.equal(entry.sha256, sha256(GOOD));
    assert.equal(uploads.length, 1);
    assert.equal(Buffer.from(uploads[0].dataBase64, "base64").toString("utf8"), GOOD);
    assert.equal(process.cwd(), cwdBefore, "cwd restored after a successful portable-walk read");

    // Pre-existing escape: the intermediate directory is a symlink to
    // outside the authorized root.
    rmSync(sub, { recursive: true, force: true });
    symlinkSync(outside, sub);
    await rejectsCode(portable.stage({
      jobId: "job-chdir", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    }), ["forbidden_destination", "symlink_rejected"]);
    assert.equal(uploads.length, 1, "escaped bytes never reached the transport");
    assert.equal(process.cwd(), cwdBefore, "cwd restored after a refused portable-walk read");

    // Check-then-open race, symlink swap: authorized as a real
    // directory, swapped to a symlink to outside before the open.
    rmSync(sub, { recursive: true, force: true });
    mkdirSync(sub, { recursive: true });
    writeFileSync(sourcePath, GOOD);
    let swappedLink = false;
    const racyLink = createRemoteOutboxClient({
      dispatcher: capturing, nodeId: "node-1", credential: "cred-secret-value",
      retryDelayMs: 1, beneathMechanism: "chdir",
      beforeFileOpen: () => {
        if (swappedLink) return;
        swappedLink = true;
        rmSync(sub, { recursive: true, force: true });
        symlinkSync(outside, sub);
      },
    });
    await rejectsCode(racyLink.stage({
      jobId: "job-chdir", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    }), ["forbidden_destination", "symlink_rejected"]);
    assert.equal(uploads.length, 1, "symlink-swapped bytes never reached the transport");
    assert.equal(process.cwd(), cwdBefore, "cwd restored after a symlink-swap refusal");

    // Check-then-open race, real-directory swap: the intermediate
    // directory is replaced by a different real directory (no symlink
    // to trip O_NOFOLLOW) holding attacker bytes under the same name.
    // The identity chain recorded at authorization must refuse it.
    rmSync(sub, { recursive: true, force: true });
    mkdirSync(sub, { recursive: true });
    writeFileSync(sourcePath, GOOD);
    let swappedDir = false;
    const racyDir = createRemoteOutboxClient({
      dispatcher: capturing, nodeId: "node-1", credential: "cred-secret-value",
      retryDelayMs: 1, beneathMechanism: "chdir",
      beforeFileOpen: () => {
        if (swappedDir) return;
        swappedDir = true;
        rmSync(sub, { recursive: true, force: true });
        mkdirSync(sub, { recursive: true });
        writeFileSync(sourcePath, SECRET);
      },
    });
    await rejectsCode(racyDir.stage({
      jobId: "job-chdir", leaderId: OWNER, fence, kind: RESULT_KIND,
      sourcePath, authorizedRoot: workspace,
    }), ["forbidden_destination", "symlink_rejected", "validation"]);
    assert.equal(uploads.length, 1, "directory-swapped bytes never reached the transport");
    assert.equal(process.cwd(), cwdBefore, "cwd restored after a directory-swap refusal");
    for (const upload of uploads) {
      assert.ok(!Buffer.from(upload.dataBase64, "base64").includes(SECRET));
    }
  } finally {
    if (process.cwd() !== cwdBefore) process.chdir(cwdBefore);
    rmSync(root, { recursive: true, force: true });
  }
});

test("portable job owned by leader:personal stages under the personal folder inside the briefs root", { timeout: 60_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-service-outbox-leader-"));
  const vpsRoot = join(root, "vps");
  const nodeRoot = join(root, "node");
  const vpsState = join(vpsRoot, "state");
  const nodeState = join(nodeRoot, "state");
  const briefsRoot = join(vpsRoot, "briefs");
  const vpsOutboxRoot = join(vpsRoot, "outbox");
  const workspacesRoot = join(nodeRoot, "workspaces");
  mkdirSync(workspacesRoot, { recursive: true });
  const workspace = join(workspacesRoot, "leaderws");
  mkdirSync(workspace, { recursive: true });
  const LEADER_PRINCIPAL = { ownerId: "leader:personal" };

  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: vpsState,
    log: () => {},
    briefsRoot,
    outboxRoot: vpsOutboxRoot,
  });
  seedDeckKey(service.dispatcher, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  const endpoint = `127.0.0.1:${service.address.port}`;
  const d = service.dispatcher;
  try {
    const adminToken = readFileSync(join(vpsState, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const token = await adminProxy.createEnrolmentToken({ nodeId: "portable-node" });
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId: "portable-node",
      capabilities: ["read", "write"],
      runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { host: "vps" },
      os: "linux/x64",
      headroom: healthyHeadroomSample(),
    });
    const credential = enrolled.credential;
    assert.equal(typeof credential, "string");
    writePrivateFile(join(nodeState, "nodes", "portable-node.credential"), `${credential}\n`);

    await d.submit({
      principal: LEADER_PRINCIPAL,
      job: makeJob("job-leader-personal", workspace, { outboxReturn: { destination: "briefs", resultFileName: "result.json" } }),
    });
    const claim = await proxy.claimNext({ nodeId: "portable-node", credential });
    assert.equal(claim.jobId, "job-leader-personal");
    const fence = {
      jobId: claim.jobId, nodeId: "portable-node",
      attemptId: claim.attemptId, fencingToken: claim.fencingToken,
      leaseExpiresAt: claim.leaseExpiresAt ?? claim.lease?.expiresAt ?? null,
    };
    const srcDir = join(nodeRoot, "srcs");
    mkdirSync(srcDir, { recursive: true });
    const resultSrc = join(srcDir, "result-src.json");
    writeFileSync(resultSrc, RESULT_BYTES_A);

    const client = createRemoteOutboxClient({
      dispatcher: proxy, nodeId: "portable-node", credential, retryDelayMs: 1,
    });
    const entry = await client.stage({
      jobId: claim.jobId, leaderId: "leader:personal", fence, kind: RESULT_KIND,
      sourcePath: resultSrc, destination: "briefs", resultFileName: "result.json",
    });
    assert.equal(entry.stagedRef, `outbox:${claim.jobId}:result`);

    const completed = await proxy.complete({
      jobId: claim.jobId, nodeId: "portable-node", credential,
      attemptId: fence.attemptId, fencingToken: fence.fencingToken,
      status: "completed", exitCode: 0,
      artifactRefs: [entry.stagedRef],
    });
    assert.equal(completed.status, "completed");
    const destDir = join(briefsRoot, "personal", "job-leader-personal");
    assert.equal(readFileSync(join(destDir, "result.json"), "utf8"), RESULT_BYTES_A);
    const published = service.outbox.inspect({ jobId: "job-leader-personal" });
    assert.equal(published.status, "published");
    assert.ok(published.destination.startsWith(realpathSync(briefsRoot)), "destination resolved inside the VPS briefs root");
    assert.equal(published.destination, join(realpathSync(briefsRoot), "personal", "job-leader-personal"));
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// Job file transfer (2026-12-29-runner-file-transfer): the worker's
// result file returns to the job owner in full whatever its outcome
// or length, and no artifact is bounded by the size of one transport
// message. Real dispatcher + node services over the node transport.
test("file transfer: result files return in full for every failed ending and any length; a long transcript never fails a finished run", { timeout: 180_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-file-transfer-"));
  const vpsRoot = join(root, "vps");
  const nodeRoot = join(root, "node");
  const vpsState = join(vpsRoot, "state");
  const nodeState = join(nodeRoot, "state");
  const briefsRoot = join(vpsRoot, "briefs");
  const workspacesRoot = join(nodeRoot, "workspaces");
  mkdirSync(workspacesRoot, { recursive: true });
  const ws = (name) => { const dir = join(workspacesRoot, name); mkdirSync(dir, { recursive: true }); return dir; };

  const MIB = 1024 * 1024;
  const block = (outcome, summary) =>
    "```agent-result\n" + `${JSON.stringify({ schema: "agent-result/1", outcome, summary })}\n` + "```\n";
  // A 3,000-character summary (the owner's commands sit past char 500)
  // inside a 9 MiB result: longer than one transport message.
  const LONG_SUMMARY = `${"step ".repeat(120)}OWNER-COMMAND-AT-THE-END: `.padEnd(3000, "x");
  const LONG_BLOCKED = Buffer.from(`# Result\n\n${"detail line\n".repeat(Math.ceil((9 * MIB) / 12))}\n${block("blocked", LONG_SUMMARY)}`);
  const INVALID_RESULT = Buffer.from("# Result\n\nThe worker wrote its findings but the block below is not JSON.\n\n```agent-result\n{ outcome: done,\n```\n");
  const EXIT1_RESULT = Buffer.from(`# Result\n\nWork finished, then the CLI crashed on exit.\n\n${block("done", "all done")}`);
  const BIG_DONE = Buffer.from(`# Result\n\n${block("done", "finished after a long session")}`);
  assert.ok(LONG_SUMMARY.length === 3000 && LONG_BLOCKED.length > 8 * MIB);

  const service = await startDispatcherService({
    bind: "127.0.0.1:0", stateDir: vpsState, log: () => {},
    briefsRoot, outboxRoot: join(vpsRoot, "outbox"),
  });
  seedDeckKey(service.dispatcher, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  const endpoint = `127.0.0.1:${service.address.port}`;
  const d = service.dispatcher;
  const controller = new AbortController();
  let nodePromise = null;
  let deckServer = null;
  const destDir = (jobId) => join(briefsRoot, OWNER, jobId);
  const waitTerminal = async (jobId) => until(
    async () => {
      const { status } = await d.status({ principal: PRINCIPAL, jobId });
      return ["completed", "failed", "canceled", "lost"].includes(status) ? status : null;
    },
    { label: `job ${jobId} terminal`, timeoutMs: 120_000 },
  );
  try {
    const adminToken = readFileSync(join(vpsState, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const token = await adminProxy.createEnrolmentToken({ nodeId: "portable-node" });
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken, nodeId: "portable-node",
      capabilities: ["read", "write"], runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      capacity: { totalWeight: 10, availableWeight: 10 }, labels: { host: "vps" }, os: "linux/x64",
      headroom: healthyHeadroomSample(),
    });
    writePrivateFile(join(nodeState, "nodes", "portable-node.credential"), `${enrolled.credential}\n`);

    const cli = async (plan) => {
      const lines = [
        `{"type":"system","subtype":"init","session_id":"session-ft-1"}\n`,
        `{"type":"result","subtype":"success","result":"Done.","session_id":"session-ft-1"}\n`,
      ];
      const name = basename(plan.cwd);
      if (name === "longblocked") writeFileSync(join(plan.cwd, "long-result.md"), LONG_BLOCKED);
      if (name === "invalid") writeFileSync(join(plan.cwd, "invalid-result.md"), INVALID_RESULT);
      if (name === "exit1") {
        writeFileSync(join(plan.cwd, "exit1-result.md"), EXIT1_RESULT);
        return { exitCode: 1, lines, stderrTail: "boom on exit" };
      }
      if (name === "stale") return { exitCode: 1, lines, stderrTail: "crashed before writing" };
      if (name === "bigtranscript") {
        writeFileSync(join(plan.cwd, "big-result.md"), BIG_DONE);
        // ~7 MiB of assistant text: a transcript over one message.
        const text = "t".repeat(64 * 1024);
        for (let i = 0; i < 112; i += 1) {
          lines.splice(1, 0, `${JSON.stringify({ type: "assistant", message: { content: [{ type: "text", text }] }, session_id: "session-ft-1" })}\n`);
        }
      }
      return { exitCode: 0, lines };
    };
    deckServer = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      let body = null;
      try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
      if (req.method === "DELETE") { res.writeHead(200, { "Content-Type": "application/json" }); return res.end("{}"); }
      if (body?.method === "initialize") {
        res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": "sess-ft" });
        return res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { protocolVersion: "2024-11-05", capabilities: { tools: {} } } }));
      }
      if (body?.method === "notifications/initialized") { res.writeHead(202); return res.end(); }
      res.writeHead(400, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: body?.id ?? null, error: { code: -32000, message: "BAD_REQUEST" } }));
    });
    await new Promise((resolve) => deckServer.listen(0, "127.0.0.1", resolve));
    const deckUrl = `http://127.0.0.1:${deckServer.address().port}/mcp`;
    const budget = createLinuxBudget();
    nodePromise = runNodeService({
      name: "portable-node", endpoint, stateDir: nodeState, workspaces: [workspacesRoot],
      pollMs: 50, budget, launcher: fakeLauncher(budget, cli), spawnFn: cli,
      headroomSampler: healthyHeadroomSampler(),
      capabilityDiscovery: () => structuredClone(CLAUDE_ANTHROPIC_CAPABILITIES),
      env: { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_CLAUDE_MCP_URL: deckUrl },
      signal: controller.signal, log: () => {},
    });
    const run = async (jobId, wsName, resultName) => {
      await d.submit({
        principal: PRINCIPAL,
        job: {
          ...makeJob(jobId, ws(wsName)),
          result: { path: resultName },
          outboxReturn: { destination: "briefs", resultFileName: resultName },
        },
      });
      const status = await waitTerminal(jobId);
      return { status, snapshot: await d.status({ principal: PRINCIPAL, jobId }) };
    };
    const published = (jobId) => {
      const manifestPath = join(destDir(jobId), "manifest.json");
      if (!existsSync(manifestPath)) return null;
      const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
      return { manifest, bytes: readFileSync(join(destDir(jobId), manifest.artifacts.result.filename)) };
    };
    const assertReturned = (jobId, bytes, { resultName, code }) => {
      const bundle = published(jobId);
      assert.ok(bundle, `${jobId}: the result file is published to the owner's briefs destination`);
      assert.equal(sha256(bundle.bytes), sha256(bytes), `${jobId}: published bytes are the worker's file, in full`);
      assert.equal(bundle.bytes.length, bytes.length);
      assert.equal(bundle.manifest.artifacts.result.resultFileName, resultName, `${jobId}: manifest names the declared result file`);
      assert.deepEqual(bundle.manifest.terminal, { status: code ? "failed" : "completed", failureCode: code ?? null });
    };

    // (1) blocked, 9 MiB result, 3,000-char summary.
    const long = await run("job-longblocked", "longblocked", "long-result.md");
    assert.equal(long.status, "failed");
    assert.equal(long.snapshot.failure?.code, "worker_blocked");
    assert.equal(long.snapshot.failure?.reason, LONG_SUMMARY.slice(0, 500), "the reason stays a short excerpt");
    assertReturned("job-longblocked", LONG_BLOCKED, { resultName: "long-result.md", code: "worker_blocked" });
    assert.deepEqual(long.snapshot.failure?.result, {
      artifactRef: "outbox:job-longblocked:result",
      path: join(realpathSync(briefsRoot), OWNER, "job-longblocked", "result.json"),
      sizeBytes: LONG_BLOCKED.length,
      sha256: sha256(LONG_BLOCKED),
    }, "the failure links the full result it was cut from");
    assert.ok(readFileSync(long.snapshot.failure.result.path, "utf8").includes("OWNER-COMMAND-AT-THE-END"));

    // (2) result present but its block is unreadable.
    const invalid = await run("job-invalid", "invalid", "invalid-result.md");
    assert.equal(invalid.status, "failed");
    assert.equal(invalid.snapshot.failure?.code, "result_invalid");
    assertReturned("job-invalid", INVALID_RESULT, { resultName: "invalid-result.md", code: "result_invalid" });
    assert.equal(invalid.snapshot.failure?.result?.sha256, sha256(INVALID_RESULT));

    // (3) result written, then the CLI exits nonzero.
    const exit1 = await run("job-exit1", "exit1", "exit1-result.md");
    assert.equal(exit1.status, "failed");
    assert.equal(exit1.snapshot.failure?.code, "adapter_exit");
    assertReturned("job-exit1", EXIT1_RESULT, { resultName: "exit1-result.md", code: "adapter_exit" });

    // (4) finished run whose transcript is longer than one message.
    const big = await run("job-bigtranscript", "bigtranscript", "big-result.md");
    assert.equal(big.status, "completed", `a long transcript must not fail a finished run: ${big.snapshot.reason ?? ""}`);
    assertReturned("job-bigtranscript", BIG_DONE, { resultName: "big-result.md", code: null });
    const transcript = published("job-bigtranscript").manifest.artifacts.transcript;
    assert.ok(transcript.sizeBytes > 6 * MIB, `transcript ${transcript.sizeBytes} bytes is over one message`);
    assert.equal(sha256(readFileSync(join(destDir("job-bigtranscript"), transcript.filename))), transcript.sha256);

    // (3b) a result left by an earlier run in the same workspace is
    // not this run's result: a nonzero exit that wrote nothing
    // returns nothing.
    writeFileSync(join(ws("stale"), "stale-result.md"), EXIT1_RESULT);
    const old = new Date(Date.now() - 3600_000);
    utimesSync(join(ws("stale"), "stale-result.md"), old, old);
    const stale = await run("job-stale", "stale", "stale-result.md");
    assert.equal(stale.status, "failed");
    assert.equal(stale.snapshot.failure?.code, "adapter_exit");
    assert.equal(published("job-stale"), null, "a leftover result from before the launch is not returned");

    // (5) no result file at all: nothing to return, nothing published.
    const missing = await run("job-noresult", "noresult", "none-result.md");
    assert.equal(missing.status, "failed");
    assert.equal(missing.snapshot.failure?.code, "result_missing");
    assert.equal(published("job-noresult"), null);
    assert.equal(missing.snapshot.failure?.result, undefined);
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    if (deckServer) await new Promise((resolve) => deckServer.close(resolve));
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});
