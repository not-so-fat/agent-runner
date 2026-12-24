// Production transport: grant registry, HTTP dispatcher daemon and pull-node
// daemon, end to end over loopback. The only double is the systemd
// executable (AGENT_RUNNER_SYSTEMD_RUNNER), which runs the CLI stand-in in
// place of a transient unit, so the real systemd is never touched.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { createGrantStore } from "../src/grants.js";
import { createHttpNodeDispatcher, createHttpTransport } from "../src/http.js";
import { createSubmitClient, OwnerAuthError } from "../src/client.js";
import { startDispatcherService } from "../src/service.js";

const BIN = join(dirname(fileURLToPath(import.meta.url)), "..", "bin", "agent-runner.js");

function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

// Safe capability view for a node that can run Anthropic Claude work
// (all other clients unavailable). Manual enrolments in this file pass
// it explicitly, as a reporting node would at registration/heartbeat.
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

function makeJob(id, { deckId = "leader", workspace = "/nonexistent" } = {}) {
  return {
    contractVersion: "1.0.0",
    id,
    idempotencyKey: `idem-${id}`,
    owner: { kind: "leader", id: "leader:personal" },
    clientId: "claude",
    accountId: "agent-box",
    prompt: "Say done.",
    mode: "edit",
    deckId,
    profileId: "edit",
    workspace: { ref: workspace, path: workspace },
    weight: 1,
    constraints: { capabilities: ["read", "write"] },
    resumeAffinity: null,
    outbox: [`job-events:${id}`],
    callback: { ref: id },
    requiredScopes: ["job.edit"],
    grantId: "grant-leader-personal-edit-1",
    createdAt: Date.now(),
  };
}

function run(args, { env, input, timeout = 20_000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [BIN, ...args], { env, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error(`timeout: ${args.join(" ")}\n${stderr}`)); }, timeout);
    child.stdout.on("data", (d) => { stdout += d; });
    child.stderr.on("data", (d) => { stderr += d; });
    child.on("close", (status) => { clearTimeout(timer); resolve({ status, stdout, stderr }); });
    child.stdin.end(input ?? "");
  });
}

function lastJson(text) {
  return JSON.parse(text.trim().split("\n").at(-1));
}

async function until(check, { timeoutMs = 15_000, label = "condition" } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

test("dispatcher authenticates owners against the grant registry and binds decks from it", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-"));
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: ["leader", "planner"] });
  const clients = [];
  const client = (reference) => {
    const c = createSubmitClient({
      transport: createHttpTransport({ endpoint }),
      ownerId: "leader:personal",
      grantId: "grant-leader-personal-edit-1",
      authReference: reference,
    });
    clients.push(c);
    return c;
  };
  try {
    const good = client(issued.reference);
    assert.deepEqual(await good.list(), []);
    const queued = await good.submit(makeJob("rrun-auth-1"), { wakeTarget: "orca:test" });
    assert.equal(queued.status, "queued");
    assert.equal(queued.wakeTarget, "orca:test");
    const again = await good.submit(makeJob("rrun-auth-1"));
    assert.equal(again.jobId, "rrun-auth-1", "a repeated idempotency key returns the one job");
    assert.equal((await good.list()).length, 1);
    // Worker deck from the registry is accepted; an unregistered deck is not.
    assert.equal((await good.submit(makeJob("rrun-auth-2", { deckId: "planner" }))).status, "queued");
    await assert.rejects(good.submit(makeJob("rrun-auth-3", { deckId: "release" })), (error) => error.code === "invalid_job");
    const lookup = {
      ...makeJob("rrun-lookup"), mode: "readonly", profileId: "readonly",
      constraints: { capabilities: ["read"] }, requiredScopes: ["job.readonly"],
    };
    await assert.rejects(good.submit({ ...lookup, deckId: "release" }), (error) => error.code === "invalid_job");
    assert.equal((await good.submit(lookup)).status, "queued");
    // A wrong reference is refused on every verb.
    const bad = client("not-the-reference");
    await assert.rejects(bad.list(), OwnerAuthError);
    await assert.rejects(bad.status("rrun-auth-1"), OwnerAuthError);
    // Cancel commits one terminal record.
    const canceled = await good.cancel("rrun-auth-2");
    assert.equal(canceled.status, "canceled");
    assert.equal((await good.status("rrun-auth-2")).status, "canceled");
    // Rotation invalidates the old reference.
    service.grants.issue({ ownerId: "leader:personal", deckIds: ["leader"] });
    await assert.rejects(good.list(), OwnerAuthError);
  } finally {
    for (const c of clients) c.close();
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("dispatcher --bind service enforces host placement labels for HTTP-enrolled local-vps nodes", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-labels-"));
  const stateDir = join(root, "state");
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const principal = { ownerId: "leader:personal" };
  try {
    // Both production nodes enrol over HTTP as kind local-vps (the kind
    // is omitted, exactly like the deployed vps and macbook-pro-2021
    // enrolments); only their labels differ.
    const adminToken = readFileSync(join(stateDir, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const enrol = async (nodeId, labels, os) => {
      const token = await adminProxy.createEnrolmentToken({ nodeId });
      const enrolled = await proxy.enrolNodeWithToken({
        enrolmentToken: token.enrolmentToken,
        nodeId,
        capabilities: ["read", "write"],
        runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
        labels,
        os,
      });
      assert.equal(enrolled.kind, "local-vps", `${nodeId} enrols as local-vps`);
      assert.deepEqual(enrolled.labels, labels);
      return enrolled.credential;
    };
    const vpsCredential = await enrol("vps", { host: "vps" }, "linux/x64");
    const macCredential = await enrol("macbook-pro-2021", { host: "mac" }, "darwin/arm64");
    const claim = (nodeId, credential) => proxy.claimNext({ nodeId, credential });
    const submit = (id, labels, createdAt, extraConstraints = {}) => service.dispatcher.submit({
      principal,
      job: {
        ...makeJob(id),
        createdAt,
        constraints: { capabilities: ["read", "write"], ...(labels ? { labels } : {}), ...extraConstraints },
      },
    });

    // A host:mac job (the portable opt-in: host label plus remote:true,
    // exactly as portable Mac jobs are submitted) must never be claimed
    // by the host:vps node; the matching Mac node claims it. Without
    // the remote opt-in every node answers never and submit rejects
    // unschedulable (the one eligibility rule).
    await assert.rejects(
      submit("rrun-label-mac-noopt", { host: "mac" }, 1_700_000_000_000),
      (error) => error.code === "unschedulable" && /remote opt-in/.test(error.message),
    );
    await submit("rrun-label-mac-1", { host: "mac" }, 1_700_000_000_000, { remote: true });
    assert.equal(await claim("vps", vpsCredential), null, "host:vps node must not claim a host:mac job");
    assert.equal((await claim("macbook-pro-2021", macCredential)).jobId, "rrun-label-mac-1");

    // The reverse: a host:vps job must never be claimed by the Mac node;
    // the matching VPS node claims it.
    await submit("rrun-label-vps-1", { host: "vps" }, 1_700_000_001_000);
    assert.equal(await claim("macbook-pro-2021", macCredential), null, "host:mac node must not claim a host:vps job");
    assert.equal((await claim("vps", vpsCredential)).jobId, "rrun-label-vps-1");

    // The Mac polls first. The unlabelled job must stay queued for the VPS.
    await submit("rrun-label-free-1", null, 1_700_000_002_000);
    assert.equal(await claim("macbook-pro-2021", macCredential), null);
    assert.equal((await claim("vps", vpsCredential)).jobId, "rrun-label-free-1");
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("CLI daemons: dispatcher --bind, node --name pull loop, submit/status/wait/cancel without --fixture", { timeout: 60_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-daemons-"));
  const workspace = join(root, "workspace");
  mkdirSync(workspace);
  const stateDir = join(root, "state");
  const port = await freePort();
  const wakeLog = join(root, "wake.log");
  const wakeHook = join(root, "wake-hook.sh");
  writeFileSync(wakeHook, `#!/bin/sh\nprintf '%s %s\\n' "$1" "$2" >> "${wakeLog}"\n`);
  chmodSync(wakeHook, 0o755);
  const fakeSystemd = join(root, "fake-systemd");
  writeFileSync(fakeSystemd, `#!/usr/bin/env node
import { writeFileSync } from "node:fs";
import { join } from "node:path";
const NL = String.fromCharCode(10);
const args = process.argv.slice(2);
if (args.includes("show")) { process.stdout.write(["LoadState=loaded", "CPUWeight=10", "MemoryMax=4G"].join(NL) + NL); process.exit(0); }
if (args.some((arg) => arg.startsWith("--unit="))) {
  const props = {};
  args.forEach((arg, i) => { if (arg === "-p") { const eq = args[i + 1].indexOf("="); props[args[i + 1].slice(0, eq)] = args[i + 1].slice(eq + 1); } });
  writeFileSync(join(props.WorkingDirectory ?? process.cwd(), "ran.txt"), "ran" + NL);
  const s = "session-daemon-1";
  process.stdout.write('{"type":"system","subtype":"init","session_id":"' + s + '"}' + NL);
  process.stdout.write('{"type":"result","subtype":"success","result":"Done.","session_id":"' + s + '"}' + NL);
  process.exit(0);
}
if (args.includes("stop")) process.exit(0);
process.exit(1);
`);
  chmodSync(fakeSystemd, 0o755);

  const baseEnv = {
    ...process.env,
    NODE_NO_WARNINGS: "1",
    AGENT_RUNNER_STATE_DIR: stateDir,
    RUNNER_WAKE_HOOK: wakeHook,
    RUNNER_DISPATCHER_BIND: `127.0.0.1:${port}`,
  };
  delete baseEnv.AGENT_RUNNER_TRANSPORT;
  const children = [];
  const daemon = (args, env) => {
    const child = spawn(process.execPath, [BIN, ...args], { env, stdio: ["ignore", "pipe", "pipe"] });
    child.log = "";
    child.stdout.on("data", (d) => { child.log += d; });
    child.stderr.on("data", (d) => { child.log += d; });
    children.push(child);
    return child;
  };
  try {
    const dispatcher = daemon(["dispatcher", "--bind", `127.0.0.1:${port}`], baseEnv);
    await until(() => dispatcher.log.includes("listening on"), { label: "dispatcher listen" });

    const grantFile = join(root, "personal.json");
    const issued = await run(["grant", "issue", "--owner", "leader:personal", "--deck", "leader", "--out", grantFile], { env: baseEnv });
    assert.equal(issued.status, 0, issued.stderr);
    assert.equal(readFileSync(grantFile, "utf8").includes('"deckId":"leader"'), true);
    const { reference } = JSON.parse(readFileSync(grantFile, "utf8"));
    // The leader env agent-box renders (leader-runner-env.py), plus the dispatcher address default.
    const leaderEnv = {
      ...process.env,
      NODE_NO_WARNINGS: "1",
      AGENT_RUNNER_DISPATCHER: `127.0.0.1:${port}`,
      AGENT_RUNNER_LEADERS: "personal:leader",
      AGENT_RUNNER_OWNER_ID: "leader:personal",
      AGENT_RUNNER_GRANT_ID: "grant-leader-personal-edit-1",
      AGENT_RUNNER_GRANT_REFERENCE: reference,
    };
    delete leaderEnv.AGENT_RUNNER_TRANSPORT;

    const listed = await run(["list"], { env: leaderEnv });
    assert.equal(listed.status, 0, listed.stderr);
    assert.deepEqual(JSON.parse(listed.stdout), { jobs: [] });

    // Cancel a queued job before any node exists.
    const toCancel = await run(["submit", "--job", "-", "--owner", "leader:personal"], { env: leaderEnv, input: JSON.stringify(makeJob("rrun-cancel-1", { workspace })) });
    assert.equal(toCancel.status, 0, toCancel.stderr);
    const canceled = await run(["cancel", "rrun-cancel-1"], { env: leaderEnv });
    assert.equal(canceled.status, 0, canceled.stderr);
    assert.equal(lastJson(canceled.stdout).status, "canceled");

    // Start the pull node; it enrols through the local admin token.
    // The node reports live runtime capabilities, so give discovery a
    // deterministic capable Claude: a fixture binary on PATH plus a
    // fixture Anthropic key in the node env (the launch itself still
    // runs through the fake-systemd double below).
    const fixtureBin = join(root, "fixture-bin");
    mkdirSync(fixtureBin, { recursive: true });
    writeFileSync(join(fixtureBin, "claude"), "#!/bin/sh\nexit 0\n");
    chmodSync(join(fixtureBin, "claude"), 0o755);
    const node = daemon(["node", "--name", "test-node"], {
      ...baseEnv,
      HOME: root,
      PATH: `${fixtureBin}:${baseEnv.PATH ?? ""}`,
      ANTHROPIC_API_KEY: "fixture-anthropic-key-for-capability-discovery",
      RUNNER_NODE_WORKSPACES: workspace,
      AGENT_RUNNER_SYSTEMD_RUNNER: fakeSystemd,
    });
    await until(() => node.log.includes("pulling from"), { label: `node pull loop: ${node.log}` });
    assert.ok(existsSync(join(stateDir, "nodes", "test-node.credential")));

    const submitted = await run(["submit", "--job", "-", "--wake-target", "orca:wake-1", "--owner", "leader:personal"], {
      env: leaderEnv,
      input: JSON.stringify(makeJob("rrun-daemon-1", { workspace })),
    });
    assert.equal(submitted.status, 0, submitted.stderr);
    assert.equal(lastJson(submitted.stdout).runId, "rrun-daemon-1");

    const waited = await run(["wait", "rrun-daemon-1"], { env: leaderEnv });
    assert.equal(waited.status, 0, `${waited.stdout}\n${waited.stderr}\n${node.log}`);
    const terminal = lastJson(waited.stdout);
    assert.equal(terminal.terminal, true);
    assert.equal(terminal.status, "completed");
    assert.ok(existsSync(join(workspace, "ran.txt")), "the job ran in its authorized workspace");

    const status = await run(["status", "rrun-daemon-1"], { env: leaderEnv });
    assert.equal(status.status, 0, status.stderr);
    assert.equal(lastJson(status.stdout).status, "completed");

    await until(() => existsSync(wakeLog) && readFileSync(wakeLog, "utf8").includes("orca:wake-1 rrun-daemon-1"), { label: "wake hook" });
    assert.equal(node.exitCode, null, "node daemon stays up");
    assert.equal(dispatcher.exitCode, null, "dispatcher daemon stays up");
  } finally {
    for (const child of children) child.kill("SIGTERM");
    await Promise.all(children.map((child) => (child.exitCode !== null ? null : new Promise((resolve) => child.once("close", resolve)))));
    rmSync(root, { recursive: true, force: true });
  }
});
