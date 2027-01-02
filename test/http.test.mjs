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
import { seedDeckKey } from "./seed-deck-key.mjs";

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

const LEADER_DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";

// Healthy fresh headroom sample (NOT-1728): a production dispatcher is
// headroom-configured, so manually enrolled fixture nodes must report
// a runner.fleet.headroom.v1 sample or required-sample admission
// refuses their claims — exactly as a real updated node does.
function healthyHeadroomSample(observedAt = Date.now()) {
  return {
    contract: "runner.fleet.headroom.v1",
    observedAt,
    load1: 0.8,
    cpuCount: 4,
    availableMemoryMiB: 4096,
    swapUsedMiB: 0,
    runningJobIds: [],
    accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
  };
}
const PLANNER_DECK = "11111111-2222-4333-8444-555555555555";

function makeJob(id, { deckId = LEADER_DECK, workspace = "/nonexistent" } = {}) {
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    prompt: "Say done.",
    mode: "edit",
    deckId,
    workspace: { path: workspace },
    wakeTarget: id,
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
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK, PLANNER_DECK] });
  seedDeckKey(service.dispatcher, [LEADER_DECK, PLANNER_DECK]);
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
    assert.equal((await good.submit(makeJob("rrun-auth-2", { deckId: PLANNER_DECK }))).status, "queued");
    await assert.rejects(good.submit(makeJob("rrun-auth-3", { deckId: "release" })), (error) => /invalid_job/.test(error.message) && /deckId must be a deck UUID/.test(error.message));
    const lookup = { ...makeJob("rrun-lookup"), mode: "readonly" };
    await assert.rejects(good.submit({ ...lookup, deckId: "release" }), (error) => /invalid_job/.test(error.message) && /deckId must be a deck UUID/.test(error.message));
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
    service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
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
  seedDeckKey(service.dispatcher, LEADER_DECK);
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
        headroom: healthyHeadroomSample(),
      });
      assert.equal(enrolled.kind, "local-vps", `${nodeId} enrols as local-vps`);
      assert.deepEqual(enrolled.labels, labels);
      return enrolled.credential;
    };
    const vpsCredential = await enrol("vps", { host: "vps" }, "linux/x64");
    const macCredential = await enrol("macbook-pro-2021", { host: "mac" }, "darwin/arm64");
    const claim = (nodeId, credential) => proxy.claimNext({ nodeId, credential });
    const submit = (id, placement, extra = {}) => service.dispatcher.submit({
      principal,
      job: {
        ...makeJob(id),
        ...(placement ? { placement } : {}),
        ...(placement?.host !== undefined && placement.host !== "vps" ? { outboxReturn: { destination: "briefs" } } : {}),
        ...extra,
      },
    });

    // A host:mac job (the portable opt-in: host label plus remote:true,
    // exactly as portable Mac jobs are submitted) must never be claimed
    // by the host:vps node; the matching Mac node claims it. Without
    // the remote opt-in every node answers never and submit rejects
    // unschedulable (the one eligibility rule).
    await assert.rejects(
      submit("rrun-label-mac-noopt", { host: "mac" }),
      (error) => error.code === "unschedulable" && /remote opt-in/.test(error.message),
    );
    await submit("rrun-label-mac-1", { host: "mac", remote: true });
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
    const issued = await run(["grant", "issue", "--owner", "leader:personal", "--deck", LEADER_DECK, "--out", grantFile], { env: baseEnv });
    assert.equal(issued.status, 0, issued.stderr);
    assert.equal(readFileSync(grantFile, "utf8").includes(`"deckId":"${LEADER_DECK}"`), true);
    const { reference } = JSON.parse(readFileSync(grantFile, "utf8"));
    const deckKeySet = await run(["deck-key", "set", "--deck", LEADER_DECK, "--db", join(stateDir, "dispatcher.db")], { env: baseEnv, input: "adg_daemon-test-key\n" });
    assert.equal(deckKeySet.status, 0, deckKeySet.stderr);
    // The leader env agent-box renders (leader-runner-env.py), plus the dispatcher address default.
    const leaderEnv = {
      ...process.env,
      NODE_NO_WARNINGS: "1",
      AGENT_RUNNER_DISPATCHER: `127.0.0.1:${port}`,
      AGENT_RUNNER_LEADERS: `personal:${LEADER_DECK}`,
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
    // On Linux the fake-systemd double below writes ran.txt into the
    // unit's WorkingDirectory and the fixture CLI is never executed;
    // on darwin the node daemon uses the Darwin launcher (which ignores
    // AGENT_RUNNER_SYSTEMD_RUNNER) and really spawns this CLI in the
    // job workspace, so the CLI itself leaves the same marker there.
    writeFileSync(join(fixtureBin, "claude"), "#!/bin/sh\nprintf 'ran\\n' > ran.txt\nexit 0\n");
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

test("deck-key set/list/remove round-trips one key per deck UUID without printing the key", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-deck-keys-"));
  const dbPath = join(root, "dispatcher.db");
  const env = { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_STATE_DIR: join(root, "state") };
  delete env.AGENT_RUNNER_TRANSPORT;
  const outputs = [];
  const cli = async (args, input) => {
    const result = await run(args, { env, input });
    outputs.push(`${result.stdout}\n${result.stderr}`);
    return result;
  };
  const deckKey = "adg_testkey-first-1234567890";
  const replacementKey = "adg_testkey-second-0987654321";
  const upperReplacementKey = "adg_testkey-third-1357924680";
  const upperDeck = LEADER_DECK.toUpperCase();
  try {
    const set = await cli(["deck-key", "set", "--deck", LEADER_DECK, "--db", dbPath], `${deckKey}\n`);
    assert.equal(set.status, 0, set.stderr);
    assert.equal(lastJson(set.stdout).deckId, LEADER_DECK);

    let listed = await cli(["deck-key", "list", "--db", dbPath]);
    assert.equal(listed.status, 0, listed.stderr);
    const entries = lastJson(listed.stdout).deckKeys;
    assert.equal(entries.length, 1);
    assert.equal(entries[0].deckId, LEADER_DECK);
    assert.equal(typeof entries[0].setAt, "number");

    // Loaded lazily (after the CLI assertions above) so that on a base
    // revision without private/standing-keys.js this test fails on the missing
    // deck-key CLI behaviour, not on a module-load import error.
    const { createDeckKeyStore } = await import("../private/standing-keys.js");

    // The raw key is readable back from the dispatcher database store.
    let store = createDeckKeyStore({ path: dbPath });
    try {
      assert.equal(store.get({ deckId: LEADER_DECK }), deckKey);
    } finally {
      store.close();
    }

    // A second set for the same deck replaces the first.
    const reset = await cli(["deck-key", "set", "--deck", LEADER_DECK, "--db", dbPath], replacementKey);
    assert.equal(reset.status, 0, reset.stderr);
    store = createDeckKeyStore({ path: dbPath });
    try {
      assert.equal(store.get({ deckId: LEADER_DECK }), replacementKey);
    } finally {
      store.close();
    }

    // Alternate UUID casing is the same deck: it replaces the one row
    // rather than creating a second, and lookup works in either casing.
    const upperReset = await cli(["deck-key", "set", "--deck", upperDeck, "--db", dbPath], upperReplacementKey);
    assert.equal(upperReset.status, 0, upperReset.stderr);
    assert.equal(lastJson(upperReset.stdout).deckId, LEADER_DECK);
    listed = await cli(["deck-key", "list", "--db", dbPath]);
    assert.equal(listed.status, 0, listed.stderr);
    assert.equal(lastJson(listed.stdout).deckKeys.length, 1, "alternate casing must not create a second row");
    assert.equal(lastJson(listed.stdout).deckKeys[0].deckId, LEADER_DECK);
    store = createDeckKeyStore({ path: dbPath });
    try {
      assert.equal(store.get({ deckId: LEADER_DECK }), upperReplacementKey);
      assert.equal(store.get({ deckId: upperDeck }), upperReplacementKey);
    } finally {
      store.close();
    }

    const removed = await cli(["deck-key", "remove", "--deck", upperDeck, "--db", dbPath]);
    assert.equal(removed.status, 0, removed.stderr);
    assert.equal(lastJson(removed.stdout).deckId, LEADER_DECK);
    assert.equal(lastJson(removed.stdout).removed, true);

    listed = await cli(["deck-key", "list", "--db", dbPath]);
    assert.equal(listed.status, 0, listed.stderr);
    assert.deepEqual(lastJson(listed.stdout).deckKeys, []);

    store = createDeckKeyStore({ path: dbPath });
    try {
      assert.equal(store.get({ deckId: LEADER_DECK }), null);
    } finally {
      store.close();
    }

    for (const output of outputs) {
      assert.equal(output.includes(deckKey), false, "the first key must never be printed");
      assert.equal(output.includes(replacementKey), false, "the replacement key must never be printed");
      assert.equal(output.includes(upperReplacementKey), false, "the uppercase-casing replacement key must never be printed");
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("deck-key rejects a non-UUID deck, empty stdin and a whitespace token without echoing input", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-deck-keys-invalid-"));
  const dbPath = join(root, "dispatcher.db");
  const env = { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_STATE_DIR: join(root, "state") };
  delete env.AGENT_RUNNER_TRANSPORT;
  const badDeck = "not-a-deck-uuid-secret-deck";
  const secretToken = "adg_should-never-be-printed";
  try {
    const badDeckRun = await run(["deck-key", "set", "--deck", badDeck, "--db", dbPath], { env, input: `${secretToken}\n` });
    assert.notEqual(badDeckRun.status, 0, "a non-UUID --deck must fail");
    assert.equal(`${badDeckRun.stdout}\n${badDeckRun.stderr}`.includes(badDeck), false);
    assert.equal(`${badDeckRun.stdout}\n${badDeckRun.stderr}`.includes(secretToken), false);

    const emptyRun = await run(["deck-key", "set", "--deck", LEADER_DECK, "--db", dbPath], { env, input: "" });
    assert.notEqual(emptyRun.status, 0, "empty stdin must fail");
    assert.equal(`${emptyRun.stdout}\n${emptyRun.stderr}`.includes(secretToken), false);

    const whitespaceToken = `${secretToken} word`;
    const whitespaceRun = await run(["deck-key", "set", "--deck", LEADER_DECK, "--db", dbPath], { env, input: `${whitespaceToken}\n` });
    assert.notEqual(whitespaceRun.status, 0, "stdin with whitespace inside the token must fail");
    assert.equal(`${whitespaceRun.stdout}\n${whitespaceRun.stderr}`.includes(whitespaceToken), false);
    assert.equal(`${whitespaceRun.stdout}\n${whitespaceRun.stderr}`.includes(secretToken), false);

    const listed = await run(["deck-key", "list", "--db", dbPath], { env });
    assert.equal(listed.status, 0, listed.stderr);
    assert.deepEqual(lastJson(listed.stdout).deckKeys, [], "nothing was stored by the rejected sets");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("deck-key is named in agent-runner --help", async () => {
  const result = await run(["--help"], { env: { ...process.env, NODE_NO_WARNINGS: "1" } });
  assert.equal(result.status, 0, result.stderr);
  assert.ok(result.stdout.includes("deck-key"), "--help must name deck-key so box feature detection finds it");
});

test("submit is refused deck_key_missing when Runner holds no key for the deck, dry-run agrees, and deck-key set admits it", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-deck-key-missing-"));
  const stateDir = join(root, "state");
  const dbPath = join(stateDir, "dispatcher.db");
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
  const client = createSubmitClient({
    transport: createHttpTransport({ endpoint }),
    ownerId: "leader:personal",
    grantId: "grant-leader-personal-edit-1",
    authReference: issued.reference,
  });
  const expectedMessage = `Runner holds no Deck key for deck ${LEADER_DECK}; run box setup or: agent-runner deck-key set --deck ${LEADER_DECK}`;
  try {
    // The deck is on the submitter's Runner grant, but Runner holds no
    // stored Deck key for it: refused deck_key_missing, zero jobs.
    await assert.rejects(client.submit(makeJob("rrun-nokey-1")), (error) => {
      assert.equal(error.code, "deck_key_missing");
      assert.equal(error.message, expectedMessage);
      return true;
    });
    assert.deepEqual(await client.list(), [], "a deck_key_missing refusal stores no job");

    // submit --dry-run prints the same verdict and stores nothing.
    const jobFile = join(root, "job.json");
    writeFileSync(jobFile, JSON.stringify(makeJob("rrun-nokey-1")));
    const dryEnv = {
      ...process.env,
      NODE_NO_WARNINGS: "1",
      AGENT_RUNNER_STATE_DIR: stateDir,
      AGENT_RUNNER_OWNER_ID: "leader:personal",
      AGENT_RUNNER_GRANT_ID: issued.grantId,
      AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
    };
    delete dryEnv.AGENT_RUNNER_TRANSPORT;
    delete dryEnv.AGENT_RUNNER_LEADERS;
    const dryRun = await run(["submit", "--dry-run", "--db", dbPath, "--job", jobFile], { env: dryEnv });
    assert.notEqual(dryRun.status, 0, "dry-run exits nonzero on deck_key_missing");
    assert.ok(dryRun.stderr.includes("deck_key_missing"), dryRun.stderr);
    assert.ok(dryRun.stderr.includes(expectedMessage), dryRun.stderr);
    assert.deepEqual(await client.list(), [], "dry-run stored nothing");

    // After deck-key set for that deck the same submit is accepted.
    const setKey = await run(["deck-key", "set", "--deck", LEADER_DECK, "--db", dbPath], { env: dryEnv, input: "adg_nokey-case-key\n" });
    assert.equal(setKey.status, 0, setKey.stderr);
    assert.equal((await client.submit(makeJob("rrun-nokey-1"))).status, "queued");
    assert.equal((await client.list()).length, 1);
  } finally {
    client.close();
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("submit --dry-run without a local dispatcher database does not invent deck_key_missing for a remote dispatcher holding the key", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-deck-key-remote-dryrun-"));
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
  seedDeckKey(service.dispatcher, LEADER_DECK);
  const client = createSubmitClient({
    transport: createHttpTransport({ endpoint }),
    ownerId: "leader:personal",
    grantId: "grant-leader-personal-edit-1",
    authReference: issued.reference,
  });
  try {
    const jobFile = join(root, "job.json");
    writeFileSync(jobFile, JSON.stringify(makeJob("rrun-remote-dryrun-1")));
    // No local dispatcher database (empty state dir, no --db) and a
    // non-fixture HTTP transport to a dispatcher that does hold the key:
    // the CLI cannot see the remote key store, so it must not invent a
    // deck_key_missing refusal — it accepts with a note that key presence
    // is checked at the dispatcher, and stores nothing.
    const dryEnv = {
      ...process.env,
      NODE_NO_WARNINGS: "1",
      AGENT_RUNNER_STATE_DIR: join(root, "elsewhere"),
      AGENT_RUNNER_DISPATCHER: endpoint,
      AGENT_RUNNER_LEADERS: `personal:${LEADER_DECK}`,
      AGENT_RUNNER_OWNER_ID: "leader:personal",
      AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
    };
    delete dryEnv.AGENT_RUNNER_TRANSPORT;
    const dryRun = await run(["submit", "--dry-run", "--job", jobFile], { env: dryEnv });
    assert.equal(dryRun.status, 0, dryRun.stderr);
    const verdict = lastJson(dryRun.stdout);
    assert.equal(verdict.accept, true);
    assert.match(verdict.note ?? "", /checked at the dispatcher/);
    assert.equal(`${dryRun.stdout}\n${dryRun.stderr}`.includes("deck_key_missing"), false);
    assert.deepEqual(await client.list(), [], "remote dry-run stored nothing");
    // The real submit over HTTP is accepted too, so the dry-run verdict
    // matches the verdict a real submit gets.
    assert.equal((await client.submit(makeJob("rrun-remote-dryrun-1"))).status, "queued");
  } finally {
    client.close();
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("a deck outside the submitter's grant gets the grant refusal, not deck_key_missing, with or without a stored key", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-deck-key-order-"));
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {} });
  try {
    const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
    const grant = service.grants.authenticate({
      ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference,
    });
    const principal = { ownerId: "leader:personal" };
    const outsideGrant = (id) => assert.rejects(
      service.dispatcher.submit({ principal, job: makeJob(id, { deckId: PLANNER_DECK }), grant }),
      (error) => {
        assert.notEqual(error.code, "deck_key_missing");
        assert.match(error.message, /job\.deckId must match the deck bound to the grant/);
        return true;
      },
    );
    // No key stored for the outside deck: still the grant refusal, so the
    // submitter learns nothing about which decks have keys.
    await outsideGrant("rrun-outside-1");
    // With a key stored for the outside deck: the same grant refusal.
    seedDeckKey(service.dispatcher, PLANNER_DECK);
    await outsideGrant("rrun-outside-2");
    assert.deepEqual(await service.dispatcher.list({ principal }), [], "both refusals stored no job");
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("admin routes drain and undrain an enrolled HTTP node with the admin token only", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-admin-drain-"));
  const stateDir = join(root, "state");
  let nowMs = 1_800_000_000_000;
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {}, now: () => nowMs });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const base = `http://${endpoint}`;
  const nodeId = "admin-drain-node";
  seedDeckKey(service.dispatcher, LEADER_DECK);
  const postAdmin = async (path, body, token) => {
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...(token !== undefined ? { authorization: `Bearer ${token}` } : {}) },
      body: JSON.stringify(body),
    });
    return { status: response.status, body: await response.json() };
  };
  try {
    const adminToken = readFileSync(join(stateDir, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const token = await adminProxy.createEnrolmentToken({ nodeId });
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId,
      capabilities: ["read", "write"],
      runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      labels: { host: "vps" },
      os: "linux/x64",
      headroom: healthyHeadroomSample(nowMs),
    });
    const credential = enrolled.credential;
    const before = await service.dispatcher.getNode({ nodeId });

    // Missing and wrong bearers are refused and leave the row unchanged.
    for (const badToken of [undefined, "not-the-admin-token"]) {
      for (const path of ["/v1/admin/node-drain", "/v1/admin/node-undrain"]) {
        const refused = await postAdmin(path, { nodeId }, badToken);
        assert.equal(refused.status, 401, `${path} without the admin token must be 401`);
        assert.equal(refused.body.error.code, "unauthorized");
      }
    }
    assert.deepEqual(await service.dispatcher.getNode({ nodeId }), before);

    // An unknown node with a valid token errors and creates no row.
    const unknown = await postAdmin("/v1/admin/node-drain", { nodeId: "no-such-node" }, adminToken);
    assert.notEqual(unknown.status, 200);
    assert.equal(unknown.body.error.code, "not_found");
    await assert.rejects(service.dispatcher.getNode({ nodeId: "no-such-node" }), (error) => error.code === "not_found");
    assert.equal((await service.dispatcher.listNodes()).some((n) => n.nodeId === "no-such-node"), false);

    // The admin token alone drains the node; its credential is then refused work.
    const drained = await postAdmin("/v1/admin/node-drain", { nodeId }, adminToken);
    assert.equal(drained.status, 200);
    assert.equal(drained.body.result.nodeId, nodeId);
    assert.equal(drained.body.result.state, "draining");
    assert.equal(drained.body.result.draining, true);
    assert.equal(drained.body.result.available, false);
    await assert.rejects(proxy.claimNext({ nodeId, credential }), (error) => error.code === "node_unavailable");

    // Undraining the online node restores it and it can claim again.
    const undrained = await adminProxy.adminUndrainNode({ nodeId });
    assert.equal(undrained.state, "active");
    assert.equal(undrained.draining, false);
    assert.equal(undrained.available, true);
    await service.dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: makeJob("rrun-admin-drain-1") });
    assert.equal((await proxy.claimNext({ nodeId, credential })).jobId, "rrun-admin-drain-1");

    // Drain again (via the client method), take the node offline, and
    // undrain: the flag clears but the node stays offline.
    const redrained = await adminProxy.adminDrainNode({ nodeId });
    assert.equal(redrained.state, "draining");
    assert.equal(redrained.draining, true);
    nowMs += 181_000;
    await service.dispatcher.expireStaleNodes();
    const offline = await service.dispatcher.getNode({ nodeId });
    assert.equal(offline.state, "offline");
    assert.equal(offline.draining, true);
    const badUndrain = await postAdmin("/v1/admin/node-undrain", { nodeId }, "not-the-admin-token");
    assert.equal(badUndrain.status, 401);
    assert.equal(badUndrain.body.error.code, "unauthorized");
    assert.deepEqual(await service.dispatcher.getNode({ nodeId }), offline);
    const undrainedOffline = await postAdmin("/v1/admin/node-undrain", { nodeId }, adminToken);
    assert.equal(undrainedOffline.status, 200);
    assert.equal(undrainedOffline.body.result.state, "offline");
    assert.equal(undrainedOffline.body.result.draining, false);
    assert.equal(undrainedOffline.body.result.available, false);
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("CLI admin drain/undrain read the admin token from env and from the state dir, never the node credential", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-admin-cli-"));
  const stateDir = join(root, "state");
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const nodeId = "cli-admin-node";
  const outputs = [];
  try {
    const adminToken = readFileSync(join(stateDir, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const token = await adminProxy.createEnrolmentToken({ nodeId });
    const enrolled = await proxy.enrolNodeWithToken({
      enrolmentToken: token.enrolmentToken,
      nodeId,
      capabilities: ["read", "write"],
      runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
      labels: { host: "vps" },
      os: "linux/x64",
      headroom: healthyHeadroomSample(),
    });
    const credential = enrolled.credential;
    const cli = async (args, env) => {
      const result = await run(args, { env });
      outputs.push(`${result.stdout}\n${result.stderr}`);
      return result;
    };
    const baseEnv = { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_STATE_DIR: stateDir };
    delete baseEnv.AGENT_RUNNER_TRANSPORT;
    delete baseEnv.AGENT_RUNNER_ADMIN_TOKEN;
    delete baseEnv.AGENT_RUNNER_NODE_CREDENTIAL;
    delete baseEnv.AGENT_RUNNER_DISPATCHER;
    delete baseEnv.RUNNER_DISPATCHER_ENDPOINT;

    // Token from AGENT_RUNNER_ADMIN_TOKEN, endpoint from --dispatcher.
    const envRun = await cli(
      ["admin", "drain", nodeId, "--dispatcher", endpoint],
      { ...baseEnv, AGENT_RUNNER_ADMIN_TOKEN: adminToken },
    );
    assert.equal(envRun.status, 0, envRun.stderr);
    let record = lastJson(envRun.stdout);
    assert.equal(record.nodeId, nodeId);
    assert.equal(record.state, "draining");
    assert.equal(record.draining, true);
    assert.equal(record.available, false);
    const envUndrain = await cli(
      ["admin", "undrain", nodeId, "--dispatcher", endpoint],
      { ...baseEnv, AGENT_RUNNER_ADMIN_TOKEN: adminToken },
    );
    assert.equal(envUndrain.status, 0, envUndrain.stderr);
    record = lastJson(envUndrain.stdout);
    assert.equal(record.state, "active");
    assert.equal(record.draining, false);
    assert.equal(record.available, true);

    // Token from <state dir>/admin-token, endpoint from RUNNER_DISPATCHER_ENDPOINT.
    const fileEnv = { ...baseEnv, RUNNER_DISPATCHER_ENDPOINT: endpoint };
    const fileRun = await cli(["admin", "drain", nodeId], fileEnv);
    assert.equal(fileRun.status, 0, fileRun.stderr);
    record = lastJson(fileRun.stdout);
    assert.equal(record.state, "draining");
    assert.equal(record.draining, true);
    const fileUndrain = await cli(["admin", "undrain", nodeId], fileEnv);
    assert.equal(fileUndrain.status, 0, fileUndrain.stderr);
    assert.equal(lastJson(fileUndrain.stdout).state, "active");

    // No token anywhere: non-zero, naming the missing admin-token path.
    const emptyState = join(root, "empty-state");
    const missing = await cli(
      ["admin", "drain", nodeId, "--dispatcher", endpoint],
      { ...baseEnv, AGENT_RUNNER_STATE_DIR: emptyState },
    );
    assert.notEqual(missing.status, 0, "admin drain without a token must fail");
    assert.ok(missing.stderr.includes(join(emptyState, "admin-token")), missing.stderr);

    for (const output of outputs) {
      assert.equal(output.includes(adminToken), false, "the admin token must never be printed");
      assert.equal(output.includes(credential), false, "the node credential must never be printed");
    }
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});


// -- input files over the HTTP door + CLI (NOT-1456) --------------------------

import { createHash } from "node:crypto";

test("HTTP door: CLI submit --input-file stages and submits; missing or extra --input-file fails invalid_job with no job stored", { timeout: 60_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-input-"));
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {} });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const issued = service.grants.issue({ ownerId: "leader:personal", deckIds: [LEADER_DECK] });
  seedDeckKey(service.dispatcher, LEADER_DECK);
  const client = createSubmitClient({
    transport: createHttpTransport({ endpoint }),
    ownerId: "leader:personal",
    grantId: issued.grantId,
    authReference: issued.reference,
  });
  try {
    const buf = Buffer.from("over the http door");
    const sha256 = createHash("sha256").update(buf).digest("hex");
    const localFile = join(root, "local.bin");
    writeFileSync(localFile, buf);
    const repo = {
      repository: "not-so-fat/agent-runner",
      ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    };
    const makeCliJob = (id) => ({
      contractVersion: "2.0.0",
      id,
      clientId: "claude",
      prompt: "Read the attachment.",
      mode: "edit",
      deckId: LEADER_DECK,
      workspace: repo,
      wakeTarget: id,
      inputFiles: [{ path: "a/b.bin", sha256, sizeBytes: buf.length }],
    });
    const env = {
      ...process.env,
      AGENT_RUNNER_STATE_DIR: join(root, "state"),
      AGENT_RUNNER_DISPATCHER: endpoint,
      AGENT_RUNNER_OWNER_ID: "leader:personal",
      AGENT_RUNNER_GRANT_ID: issued.grantId,
      AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
    };
    delete env.AGENT_RUNNER_TRANSPORT;
    delete env.AGENT_RUNNER_FIXTURE;

    const jobFile = join(root, "job.json");
    writeFileSync(jobFile, JSON.stringify(makeCliJob("rrun-input-cli-1")));
    const submitted = await run(["submit", "--job", jobFile, "--input-file", `a/b.bin=${localFile}`], { env });
    assert.equal(submitted.status, 0, submitted.stderr);
    assert.equal((await client.list()).length, 1, "the staged CLI submit stored one job");

    // Missing --input-file: invalid_job before any request reaches the dispatcher.
    const missingJob = join(root, "job-missing.json");
    writeFileSync(missingJob, JSON.stringify(makeCliJob("rrun-input-cli-missing")));
    const missing = await run(["submit", "--job", missingJob], { env });
    assert.notEqual(missing.status, 0);
    assert.match(missing.stderr, /invalid_job/);
    assert.match(missing.stderr, /inputFiles/);
    assert.equal((await client.list()).length, 1, "no job stored for the missing binding");

    // Extra --input-file: also invalid_job, nothing stored.
    const extraJob = join(root, "job-extra.json");
    writeFileSync(extraJob, JSON.stringify(makeCliJob("rrun-input-cli-extra")));
    const extra = await run(["submit", "--job", extraJob, "--input-file", `a/b.bin=${localFile}`, "--input-file", `c/d.bin=${localFile}`], { env });
    assert.notEqual(extra.status, 0);
    assert.match(extra.stderr, /invalid_job/);
    assert.match(extra.stderr, /inputFiles/);
    assert.equal((await client.list()).length, 1, "no job stored for the extra binding");
  } finally {
    client.close();
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// -- admin retire (NOT-1639) ---------------------------------------------------

test("CLI admin retire removes an offline node with the admin token only, idempotently; busy node needs --force; audit is durable and secret-free", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-http-admin-retire-"));
  const stateDir = join(root, "state");
  let nowMs = 1_800_000_000_000;
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir, log: () => {}, now: () => nowMs });
  const endpoint = `127.0.0.1:${service.address.port}`;
  const base = `http://${endpoint}`;
  const offlineId = "node-retire-offline";
  const workerId = "node-retire-worker";
  const busyId = "node-retire-busy";
  seedDeckKey(service.dispatcher, LEADER_DECK);
  const postAdmin = async (path, body, token) => {
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...(token !== undefined ? { authorization: `Bearer ${token}` } : {}) },
      body: JSON.stringify(body),
    });
    return { status: response.status, body: await response.json() };
  };
  const outputs = [];
  try {
    const adminToken = readFileSync(join(stateDir, "admin-token"), "utf8").trim();
    const adminProxy = createHttpNodeDispatcher({ endpoint, adminToken });
    const proxy = createHttpNodeDispatcher({ endpoint });
    const enrol = async (nodeId) => {
      const token = await adminProxy.createEnrolmentToken({ nodeId });
      return proxy.enrolNodeWithToken({
        enrolmentToken: token.enrolmentToken, nodeId,
        capabilities: ["read", "write"], runtimeCapabilities: CLAUDE_ANTHROPIC_CAPABILITIES,
        labels: { host: "vps" }, os: "linux/x64",
        headroom: healthyHeadroomSample(nowMs),
      });
    };
    const offlineCred = (await enrol(offlineId)).credential;
    const workerCred = (await enrol(workerId)).credential;
    const busyCred = (await enrol(busyId)).credential;

    // Offline fixture: silence past the stale horizon raises node_lost.
    nowMs += 181_000;
    await service.dispatcher.expireStaleNodes();
    assert.equal((await service.dispatcher.getNode({ nodeId: offlineId })).state, "offline");

    // Unauthenticated retire attempts are refused without mutation.
    const before = await service.dispatcher.getNode({ nodeId: offlineId });
    for (const badToken of [undefined, "not-the-admin-token"]) {
      const refused = await postAdmin("/v1/admin/node-retire", { nodeId: offlineId }, badToken);
      assert.equal(refused.status, 401);
      assert.equal(refused.body.error.code, "unauthorized");
    }
    assert.deepEqual(await service.dispatcher.getNode({ nodeId: offlineId }), before);
    assert.deepEqual(await service.dispatcher.listAdminAuditEvents(), [], "refused requests write no audit event");

    const cli = async (args, env) => {
      const result = await run(args, { env });
      outputs.push(`${result.stdout}\n${result.stderr}`);
      return result;
    };
    const baseEnv = { ...process.env, NODE_NO_WARNINGS: "1", AGENT_RUNNER_STATE_DIR: stateDir, AGENT_RUNNER_ADMIN_TOKEN: adminToken };
    delete baseEnv.AGENT_RUNNER_NODE_CREDENTIAL;
    delete baseEnv.AGENT_RUNNER_TRANSPORT;

    // Busy node fixture (the worker stays the live replacement).
    await proxy.heartbeatNode({ nodeId: busyId, credential: busyCred, headroom: healthyHeadroomSample(nowMs) });
    await proxy.heartbeatNode({ nodeId: workerId, credential: workerCred, headroom: healthyHeadroomSample(nowMs) });
    await service.dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: makeJob("rrun-retire-busy-1") });
    assert.equal((await proxy.claimNext({ nodeId: busyId, credential: busyCred })).jobId, "rrun-retire-busy-1");

    // Default retire of the busy node via CLI: nonzero, running-job reason, intact.
    const busyRefused = await cli(["admin", "retire", busyId, "--dispatcher", endpoint], baseEnv);
    assert.notEqual(busyRefused.status, 0, "busy retire without --force must fail");
    assert.match(`${busyRefused.stdout}\n${busyRefused.stderr}`, /running/);
    assert.match(`${busyRefused.stdout}\n${busyRefused.stderr}`, /rrun-retire-busy-1/);
    assert.equal((await service.dispatcher.getNode({ nodeId: busyId })).state, "active");
    assert.equal((await service.dispatcher.getNode({ nodeId: busyId })).credentialBound, true);
    assert.equal((await service.dispatcher.status({ principal: { ownerId: "leader:personal" }, jobId: "rrun-retire-busy-1" })).status, "running");
    assert.equal((await service.dispatcher.heartbeatNode({ nodeId: busyId, credential: busyCred })).state, "active");

    // --force succeeds and applies the existing lost-job handling to that node only.
    const busyForced = await cli(["admin", "retire", busyId, "--force", "--dispatcher", endpoint], baseEnv);
    assert.equal(busyForced.status, 0, busyForced.stderr);
    let record = lastJson(busyForced.stdout);
    assert.equal(record.nodeId, busyId);
    assert.equal(record.state, "removed");
    assert.deepEqual(record.lostJobIds, ["rrun-retire-busy-1"]);
    assert.equal((await service.dispatcher.status({ principal: { ownerId: "leader:personal" }, jobId: "rrun-retire-busy-1" })).status, "lost");

    // Offline fixture retires through the authenticated CLI without its credential.
    const retiredRun = await cli(["admin", "retire", offlineId, "--dispatcher", endpoint], baseEnv);
    assert.equal(retiredRun.status, 0, retiredRun.stderr);
    record = lastJson(retiredRun.stdout);
    assert.equal(record.nodeId, offlineId);
    assert.equal(record.state, "removed");
    assert.equal(record.credentialBound, false);

    // Repeat: still exit 0, no duplicate transition, count or audit event.
    const repeatRun = await cli(["admin", "retire", offlineId, "--dispatcher", endpoint], baseEnv);
    assert.equal(repeatRun.status, 0, repeatRun.stderr);
    record = lastJson(repeatRun.stdout);
    assert.equal(record.nodeId, offlineId);
    assert.equal(record.state, "removed");
    assert.deepEqual(record.lostJobIds, []);
    const repeatHttp = await postAdmin("/v1/admin/node-retire", { nodeId: offlineId }, adminToken);
    assert.equal(repeatHttp.status, 200);
    assert.equal(repeatHttp.body.result.alreadyRemoved, true);

    // Durable audit: target, admin action, time, force flag, outcome — no secrets.
    const audits = await service.dispatcher.listAdminAuditEvents();
    const offlineAudits = audits.filter((a) => a.nodeId === offlineId);
    assert.equal(offlineAudits.length, 1, "exactly one audit event for the offline fixture");
    assert.equal(audits.filter((a) => a.nodeId === busyId).length, 1);
    assert.equal(offlineAudits[0].force, false);
    assert.equal(audits.find((a) => a.nodeId === busyId).force, true);
    for (const audit of [...offlineAudits, audits.find((a) => a.nodeId === busyId)]) {
      assert.match(audit.action, /retire/);
      assert.equal(audit.outcome, "removed");
      assert.equal(Number.isFinite(audit.ts), true);
      const serialized = JSON.stringify(audit);
      for (const secret of [adminToken, offlineCred, busyCred, workerCred]) {
        assert.equal(serialized.includes(secret), false, "audit must never carry a secret");
      }
    }

    // Old credential fails; the replacement worker still authenticates.
    await assert.rejects(proxy.heartbeatNode({ nodeId: offlineId, credential: offlineCred }), (e) => e.code === "unauthorized");
    await assert.rejects(proxy.claimNext({ nodeId: offlineId, credential: offlineCred }), (e) => e.code === "unauthorized");
    assert.equal((await proxy.heartbeatNode({ nodeId: workerId, credential: workerCred })).state, "active");

    // Fleet snapshot after retirement: ID gone, only summary.removed counts it.
    const snapshot = await service.dispatcher.fleetSnapshot();
    assert.equal(snapshot.nodes.some((n) => n.nodeId === offlineId), false);
    assert.equal(snapshot.nodes.some((n) => n.nodeId === busyId), false);
    assert.equal(snapshot.summary.removed, 2);
    for (const output of outputs) {
      assert.equal(output.includes(adminToken), false, "the admin token must never be printed");
      assert.equal(output.includes(offlineCred), false, "the node credential must never be printed");
      assert.equal(output.includes(busyCred), false);
    }
  } finally {
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});
