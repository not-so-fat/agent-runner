// NOT-1410: CLI sign-in probes, the one eligibility rule (submit / claim /
// status), blocked expiry, heartbeat version+report, fleet feasibility read
// and submit --dry-run eligibility.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { chmodSync, mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import test from "node:test";

import {
  discoverLocalCapabilities,
} from "../src/adapters.js";
import { eligibility, nodeCompatibility } from "../src/eligibility.js";
import { createJobDispatcher } from "../src/jobs.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";

const execFileAsync = promisify(execFile);
const SENTINEL = "SENTINEL_SECRET_1410";

function fakeBinDir(scripts) {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-fakebin-"));
  for (const [name, body] of Object.entries(scripts)) {
    const path = join(dir, name);
    writeFileSync(path, `#!/bin/sh\n${body}\n`);
    chmodSync(path, 0o755);
  }
  const home = mkdtempSync(join(tmpdir(), "agent-runner-home-"));
  return { dir, home, env: { PATH: `${dir}:/usr/bin:/bin`, HOME: home } };
}

const OK = (extra = "") =>
  `echo "probe output ${SENTINEL}"\n${extra}\nexit 0`;
const FAIL = `echo "probe output ${SENTINEL}"\nexit 1`;
const SLOW = `echo "probe output ${SENTINEL}"\nsleep 10\nexit 0`;

test("fake cursor-agent status exit 0 with no CURSOR_API_KEY reports cursor yes (red on main)", () => {
  const { env } = fakeBinDir({ "cursor-agent": OK() });
  const view = discoverLocalCapabilities({ env });
  assert.equal(view.clients.cursor.state, "yes");
  assert.equal(view.clients.cursor.auth, true);
  assert.ok(!JSON.stringify(view).includes(SENTINEL), "probe output is never stored");
});

for (const [runtime, binary, probeCmd, envKey] of [
  ["claude", "claude", "claude auth status", "ANTHROPIC_API_KEY"],
  ["codex", "codex", "codex login status", "OPENAI_API_KEY"],
  ["cursor", "cursor-agent", "cursor-agent status", "CURSOR_API_KEY"],
]) {
  test(`${runtime}: status exit 0 gives yes, exit 1 gives no with reason, timeout gives unknown, no probe output stored`, () => {
    const pass = discoverLocalCapabilities({ env: fakeBinDir({ [binary]: OK() }).env });
    assert.equal(pass.clients[runtime].state, "yes", runtime);

    const fail = discoverLocalCapabilities({ env: fakeBinDir({ [binary]: FAIL }).env });
    assert.equal(fail.clients[runtime].state, "no", runtime);
    assert.match(fail.clients[runtime].reason, new RegExp(`^no: ${probeCmd.replaceAll(" ", "\\s")} exited 1$`));
    assert.ok(!JSON.stringify(fail).includes(SENTINEL));

    const slow = discoverLocalCapabilities({
      env: fakeBinDir({ [binary]: SLOW }).env,
      probeTimeoutMs: 150,
    });
    assert.equal(slow.clients[runtime].state, "unknown", runtime);
    assert.equal(slow.clients[runtime].reason, "unknown: probe timed out");
    assert.ok(!JSON.stringify(slow).includes(SENTINEL));

    const missing = discoverLocalCapabilities({ env: fakeBinDir({}).env });
    assert.equal(missing.clients[runtime].state, "no", runtime);
    assert.equal(missing.clients[runtime].reason, "no: binary not found");

    // Env keys still count as yes without a probe (the fake fails).
    const envYes = discoverLocalCapabilities({
      env: { ...fakeBinDir({ [binary]: FAIL }).env, [envKey]: "key-from-env" },
    });
    assert.equal(envYes.clients[runtime].state, "yes", runtime);
    assert.ok(!JSON.stringify(envYes).includes("key-from-env"));
  });
}

test("muse keeps today's auth-file check and Meta env key counts for Ember", () => {
  const { env, home } = fakeBinDir({ muse: "exit 0", claude: FAIL });
  mkdirSync(join(home, ".config", "muse"), { recursive: true });
  writeFileSync(join(home, ".config", "muse", "auth.json"), JSON.stringify({
    providers: { muse: { api_key: "muse-key" }, meta: { api_key: "meta-key" } },
  }));
  const view = discoverLocalCapabilities({ env });
  assert.equal(view.clients.muse.state, "yes");
  assert.equal(view.meta.available, true);
  assert.equal(view.ember, true);
  // Claude itself is not signed in (probe fails, no Anthropic env key),
  // but the Ember model constraint is met via the Meta key.
  assert.equal(view.clients.claude.state, "no");
});

test("#73 behaviour: a Claude sign-in seen only by `claude auth status` is reported yes", () => {
  const { env } = fakeBinDir({ claude: OK() });
  const view = discoverLocalCapabilities({ env });
  assert.equal(view.clients.claude.state, "yes");
  assert.ok(view.clients.claude.providers.includes("anthropic"));
});

// -- eligibility table -------------------------------------------------------

function report(overrides = {}) {
  const client = (state, extra = {}) => ({
    binary: true,
    auth: state === "yes",
    available: state === "yes",
    provider: null,
    providers: state === "yes" ? ["anthropic"] : [],
    state,
    reason: state === "yes" ? "yes: signed in" : state === "unknown" ? "unknown: probe timed out" : "no: claude auth status exited 1",
    ...extra,
  });
  return {
    clients: {
      claude: client("yes"),
      codex: client("yes", { providers: ["openai"] }),
      cursor: client("yes", { providers: ["cursor"] }),
      muse: client("yes", { providers: ["meta"] }),
      ...(overrides.clients ?? {}),
    },
    meta: overrides.meta ?? { available: false, source: null, provider: null },
    ember: overrides.ember ?? false,
  };
}

function node(overrides = {}) {
  return {
    nodeId: "node-1",
    labels: { host: "vps" },
    kind: "local-vps",
    state: "active",
    available: true,
    draining: false,
    capabilities: ["read", "write"],
    freeRamMb: 8192,
    heartbeatAt: 1_000,
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: report(),
    ...overrides,
  };
}

function job(overrides = {}) {
  return {
    id: "job-1",
    clientId: "claude",
    model: "claude-opus-4-1",
    constraints: { capabilities: ["read"] },
    ...overrides,
  };
}

test("eligibility table: one case per ordered reason, plus missing report and unknown state", () => {
  const cases = [
    ["capability report missing", job(), node({ runtimeCapabilities: null }),
      { ok: false, kind: "never", match: /incompatible: capability report missing/ }],
    ["runnerVersion below minimum", job(), node({ runnerVersion: "0.1.0" }),
      { ok: false, kind: "never", match: /incompatible: runnerVersion 0\.1\.0 below/ }],
    ["host mismatch", job({ placement: { host: "mac" }, constraints: { capabilities: ["read"] } }), node(),
      { ok: false, kind: "never", match: /host mismatch: job requires host mac/ }],
    ["remote opt-in for non-dispatcher host",
      job({ placement: { host: "mac" }, constraints: { capabilities: ["read"] } }),
      node({ labels: { host: "mac" } }),
      { ok: false, kind: "never", match: /remote opt-in/ }],
    ["runtime signed out", job(),
      node({ runtimeCapabilities: report({ clients: { claude: { state: "no", reason: "no: claude auth status exited 1", providers: [], auth: false, available: false, binary: true } } }) }),
      { ok: false, kind: "never", match: /claude: no: claude auth status exited 1/ }],
    ["ember model needs Meta key",
      job({ model: "muse-ember-1" }),
      node({ runtimeCapabilities: report({ meta: { available: false, source: null, provider: null } }) }),
      { ok: false, kind: "never", match: /Meta API key/ }],
    ["resume only on its node", job({ originalNodeId: "node-other" }), node(),
      { ok: false, kind: "never", match: /resume.*only on node node-other/ }],
    ["node offline", job(), node({ state: "offline", available: false }),
      { ok: false, kind: "not_now", match: /offline/ }],
    ["node draining", job(), node({ draining: true, state: "draining", available: false }),
      { ok: false, kind: "not_now", match: /draining/ }],
    ["memory headroom", job({ constraints: { capabilities: ["read"], minRamMb: 99999 } }), node(),
      { ok: false, kind: "not_now", match: /insufficient memory/ }],
  ];
  for (const [name, j, n, want] of cases) {
    const verdict = eligibility(j, n);
    assert.equal(verdict.ok, false, name);
    assert.equal(verdict.kind, want.kind, `${name}: ${JSON.stringify(verdict)}`);
    assert.match(verdict.reason, want.match, name);
  }

  // State unknown is schedulable.
  const unknownNode = node({
    runtimeCapabilities: report({
      clients: { claude: { state: "unknown", reason: "unknown: probe timed out", providers: [], auth: false, available: false, binary: true } },
    }),
  });
  assert.deepEqual(eligibility(job(), unknownNode), { ok: true });

  // Happy paths: plain eligible, Ember with Meta key (even when the
  // Anthropic probe says no), and remote opt-in on the Mac host.
  assert.deepEqual(eligibility(job(), node()), { ok: true });
  const emberNode = node({
    runtimeCapabilities: report({
      clients: { claude: { state: "no", reason: "no: claude auth status exited 1", providers: ["meta"], auth: false, available: false, binary: true } },
      meta: { available: true, source: "env", provider: "meta" },
      ember: true,
    }),
  });
  assert.deepEqual(eligibility(job({ model: "muse-ember-1" }), emberNode), { ok: true });
  assert.deepEqual(
    eligibility(
      job({ placement: { host: "mac", remote: true }, constraints: { capabilities: ["read"], remote: true } }),
      node({ labels: { host: "mac" } }),
    ),
    { ok: true },
  );

  // Order: compatibility beats host; runtime beats meta.
  assert.match(eligibility(job({ placement: { host: "mac" } }), node({ runtimeCapabilities: null })).reason, /incompatible/);
});

test("nodeCompatibility: no report or old version is incompatible", () => {
  assert.match(nodeCompatibility(node({ runtimeCapabilities: null })), /^incompatible: capability report missing/);
  assert.match(nodeCompatibility(node({ runnerVersion: "0.0.1" })), /^incompatible: runnerVersion/);
  assert.equal(nodeCompatibility(node()), "compatible");
});

// -- dispatcher integration (service as production constructs it) ------------

function runtimeReport({ claude = "yes", codex = "yes", cursor = "yes", meta = false } = {}) {
  return report({
    clients: {
      claude: {
        binary: true, auth: claude === "yes", available: claude === "yes",
        provider: null, providers: claude === "yes" ? ["anthropic"] : [],
        state: claude, reason: claude === "yes" ? "yes: signed in" : `no: claude auth status exited 1`,
      },
      codex: {
        binary: true, auth: codex === "yes", available: codex === "yes",
        provider: null, providers: codex === "yes" ? ["openai"] : [],
        state: codex, reason: codex === "yes" ? "yes: signed in" : "no: codex login status exited 1",
      },
      cursor: {
        binary: true, auth: cursor === "yes", available: cursor === "yes",
        provider: null, providers: cursor === "yes" ? ["cursor"] : [],
        state: cursor, reason: cursor === "yes" ? "yes: signed in" : "no: cursor-agent status exited 1",
      },
    },
    meta: meta
      ? { available: true, source: "env", provider: "meta" }
      : { available: false, source: null, provider: null },
    ember: meta,
  });
}

async function enroll(d, overrides = {}) {
  return d.enrollNode({
    nodeId: "node-1",
    capabilities: ["read", "write"],
    labels: { host: "vps" },
    freeRamMb: 8192,
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: runtimeReport(),
    ...overrides,
  });
}

let jobCounter = 0;
function submitJob(overrides = {}) {
  jobCounter += 1;
  return {
    contractVersion: "1.0.0",
    accountId: "acct-1",
    id: `job-1410-${jobCounter}`,
    idempotencyKey: `idem-1410-${jobCounter}`,
    owner: { id: "owner-1" },
    clientId: "claude",
    prompt: "do the thing",
    mode: "readonly",
    deckId: "deck-1",
    profileId: "profile-readonly",
    workspace: { path: "/tmp", ref: "local" },
    constraints: { capabilities: ["read"] },
    resumeAffinity: null,
    outbox: ["job-events:x"],
    callback: { ref: "wake-1" },
    requiredScopes: ["job.readonly"],
    grantId: "grant-1",
    createdAt: 1_700_000_000_000 + jobCounter,
    ...overrides,
  };
}

test("submit rejected unschedulable when every node answers never; nothing stored; awaiting-capacity never returned", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  try {
    await enroll(d, { runtimeCapabilities: runtimeReport({ claude: "no" }) });
    await assert.rejects(
      d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /node-1/);
        assert.match(error.message, /claude: no: claude auth status exited 1/);
        assert.ok(!error.message.includes("awaiting-capacity"));
        return true;
      },
    );
    assert.deepEqual(await d.list({ principal: { ownerId: "owner-1" } }), []);
  } finally { d.close(); }
});

test("a job no node can run yet is queued waiting: <reason>; claim skips never jobs for the oldest ok job", async () => {
  let now = 1_700_000_000_000;
  const d = createJobDispatcher({ path: ":memory:", now: () => now });
  try {
    await enroll(d, { state: undefined });
    // Node goes offline: submit is accepted as waiting (not_now).
    await d.setNodeAvailable("node-1", false);
    const waiting = submitJob({ id: "job-1410-wait", idempotencyKey: "idem-wait" });
    const submitted = await d.submit({ principal: { ownerId: "owner-1" }, job: waiting });
    assert.equal(submitted.status, "queued");
    const st = await d.status({ principal: { ownerId: "owner-1" }, jobId: waiting.id });
    assert.match(st.snapshot.reason, /^waiting: /);
    assert.match(st.snapshot.reason, /offline/);
    assert.ok(!JSON.stringify(st).includes("awaiting-capacity"));

    // Node returns but Claude is signed out (never), then a Codex job it
    // can run is submitted: claim takes the Codex job, skipping the first.
    await d.heartbeatNode({
      nodeId: "node-1", runtimeCapabilities: runtimeReport({ claude: "no", codex: "yes" }),
      runnerVersion: PROTOCOL_VERSION,
    });
    const codexJob = submitJob({ id: "job-1410-codex", idempotencyKey: "idem-codex", clientId: "codex" });
    await d.submit({ principal: { ownerId: "owner-1" }, job: codexJob });
    // The first job now shows blocked (every node never for it).
    const blocked = await d.status({ principal: { ownerId: "owner-1" }, jobId: waiting.id });
    assert.match(blocked.snapshot.reason, /^blocked: /);
    const claim = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claim.jobId, codexJob.id);
  } finally { d.close(); }
});

test("blocked for 10 minutes (fake clock) ends failed: unschedulable with reasons and the terminal event/outbox row", async () => {
  let now = 1_700_000_000_000;
  const d = createJobDispatcher({ path: ":memory:", now: () => now });
  try {
    await enroll(d);
    await d.setNodeAvailable("node-1", false);
    const j = submitJob({ id: "job-1410-blocked", idempotencyKey: "idem-blocked" });
    await d.submit({ principal: { ownerId: "owner-1" }, job: j });
    // Node returns signed out: blocked from here.
    await d.heartbeatNode({
      nodeId: "node-1", runtimeCapabilities: runtimeReport({ claude: "no" }),
      runnerVersion: PROTOCOL_VERSION,
    });
    const blocked = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.match(blocked.snapshot.reason, /^blocked: /);

    now += 11 * 60_000;
    await d.expireStaleNodes();
    const after = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(after.status, "failed");
    assert.match(after.reason, /^unschedulable:/);
    assert.match(after.reason, /claude: no:/);
    const { events } = await d.readEvents({ principal: { ownerId: "owner-1" }, jobId: j.id });
    const terminal = events.find((e) => e.kind === "terminal");
    assert.ok(terminal, "terminal event emitted");
    assert.equal(terminal.payload.status, "failed");
    assert.match(terminal.payload.reason, /^unschedulable:/);
    const callbacks = await d.listCallbacks({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(callbacks.length, 1);
    assert.equal(callbacks[0].status, "pending");
  } finally { d.close(); }
});

test("heartbeat carries runnerVersion and capability report; no-report/old node is incompatible in fleet and claims nothing", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  try {
    await d.enrollNode({ nodeId: "node-legacy", capabilities: ["read", "write"], labels: { host: "vps" } });
    await enroll(d, { nodeId: "node-old", runnerVersion: "0.1.0" });
    await enroll(d, { nodeId: "node-1" });
    const hb = await d.heartbeatNode({
      nodeId: "node-1", runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: runtimeReport({ cursor: "no" }),
    });
    assert.equal(hb.runnerVersion, PROTOCOL_VERSION);
    assert.equal(hb.runtimeCapabilities.clients.cursor.state, "no");

    const fleet = await d.fleetSnapshot({ principal: { ownerId: "owner-1" } });
    const byId = Object.fromEntries(fleet.nodes.map((n) => [n.nodeId, n]));
    assert.match(byId["node-legacy"].compatibility, /^incompatible: capability report missing/);
    assert.match(byId["node-old"].compatibility, /^incompatible: runnerVersion 0\.1\.0/);
    assert.equal(byId["node-1"].compatibility, "compatible");
    assert.equal(byId["node-1"].runnerVersion, PROTOCOL_VERSION);
    assert.equal(byId["node-1"].host, "vps");
    assert.equal(byId["node-1"].clients.cursor.state, "no");
    assert.deepEqual(byId["node-1"].modelConstraints.map((m) => m.constraint), ["ember"]);
    assert.equal(byId["node-1"].modelConstraints[0].met, false);

    // The legacy node claims nothing (a Claude job it has no report for).
    const j = submitJob({ id: "job-1410-claim", idempotencyKey: "idem-claim" });
    await d.submit({ principal: { ownerId: "owner-1" }, job: j });
    assert.equal(await d.claimNext({ nodeId: "node-legacy" }), null);
    assert.equal(await d.claimNext({ nodeId: "node-old" }), null);
    const claim = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claim.jobId, j.id);
  } finally { d.close(); }
});

test("a launch failing on sign-in ends failed: runtime_auth_failed and the runtime is no on that node until a probe passes", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  try {
    await enroll(d);
    const j = submitJob({ id: "job-1410-auth", idempotencyKey: "idem-auth" });
    await d.submit({ principal: { ownerId: "owner-1" }, job: j });
    const claim = await d.claimNext({ nodeId: "node-1" });
    await d.complete({
      jobId: j.id, nodeId: "node-1", attemptId: claim.attemptId,
      fencingToken: claim.fencingToken, status: "failed",
      reason: "runtime_auth_failed: claude auth status exited 1",
    });
    const nodeAfter = await d.getNode({ nodeId: "node-1" });
    assert.equal(nodeAfter.runtimeCapabilities.clients.claude.state, "no");
    assert.match(nodeAfter.runtimeCapabilities.clients.claude.reason, /auth failed/);
    // Not schedulable on this node any more...
    await assert.rejects(
      d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() }),
      (e) => e.code === "unschedulable",
    );
    // ...until a heartbeat probe passes again.
    await d.heartbeatNode({
      nodeId: "node-1", runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: runtimeReport(),
    });
    const ok = await d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() });
    assert.equal(ok.status, "queued");
  } finally { d.close(); }
});

test("fleet output carries no sentinel secret smuggled into a capability report or reason", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  try {
    await enroll(d, {
      runtimeCapabilities: {
        ...runtimeReport(),
        token: SENTINEL,
        clients: {
          ...runtimeReport().clients,
          claude: { ...runtimeReport().clients.claude, reason: `no: ${SENTINEL}`, secret: SENTINEL },
        },
      },
    });
    const fleet = await d.fleetSnapshot({ principal: { ownerId: "owner-1" } });
    assert.ok(!JSON.stringify(fleet).includes(SENTINEL));
  } finally { d.close(); }
});

test("submit --dry-run prints the eligibility verdict with per-node reasons (CLI, local db)", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-dryrun-"));
  const dbPath = join(dir, "dispatcher.db");
  const d = createJobDispatcher({ path: dbPath, now: () => 1_700_000_000_000 });
  await enroll(d, { runtimeCapabilities: runtimeReport({ claude: "no" }) });
  const jobPath = join(dir, "job.json");
  writeFileSync(jobPath, JSON.stringify(submitJob({ id: "job-1410-dry", idempotencyKey: "idem-dry" })));
  d.close();

  // Dispatcher-level verdict.
  const d2 = createJobDispatcher({ path: dbPath, now: () => 1_700_000_000_000 });
  const verdict = await d2.dryRunSubmit({ principal: { ownerId: "owner-1" }, job: JSON.parse(readFileSync(jobPath, "utf8")) });
  d2.close();
  assert.equal(verdict.accept, true);
  assert.equal(verdict.eligibility.ok, false);
  assert.match(verdict.eligibility.verdicts[0].reason, /claude: no:/);

  const { stdout } = await execFileAsync(process.execPath, [
    join(process.cwd(), "bin", "agent-runner.js"), "submit", "--dry-run", "--job", jobPath,
    "--db", dbPath, "--owner", "owner-1",
  ], { env: { ...process.env, PATH: process.env.PATH, HOME: dir } });
  const out = JSON.parse(stdout);
  assert.equal(out.accept, true);
  assert.ok(out.eligibility, "CLI dry-run prints eligibility");
  assert.equal(out.eligibility.verdicts[0].nodeId, "node-1");
  assert.match(out.eligibility.verdicts[0].reason, /claude: no:/);
});

test("agent-runner fleet --json (CLI, local db) shows host, version, client states and the Ember constraint", async () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-fleet-"));
  const dbPath = join(dir, "dispatcher.db");
  const d = createJobDispatcher({ path: dbPath, now: () => 1_700_000_000_000 });
  await enroll(d, { runtimeCapabilities: runtimeReport({ cursor: "no", meta: true }) });
  d.close();
  const { stdout } = await execFileAsync(process.execPath, [
    join(process.cwd(), "bin", "agent-runner.js"), "fleet", "--json", "--db", dbPath,
  ], { env: { ...process.env, HOME: dir } });
  const fleet = JSON.parse(stdout);
  const node1 = fleet.nodes.find((n) => n.nodeId === "node-1");
  assert.equal(node1.host, "vps");
  assert.equal(node1.runnerVersion, PROTOCOL_VERSION);
  assert.equal(node1.compatibility, "compatible");
  assert.equal(node1.clients.cursor.state, "no");
  assert.match(node1.clients.cursor.reason, /cursor-agent status exited 1/);
  assert.equal(node1.modelConstraints[0].met, true);
});

test("src/placement.js and #claimNextPlaced are gone", async () => {
  const { existsSync, readFileSync, readdirSync } = await import("node:fs");
  assert.equal(existsSync(join(process.cwd(), "src", "placement.js")), false);
  const srcFiles = readdirSync(join(process.cwd(), "src")).filter((f) => f.endsWith(".js"));
  for (const file of srcFiles) {
    const text = readFileSync(join(process.cwd(), "src", file), "utf8");
    assert.ok(!text.includes('from "./placement.js"'), `${file} must not import placement`);
    assert.ok(!text.includes("#claimNextPlaced"), `${file} must not contain #claimNextPlaced`);
    assert.ok(!text.includes("awaiting-capacity"), `${file} must not contain awaiting-capacity`);
  }
});
