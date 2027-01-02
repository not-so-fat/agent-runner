// NOT-1410: CLI sign-in probes, the one eligibility rule (submit / claim /
// status), blocked expiry, heartbeat version+report, fleet feasibility read
// and submit --dry-run eligibility.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { chmodSync, cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import test from "node:test";

import {
  discoverLocalCapabilities,
} from "../src/adapters.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { createLaunchAdapter } from "../src/adapters.js";
import { createLinuxBudget, unitNameForJobId } from "../src/linux-budget.js";
import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { runNodeService, startDispatcherService } from "../src/service.js";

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

for (const [runtime, binary, probeCmd, envKey] of [
  ["claude", "claude", "claude auth status", "ANTHROPIC_API_KEY"],
  ["codex", "codex", "codex login status", "OPENAI_API_KEY"],
  ["cursor", "cursor-agent", "cursor-agent status", "CURSOR_API_KEY"],
]) {
  test(`${runtime}: status exit 0 gives yes, exit 1 gives no with reason, timeout gives unknown, no probe output stored`, () => {
    // Cursor's exit 0 alone proves nothing (it exits 0 signed out):
    // its passing probe must report a logged-in account.
    const passBody = runtime === "cursor"
      ? `echo '{"hasAccessToken":true,"user":{"id":"user-fixture-1"},"note":"${SENTINEL}"}'\nexit 0`
      : OK();
    const pass = discoverLocalCapabilities({ env: fakeBinDir({ [binary]: passBody }).env });
    assert.equal(pass.clients[runtime].state, "yes", runtime);
    assert.ok(!JSON.stringify(pass).includes(SENTINEL), "probe output is never stored");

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
    ...overrides,
  };
}

test("eligibility table: one case per ordered reason, plus missing report and unknown state", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const genericJob = () => job({ clientId: "client-deck-1", model: null });
  const cases = [
    ["capability report missing", job(), node({ runtimeCapabilities: null }),
      { ok: false, kind: "never", match: /incompatible: capability report missing/ }],
    ["capability report missing blocks generic work too", genericJob(), node({ runtimeCapabilities: null }),
      { ok: false, kind: "never", match: /incompatible: capability report missing/ }],
    ["runnerVersion below minimum blocks generic work too", genericJob(), node({ runnerVersion: "0.1.0" }),
      { ok: false, kind: "never", match: /incompatible: runnerVersion 0\.1\.0 below minimum 0\.16\.0$/ }],
    ["runnerVersion below minimum", job(), node({ runnerVersion: "0.1.0" }),
      { ok: false, kind: "never", match: /incompatible: runnerVersion 0\.1\.0 below minimum 0\.16\.0$/ }],
    ["host mismatch", job({ placement: { host: "mac" } }), node(),
      { ok: false, kind: "never", match: /host mismatch: job requires host mac/ }],
    ["remote opt-in for non-dispatcher host",
      job({ placement: { host: "mac" } }),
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
      job({ placement: { host: "mac", remote: true } }),
      node({ labels: { host: "mac" } }),
    ),
    { ok: true },
  );

  // Order: compatibility beats host; runtime beats meta.
  assert.match(eligibility(job({ placement: { host: "mac" } }), node({ runtimeCapabilities: null })).reason, /incompatible/);
});

test("placement {remote:true} with no host is eligible on the dispatcher host and on a remote Mac; no placement still pins to the dispatcher host", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const portable = job({ placement: { remote: true } });
  assert.deepEqual(eligibility(portable, node({ labels: { host: "vps" } })), { ok: true }, "eligible on a host:vps node");
  assert.deepEqual(
    eligibility(portable, node({ labels: { host: "mac" }, kind: "tailnet-mac" })),
    { ok: true },
    "eligible on a tailnet-mac node",
  );

  // The same job with no placement never runs on the Mac: a tailnet-mac
  // node answers with the existing remote opt-in reason, and a Mac-host
  // node answers never at the host check.
  const tailnetNoOpt = eligibility(job(), node({ labels: {}, host: null, kind: "tailnet-mac" }));
  assert.equal(tailnetNoOpt.ok, false);
  assert.equal(tailnetNoOpt.kind, "never");
  assert.match(tailnetNoOpt.reason, /remote opt-in required/);
  const macNoPlacement = eligibility(job(), node({ labels: { host: "mac" } }));
  assert.equal(macNoPlacement.ok, false);
  assert.equal(macNoPlacement.kind, "never");
  assert.match(macNoPlacement.reason, /host mismatch: job requires host vps, node node-1 is on host mac/);

  // A host-pinned job stays pinned.
  const pinned = eligibility(job({ placement: { host: "mac", remote: true } }), node({ labels: { host: "vps" } }));
  assert.equal(pinned.ok, false);
  assert.equal(pinned.kind, "never");
  assert.match(pinned.reason, /host mismatch: job requires host mac/);
});

test("placement.node: never on every other node, ok on the named node (node alone is its remote opt-in), and aggregate reasons name only the pinned node", async () => {
  const { eligibility, eligibilityAcrossNodes } = await import("../src/eligibility.js");
  const a = node({ nodeId: "node-a", labels: { host: "vps" } });
  const b = node({ nodeId: "node-b", labels: { host: "mac" }, kind: "tailnet-mac" });
  const pinned = job({ placement: { node: "node-b" } });
  const onA = eligibility(pinned, a);
  assert.equal(onA.ok, false);
  assert.equal(onA.kind, "never");
  assert.match(onA.reason, /node-b/);
  assert.deepEqual(eligibility(pinned, b), { ok: true }, "node alone counts as the remote opt-in for the named node (no host required)");

  const offlineB = node({ nodeId: "node-b", labels: { host: "mac" }, kind: "tailnet-mac", state: "offline", available: false });
  const waiting = eligibilityAcrossNodes(pinned, [a, offlineB]);
  assert.equal(waiting.state, "waiting");
  assert.match(waiting.reason, /^waiting:/);
  assert.ok(waiting.reason.includes("node-b") && waiting.reason.includes("offline"), waiting.reason);
  assert.ok(!waiting.reason.includes("node-a"), `aggregate reason names only the pinned node: ${waiting.reason}`);

  const aggregate = eligibilityAcrossNodes(job({ placement: { node: "node-b", remote: true } }), [a, b]);
  assert.equal(aggregate.state, "eligible");
  assert.ok(aggregate.reason.includes("node-b"), aggregate.reason);
});

test("an Ember job with placement {remote:true} is never claimed by a node reporting meta: no", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const verdict = eligibility(
    job({ model: "muse-ember-1", placement: { remote: true } }),
    node({
      labels: { host: "mac" },
      kind: "tailnet-mac",
      runtimeCapabilities: report({ meta: { available: false, source: null, provider: null } }),
    }),
  );
  assert.equal(verdict.ok, false);
  assert.equal(verdict.kind, "never");
  assert.match(verdict.reason, /ember model muse-ember-1 needs the Meta API key on node node-1 \(meta: no\)/);
});

test("nodeCompatibility: no report or old version is incompatible", async () => {
  const { nodeCompatibility } = await import("../src/eligibility.js");
  assert.match(nodeCompatibility(node({ runtimeCapabilities: null })), /^incompatible: capability report missing/);
  assert.match(nodeCompatibility(node({ runnerVersion: "0.1.0" })), /^incompatible: runnerVersion 0\.1\.0 below minimum 0\.16\.0$/);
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
  const job = {
    contractVersion: "2.0.0",
    id: `job-1410-${++jobCounter}`,
    clientId: "claude",
    prompt: "do the thing",
    mode: "readonly",
    deckId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    workspace: { path: "/tmp" },
    wakeTarget: "wake-1",
    ...overrides,
  };
  for (const field of ["idempotencyKey", "owner", "accountId", "profileId", "constraints", "resumeAffinity", "outbox", "callback", "requiredScopes", "grantId", "createdAt", "weight"]) {
    delete job[field];
  }
  if (job.workspace && job.workspace.repository === undefined && job.workspace.path !== undefined) {
    job.workspace = { path: job.workspace.path };
  }
  return job;
}

test("a node at the minimum claims a job from a newer dispatcher patch", async (t) => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-patch-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  cpSync(new URL("../src", import.meta.url), join(root, "src"), { recursive: true });
  const [major, minor, patch] = PROTOCOL_VERSION.split(".");
  const next = `${major}.${minor}.${Number(patch) + 1}`;
  for (const file of ["package.json", "src/protocol.js"]) {
    const source = readFileSync(new URL(`../${file}`, import.meta.url), "utf8");
    writeFileSync(join(root, file), source.replaceAll(PROTOCOL_VERSION, next));
  }

  const src = pathToFileURL(join(root, "src") + "/");
  const protocol = await import(new URL("protocol.js", src));
  assert.equal(protocol.PROTOCOL_VERSION, next);
  const dispatcher = await import(new URL("jobs.js", src));
  const d = dispatcher.createJobDispatcher({ path: ":memory:" });
  try {
    seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
    await enroll(d, { runnerVersion: "0.16.0" });
    const job = submitJob();
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    const claim = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claim.jobId, job.id);
    const { MIN_RUNNER_VERSION } = await import(new URL("eligibility.js", src));
    assert.equal(MIN_RUNNER_VERSION, "0.16.0");
  } finally { d.close(); }
});

test("submit rejected unschedulable when every node answers never; nothing stored; awaiting-capacity never returned", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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

test("a node with no capability report is incompatible for every job: submit rejected, nothing stored, nothing claimed", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    await d.enrollNode({ nodeId: "node-legacy", capabilities: ["read", "write"], labels: { host: "vps" } });
    // Compatibility is the first, unconditional gate, for every job.
    await assert.rejects(
      d.submit({
        principal: { ownerId: "owner-1" },
        job: submitJob(),
      }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /incompatible: capability report missing/);
        return true;
      },
    );
    assert.deepEqual(await d.list({ principal: { ownerId: "owner-1" } }), []);
    assert.equal(await d.claimNext({ nodeId: "node-legacy" }), null);
  } finally { d.close(); }
});

test("a job no node can run yet is queued waiting: <reason>; claim skips never jobs for the oldest ok job", async () => {
  let now = 1_700_000_000_000;
  const d = createJobDispatcher({ path: ":memory:", now: () => now });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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
    // A status read alone does not expire the job: reads are pure, and
    // expiry rides the periodic service sweep (`expireStaleNodes`).
    const stillQueued = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(stillQueued.status, "queued", "status read does not sweep blocked expiry");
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

test("blocked expiry is measured from the transition to blocked, not from submission (fake clock)", async () => {
  let now = 1_700_000_000_000;
  const d = createJobDispatcher({ path: ":memory:", now: () => now });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    await enroll(d);
    await d.setNodeAvailable("node-1", false);
    const j = submitJob({ id: "job-1410-blocked-late", idempotencyKey: "idem-blocked-late" });
    await d.submit({ principal: { ownerId: "owner-1" }, job: j });
    // More than 10 minutes pass while the job is merely waiting
    // (node offline, not_now). No sweep-triggering read or heartbeat
    // happens in between, so nothing observes the unblocked state.
    now += 11 * 60_000;
    // A heartbeat now flips the only node to a never verdict
    // (signed out): this is the transition to blocked. The job has
    // not been blocked for 10 minutes, so it must survive.
    await d.heartbeatNode({
      nodeId: "node-1", runtimeCapabilities: runtimeReport({ claude: "no" }),
      runnerVersion: PROTOCOL_VERSION,
    });
    const justBlocked = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(justBlocked.status, "queued", "newly blocked job is not expired on submission age");
    assert.match(justBlocked.snapshot.reason, /^blocked: /);

    // Nine minutes after the transition: still queued.
    now += 9 * 60_000;
    const stillBlocked = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(stillBlocked.status, "queued");
    assert.match(stillBlocked.snapshot.reason, /^blocked: /);

    // Eleven minutes after the transition: blocked continuously for
    // over 10 minutes. A status read alone still does not expire it —
    // only the periodic service sweep does.
    now += 2 * 60_000;
    const notSwept = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(notSwept.status, "queued", "status read does not sweep blocked expiry");
    await d.expireStaleNodes();
    const after = await d.status({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.equal(after.status, "failed");
    assert.match(after.reason, /^unschedulable:/);
    assert.match(after.reason, /claude: no:/);
    const { events } = await d.readEvents({ principal: { ownerId: "owner-1" }, jobId: j.id });
    assert.ok(events.some((e) => e.kind === "terminal" && e.payload.status === "failed"), "terminal event emitted");
  } finally { d.close(); }
});

test("status/list reads are pure: 50 blocked queued jobs, 100 status + 10 list reads cause zero placement evaluations and zero writes; one service sweep expires them", async () => {
  // NOT-1839: reads used to sweep stale inputs and re-evaluate every
  // queued job's placement in a transaction before answering — and even
  // with the sweep calls gone, building the record/snapshot computed a
  // live verdict per returned queued job (`#effectiveQueuedReason`).
  // Both effects are now measured DIRECTLY, not inferred:
  //  - evaluations: the dispatcher's `onPlacementEvaluation` hook fires
  //    at the single funnel every stored-row verdict computation goes
  //    through (`#verdictsForRow`, which wraps `eligibilityAcrossNodes`);
  //    a counting clock would NOT prove this (a verdict whose client
  //    carries no `cappedUntil` never calls the injected clock), so no
  //    clock claim is made here — the hook count is the measurement.
  //    Its positive control (the heartbeat sweep moved the counter) is
  //    asserted only AFTER the reads below, never before them: the
  //    pre-fix dispatcher has no such hook, so gating the reads on it
  //    would fail the red-first run on the missing hook instead of
  //    reaching the reads and showing their prohibited writes.
  //  - writes: SQLite AFTER INSERT/UPDATE/DELETE triggers on every
  //    dispatcher table increment a probe counter, so even a write that
  //    stores the same value it read (invisible to a value snapshot)
  //    is counted. The closing sweep is its positive control.
  // The stored-reason equality and database snapshot assertions below
  // are secondary witnesses, not the measurement.
  const { DatabaseSync } = await import("node:sqlite");
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-read-sweep-"));
  const dbPath = join(dir, "jobs.sqlite");
  let now = 1_700_000_000_000;
  let placementEvaluations = 0;
  const d = createJobDispatcher({
    path: dbPath,
    now: () => now,
    onPlacementEvaluation: () => { placementEvaluations += 1; },
  });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  let probeDb = null;
  const installWriteProbe = () => {
    probeDb = new DatabaseSync(dbPath);
    probeDb.exec("PRAGMA busy_timeout = 5000");
    probeDb.exec("CREATE TABLE IF NOT EXISTS not1839_write_probe (n INTEGER NOT NULL)");
    probeDb.exec("DELETE FROM not1839_write_probe");
    probeDb.exec("INSERT INTO not1839_write_probe (n) VALUES (0)");
    const tables = probeDb.prepare(
      "SELECT name FROM sqlite_master WHERE type = 'table'",
    ).all().map((r) => r.name)
      .filter((name) => name !== "not1839_write_probe" && !name.startsWith("sqlite_"));
    assert.ok(tables.includes("jobs") && tables.includes("events") && tables.includes("callback_outbox"),
      "write probe covers the dispatcher tables");
    for (const table of tables) {
      const safe = table.replace(/[^A-Za-z0-9_]/g, "_");
      const quoted = `"${table.replace(/"/g, '""')}"`;
      for (const op of ["INSERT", "UPDATE", "DELETE"]) {
        probeDb.exec(
          `CREATE TRIGGER IF NOT EXISTS "not1839_probe_${safe}_${op.toLowerCase()}" AFTER ${op} ON ${quoted} BEGIN UPDATE not1839_write_probe SET n = n + 1; END`,
        );
      }
    }
    return () => probeDb.prepare("SELECT n FROM not1839_write_probe").get().n;
  };
  const snapshotDb = () => {
    const db = new DatabaseSync(dbPath);
    try {
      const jobs = db.prepare(
        "SELECT job_id, status, status_reason, blocked_since, pinned_wait_since, fencing_token, next_seq, updated_at FROM jobs ORDER BY job_id ASC",
      ).all().map((r) => ({ ...r }));
      const events = db.prepare("SELECT COUNT(*) AS n FROM events").get().n;
      const callbacks = db.prepare("SELECT COUNT(*) AS n FROM callback_outbox").get().n;
      const staged = db.prepare("SELECT COUNT(*) AS n FROM staged_input_files").get().n;
      return { jobs, events, callbacks, staged };
    } finally { db.close(); }
  };
  try {
    // Jobs queue waiting while the only node is unavailable (submit
    // refuses a job no node can ever run), then a heartbeat signs the
    // node out for Claude: every job is now blocked.
    await enroll(d);
    await d.setNodeAvailable("node-1", false);
    const ids = [];
    for (let i = 0; i < 50; i += 1) {
      const job = submitJob({ id: `job-read-sweep-${i}`, idempotencyKey: `idem-read-sweep-${i}` });
      const submitted = await d.submit({ principal: { ownerId: "owner-1" }, job });
      assert.equal(submitted.status, "queued");
      ids.push(job.id);
    }
    // The heartbeat that flips the jobs to blocked also stamps each
    // blocked timer (its own expiry pass, evaluating every queued job)
    // and refreshes each stored queued reason; from here the clock
    // runs past the expiry deadline with no sweep in between.
    await d.heartbeatNode({
      nodeId: "node-1", runtimeCapabilities: runtimeReport({ claude: "no" }),
      runnerVersion: PROTOCOL_VERSION,
    });
    // Direct write instrumentation over every dispatcher table. The
    // triggers are plain SQLite, so this measurement also works on the
    // pre-fix dispatcher (no new hook needed) — it is the primary
    // red-first witness. No hook-based positive control gates the
    // reads that follow.
    const writeCount = installWriteProbe();
    const before = snapshotDb();
    assert.equal(before.jobs.length, 50);
    // Only the blocked-timer stamp is asserted here: it exists on the
    // pre-fix sweep too. The refreshed stored `blocked:` reason is
    // asserted after the reads (below), so the pre-fix run reaches the
    // reads instead of failing on this newer setup state.
    assert.ok(before.jobs.every((r) => r.status === "queued" && r.blocked_since != null && r.pinned_wait_since == null),
      "the heartbeat sweep stamped every blocked timer");
    const storedReasonById = new Map(before.jobs.map((r) => [r.job_id, r.status_reason]));
    const evaluationsBeforeReads = placementEvaluations;
    const writesBeforeReads = writeCount();

    // Past the blocked-expiry deadline: a read-time sweep would expire
    // every job (a transaction over the whole queue) on the first read,
    // and a read-time verdict would move the evaluation counter.
    // Collect every result first and judge afterwards, writes first:
    // on the pre-fix dispatcher the first read already expires the
    // queue, so asserting inside the loop would stop at that read's
    // status instead of completing all 110 reads and showing the
    // write count they caused.
    now += 11 * 60_000;
    const statusReads = [];
    for (let i = 0; i < 100; i += 1) {
      statusReads.push(await d.status({ principal: { ownerId: "owner-1" }, jobId: ids[i % ids.length] }));
    }
    const listReads = [];
    for (let i = 0; i < 10; i += 1) {
      listReads.push(await d.list({ principal: { ownerId: "owner-1" } }));
    }
    // Primary evidence first (works pre-fix via the DB triggers):
    // the reads above must have written nothing and evaluated nothing.
    assert.equal(writeCount(), writesBeforeReads,
      "zero writes during 110 reads (direct per-table trigger count, incl. same-value writes)");
    assert.equal(placementEvaluations, evaluationsBeforeReads,
      "zero placement evaluations during 110 reads (direct #verdictsForRow hook count)");
    for (let i = 0; i < statusReads.length; i += 1) {
      const st = statusReads[i];
      const jobId = ids[i % ids.length];
      assert.equal(st.status, "queued");
      assert.equal(st.snapshot.reason, storedReasonById.get(jobId),
        "status reason is the stored sweep reason, not a read-time verdict");
      assert.equal(st.reason, storedReasonById.get(jobId),
        "status record reason is the stored sweep reason, not a read-time verdict");
    }
    for (const listed of listReads) {
      assert.equal(listed.length, 50);
      assert.ok(listed.every((r) => r.status === "queued"));
      assert.ok(listed.every((r) => r.snapshot.reason === storedReasonById.get(r.jobId) && r.reason === storedReasonById.get(r.jobId)),
        "list reasons are the stored sweep reasons, not read-time verdicts");
    }
    assert.deepEqual(snapshotDb(), before,
      "110 reads changed no stored values: no stamps, no terminal commits, no callbacks");
    // Deferred positive controls / setup state, checked only now that
    // the reads have been judged: the hook did count the heartbeat
    // sweep's verdicts, and that sweep refreshed every stored reason.
    assert.ok(evaluationsBeforeReads >= 50,
      "positive control: the heartbeat sweep's verdicts moved the evaluation counter");
    assert.ok(before.jobs.every((r) => /^blocked: /.test(r.status_reason ?? "")),
      "the sweep refreshed every stored reason to its blocked verdict");

    // One service-sweep tick (the 5 s timer calls expireStaleNodes,
    // which runs both the stale-input sweep and blocked expiry)
    // expires every blocked job with no read in between. Both direct
    // counters must move now — their positive controls.
    const swept = await d.expireStaleNodes();
    assert.equal(swept.blockedExpiredJobIds.length, 50);
    assert.ok(placementEvaluations > evaluationsBeforeReads,
      "positive control: the sweep evaluated placements (counter moved)");
    assert.ok(writeCount() > writesBeforeReads,
      "positive control: the sweep wrote (trigger counter moved)");
    const after = snapshotDb();
    assert.ok(after.jobs.every((r) => r.status === "failed"));
    assert.equal(after.callbacks, 50, "one owner wake per expired job");
    assert.ok(after.events > before.events, "terminal events were committed by the sweep");
  } finally {
    probeDb?.close();
    d.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("heartbeat carries runnerVersion and capability report; no-report/old node is incompatible in fleet and claims nothing", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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
    assert.match(byId["node-old"].compatibility, /^incompatible: runnerVersion 0\.1\.0 below minimum 0\.16\.0$/);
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

test("a real launch failing on sign-in before a session starts requeues the job, notifies the node, and the runtime stays no for the same login", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-authlaunch-"));
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const scratchRoot = join(root, "scratch");
  // Stub Claude binary: the launch reaches the CLI and it exits 1
  // reporting it is not logged in (the stale-yes probe case).
  const stubBin = join(root, "stub-claude.mjs");
  writeFileSync(stubBin, [
    `#!${process.execPath}`,
    'import { writeSync } from "node:fs";',
    'writeSync(2, "Not logged in. Please run /login\\n");',
    "process.exit(1);",
    "",
  ].join("\n"));
  chmodSync(stubBin, 0o755);

  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    const allCapabilities = discoverLocalCapabilities({
      env: {
        PATH: "/usr/bin:/bin", HOME: root,
        ANTHROPIC_API_KEY: "fixture-anthropic-key",
        OPENAI_API_KEY: "fixture-openai-key",
        CURSOR_API_KEY: "fixture-cursor-key",
        META_API_KEY: "fixture-meta-key",
      },
      binaryAvailable: () => true,
      fileExists: () => false,
    });
    const token = await d.createEnrolmentToken({ nodeId: "node-1" });
    const intervals = { setIntervalFn: () => ({ unref() {} }), clearIntervalFn: () => {} };
    let heartbeatCapabilities = allCapabilities;
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "node-1",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runnerVersion: PROTOCOL_VERSION,
        runtimeCapabilities: allCapabilities,
      },
      snapshot: () => ({
        runtimeCapabilities: heartbeatCapabilities,
        runnerVersion: PROTOCOL_VERSION,
      }),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
    });
    await pull.enrol();
    const launch = createLaunchAdapter("claude", {
      parentEnv: { PATH: "/usr/bin:/bin", HOME: root, ANTHROPIC_API_KEY: "fixture-anthropic-key" },
    });
    const adapter = {
      runtime: "claude",
      buildLaunch: (spec) => launch.buildLaunch({ ...spec, binary: stubBin }),
      run: (spec, options) => launch.run({ ...spec, binary: stubBin }, options),
    };
    const authFailures = [];
    const worker = createLocalWorker({
      pullNode: pull,
      adapter,
      dispatcher: d,
      workspaces: [root],
      scratchRoot,
      grantReferences: { "grant-deck-edit-1": "grant-ref-deck-edit-1" },
      onRuntimeAuthFailed: (runtime, reason) => authFailures.push([runtime, reason]),
      setIntervalFn: intervals.setIntervalFn,
      clearIntervalFn: intervals.clearIntervalFn,
      cancelPollMs: 1_000,
    });

    const job = submitJob({ id: "job-1410-launch-auth", workspace: { path: workspace }, clientId: "claude" });
    await d.submit({ principal: { ownerId: "owner-1" }, job });

    const outcome = await worker.runNext();
    // The launch reached the CLI and failed on sign-in before any
    // session started: the job is not terminal — it goes back to
    // the queue naming the sign-in failure and this node.
    assert.equal(outcome.status, "queued");
    assert.match(outcome.reason, /^awaiting sign-in: runtime_auth_failed on node-1:.*Not logged in/);
    assert.match(outcome.authWait, /runtime_auth_failed on node-1/);
    assert.ok(!outcome.reason.startsWith("adapter exited"), "not a generic adapter failure");
    assert.deepEqual(authFailures.map(([runtime]) => runtime), ["claude"]);
    const stored = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id });
    assert.equal(stored.status, "queued");
    assert.match(stored.reason, /runtime_auth_failed/);
    assert.match(stored.reason, /node-1/);
    const nodeAfter = await d.getNode({ nodeId: "node-1" });
    assert.equal(nodeAfter.runtimeCapabilities.clients.claude.state, "no");
    assert.match(nodeAfter.runtimeCapabilities.clients.claude.reason, /auth failed/);
    // Not schedulable on this node any more.
    await assert.rejects(
      d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() }),
      (e) => e.code === "unschedulable",
    );
    // The still-running node re-reports its launch-auth mark on its
    // next heartbeat (the node service's applyAuthFailures), so a
    // same-login passing probe does not lift it: a real launch
    // outranks the status probe.
    heartbeatCapabilities = nodeAfter.runtimeCapabilities;
    await pull.heartbeatNow();
    const stillNo = await d.getNode({ nodeId: "node-1" });
    assert.equal(stillNo.runtimeCapabilities.clients.claude.state, "no");
    assert.match(stillNo.runtimeCapabilities.clients.claude.reason, /auth failed at launch/);
    await assert.rejects(
      d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() }),
      (e) => e.code === "unschedulable",
    );
    // A login appearing where there was none clears the mark: the
    // passing probe now stands and the runtime is schedulable again.
    heartbeatCapabilities = {
      ...structuredClone(allCapabilities),
      clients: {
        ...structuredClone(allCapabilities).clients,
        claude: { ...structuredClone(allCapabilities).clients.claude, loginFingerprint: "claude:0123456789abcdef" },
      },
    };
    await pull.heartbeatNow();
    const lifted = await d.getNode({ nodeId: "node-1" });
    assert.equal(lifted.runtimeCapabilities.clients.claude.state, "yes");
    const ok = await d.submit({ principal: { ownerId: "owner-1" }, job: submitJob() });
    assert.equal(ok.status, "queued");
    await d.cancel({ principal: { ownerId: "owner-1" }, jobId: ok.jobId ?? ok.id });

    // A further launch on the lifted login fails on sign-in again and
    // re-marks the runtime; a restarted node process (its in-memory
    // mark gone) then reports its fresh probe `yes` on heartbeat and
    // the dispatcher must accept it, not resurrect the stored mark.
    const job2 = submitJob({ workspace: { path: workspace } });
    await d.submit({ principal: { ownerId: "owner-1" }, job: job2 });
    const outcome2 = await worker.runNext();
    assert.equal(outcome2.status, "queued");
    const marked2 = await d.getNode({ nodeId: "node-1" });
    assert.equal(marked2.runtimeCapabilities.clients.claude.state, "no");
    assert.match(marked2.runtimeCapabilities.clients.claude.reason, /auth failed at launch/);
    heartbeatCapabilities = allCapabilities;
    await pull.heartbeatNow();
    const restarted = await d.getNode({ nodeId: "node-1" });
    assert.equal(restarted.runtimeCapabilities.clients.claude.state, "yes");
    assert.equal(restarted.runtimeCapabilities.clients.claude.available, true);
  } finally { d.close(); }
});

test("node service: launch auth failure stays no through a timed-out probe refresh and a same-login passing refresh, and lifts when the login changes", { timeout: 300_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-authrefresh-"));
  const binDir = join(root, "bin");
  const homeDir = join(root, "home");
  const wsDir = join(root, "ws");
  const stateDir = join(root, "node-state");
  const dispatcherState = join(root, "dispatcher-state");
  for (const dir of [binDir, homeDir, wsDir]) mkdirSync(dir, { recursive: true });
  const probeState = join(root, "claude-probe-state");
  const probeCount = join(root, "claude-probe-count");
  writeFileSync(probeState, "yes");
  writeFileSync(probeCount, "");
  // Fake `claude`: `auth status` is the sign-in probe (exit 0 in
  // `yes` mode, hangs past the probe timeout in `slow` mode); a real
  // launch exits 1 reporting it is not logged in.
  const fakeClaude = join(binDir, "claude");
  writeFileSync(fakeClaude, [
    "#!/bin/sh",
    'if [ "$1" = "auth" ] && [ "$2" = "status" ]; then',
    '  printf x >> "$FAKE_CLAUDE_COUNT"',
    '  mode="$(cat "$FAKE_CLAUDE_STATE" 2>/dev/null)"',
    '  if [ "$mode" = "slow" ]; then sleep 5; fi',
    "  exit 0",
    "fi",
    'echo "Not logged in. Please run /login" >&2',
    "exit 1",
    "",
  ].join("\n"));
  chmodSync(fakeClaude, 0o755);
  const probeCountNow = () => {
    try { return readFileSync(probeCount, "utf8").length; } catch { return 0; }
  };
  const until = async (check, label, timeoutMs = 20_000) => {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const value = await check();
      if (value) return value;
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  };

  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: dispatcherState,
    log: () => {},
    wakeHook: null,
    sweepIntervalMs: 300_000,
    // The node service labels its host `mac` on Darwin and `vps`
    // elsewhere; the dispatcher default host must match the node's
    // label or this host's node can never claim the (unplaced) job.
    dispatcherHost: process.platform === "darwin" ? "mac" : "vps",
  });
  const d = service.dispatcher;
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const budget = createLinuxBudget();
    let fakeLogin = "claude:1111111111111111";
    const launcher = {
      async launch({ jobId, weight, plan }) {
        const reservation = budget.reserve({ jobId, weight });
        const handle = {
          jobId, weight, reservation, unitName: unitNameForJobId(jobId),
          stopped: false,
          async stop() {
            this.stopped = true;
            budget.release(jobId);
            return true;
          },
        };
        // The contained CLI exits 1 for missing sign-in.
        handle.done = Promise.resolve({ exitCode: 1, stderrTail: "Not logged in. Please run /login\n" });
        handle.done.catch(() => {});
        return handle;
      },
    };
    nodePromise = runNodeService({
      name: "node-auth-refresh",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir,
      workspaces: [root],
      pollMs: 25,
      heartbeatIntervalMs: 250,
      budget,
      launcher,
      capabilityProbeIntervalMs: 100,
      capabilityProbeTimeoutMs: 150,
      loginFingerprintFor: (runtime) => (runtime === "claude" ? fakeLogin : null),
      env: {
        PATH: `${binDir}:/usr/bin:/bin`,
        HOME: homeDir,
        FAKE_CLAUDE_STATE: probeState,
        FAKE_CLAUDE_COUNT: probeCount,
        AGENT_RUNNER_ADMIN_TOKEN: readFileSync(join(dispatcherState, "admin-token"), "utf8").trim(),
      },
      signal: controller.signal,
      log: () => {},
    });
    const nodeReport = async () => (await d.getNode({ nodeId: "node-auth-refresh" })).runtimeCapabilities;
    await until(async () => {
      const report = await nodeReport().catch(() => null);
      return report?.clients?.claude?.state === "yes" ? report : null;
    }, "node to enrol reporting claude yes");

    const job = submitJob({
      id: "job-1410-auth-refresh",
      idempotencyKey: "idem-auth-refresh",
      workspace: { path: wsDir, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    // Wait only for the launch to finish one way or the other
    // (requeued awaiting sign-in post-fix, terminal pre-fix) so the
    // probe-refresh stages below run on the base code too: on the
    // base, the failing assertion is the same-login passing-probe
    // stage, which is exactly the persistence defect. The requeue
    // shape is asserted again at the end.
    await until(async () => {
      const status = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id }).catch(() => null);
      return (status?.status === "queued" && /awaiting sign-in: runtime_auth_failed on node-auth-refresh/.test(status.reason ?? ""))
        || status?.status === "failed" ? status : null;
    }, "launch-auth job to finish (requeued or failed)");
    const requeued = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id });
    const failedReason = requeued.reason;
    // Cancel the requeued job so the node cannot reclaim and
    // re-fail it the moment a later stage lifts the mark — the
    // stages below observe the node's report, not this job.
    if (requeued.status === "queued") {
      await d.cancel({ principal: { ownerId: "owner-1" }, jobId: job.id });
    }

    // The probe now times out (`unknown`) on refresh. The launch-auth
    // suppression must survive the refresh: claude stays `no` while
    // the login is unchanged. (Refreshes ride the pull node's
    // heartbeat, so this stage waits for the next one.)
    writeFileSync(probeState, "slow");
    const probesBefore = probeCountNow();
    await until(async () => probeCountNow() >= probesBefore + 1, "a timed-out probe refresh", 45_000);
    // Let that refresh's heartbeat land at the dispatcher.
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const duringUnknown = await nodeReport();
    assert.equal(duringUnknown.clients.claude.state, "no", "auth suppression survives an unknown refresh");
    assert.match(duringUnknown.clients.claude.reason, /auth failed at launch/);
    assert.match(failedReason, /runtime_auth_failed/);

    // A passing probe for the SAME login does not lift the
    // suppression either: the real launch outranks the probe.
    writeFileSync(probeState, "yes");
    const probesBeforeYes = probeCountNow();
    await until(async () => probeCountNow() >= probesBeforeYes + 1, "a passing probe refresh", 45_000);
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const duringSameLoginYes = await nodeReport();
    assert.equal(duringSameLoginYes.clients.claude.state, "no", "auth suppression survives a same-login passing probe");
    assert.match(duringSameLoginYes.clients.claude.reason, /auth failed at launch/);

    // The login changes (a different fingerprint): the mark lifts
    // and the passing probe stands again.
    fakeLogin = "claude:2222222222222222";
    await until(async () => {
      const report = await nodeReport();
      return report?.clients?.claude?.state === "yes" ? report : null;
    }, "claude yes after the login changed", 90_000);

    // The launch itself never spawned a session, so the job was
    // released back to queued (not terminal) naming the sign-in
    // failure and this node.
    assert.equal(requeued.status, "queued");
    assert.match(requeued.reason, /^awaiting sign-in: runtime_auth_failed on node-auth-refresh:/);
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
  }
});

// NOT-2007 repair: login refreshes are per-runtime. A slow claude
// login check must not delay (or even be invoked by) a codex login
// refresh: when the codex login changes, the codex launch-auth mark
// lifts on codex's own refreshed reading, without reading claude's
// login again. The pre-repair reader refreshed every runtime in one
// serial batch, so a codex-triggered refresh always invoked the
// (here slow) claude check first and published codex's new login
// only after the whole batch finished.
test("node service: a codex login change lifts its auth mark without a claude login check (per-runtime refresh)", { timeout: 300_000 }, async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-login-per-runtime-"));
  const binDir = join(root, "bin");
  const homeDir = join(root, "home");
  const wsDir = join(root, "ws");
  const stateDir = join(root, "node-state");
  const dispatcherState = join(root, "dispatcher-state");
  for (const dir of [binDir, homeDir, wsDir]) mkdirSync(dir, { recursive: true });
  // Fake `claude`/`codex`: the status probes pass (exit 0); a real
  // launch exits 1 reporting it is not logged in. The launch itself
  // is stubbed through the launcher below, as in the auth-refresh
  // test above.
  for (const [name, probe] of [["claude", "auth status"], ["codex", "login status"]]) {
    const path = join(binDir, name);
    writeFileSync(path, [
      "#!/bin/sh",
      `case "$*" in *"${probe}"*) exit 0 ;; esac`,
      'echo "Not logged in. Please run /login" >&2',
      "exit 1",
      "",
    ].join("\n"));
    chmodSync(path, 0o755);
  }
  const until = async (check, label, timeoutMs = 30_000) => {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const value = await check();
      if (value) return value;
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  };

  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: dispatcherState,
    log: () => {},
    wakeHook: null,
    sweepIntervalMs: 300_000,
    dispatcherHost: process.platform === "darwin" ? "mac" : "vps",
  });
  const d = service.dispatcher;
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const budget = createLinuxBudget();
    let codexLogin = "codex:1111111111111111";
    let slowClaudeLogin = false;
    let claudeLoginCalls = 0;
    const launcher = {
      async launch({ jobId, weight }) {
        const reservation = budget.reserve({ jobId, weight });
        const handle = {
          jobId, weight, reservation, unitName: unitNameForJobId(jobId),
          stopped: false,
          async stop() {
            this.stopped = true;
            budget.release(jobId);
            return true;
          },
        };
        handle.done = Promise.resolve({ exitCode: 1, stderrTail: "Not logged in. Please run /login\n" });
        handle.done.catch(() => {});
        return handle;
      },
    };
    nodePromise = runNodeService({
      name: "node-login-per-runtime",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir,
      workspaces: [root],
      pollMs: 25,
      heartbeatIntervalMs: 100,
      budget,
      launcher,
      capabilityProbeIntervalMs: 100,
      capabilityProbeTimeoutMs: 150,
      loginFingerprintFor: (runtime) => {
        if (runtime === "claude") {
          claudeLoginCalls += 1;
          if (slowClaudeLogin) {
            const end = Date.now() + 1_200;
            while (Date.now() < end) { /* slow check */ }
          }
          return "claude:1111111111111111";
        }
        return runtime === "codex" ? codexLogin : null;
      },
      env: {
        PATH: `${binDir}:/usr/bin:/bin`,
        HOME: homeDir,
        AGENT_RUNNER_ADMIN_TOKEN: readFileSync(join(dispatcherState, "admin-token"), "utf8").trim(),
      },
      signal: controller.signal,
      log: () => {},
    });
    nodePromise.catch(() => {});
    const nodeReport = async () => (await d.getNode({ nodeId: "node-login-per-runtime" })).runtimeCapabilities;
    await until(async () => {
      const report = await nodeReport().catch(() => null);
      return report?.clients?.codex?.state === "yes" ? report : null;
    }, "node to enrol reporting codex yes");

    const job = submitJob({
      id: "job-login-per-runtime",
      idempotencyKey: "idem-login-per-runtime",
      clientId: "codex",
      workspace: { path: wsDir, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    await until(async () => {
      const status = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id }).catch(() => null);
      return (status?.status === "queued" && /awaiting sign-in: runtime_auth_failed on node-login-per-runtime/.test(status.reason ?? ""))
        || status?.status === "failed" ? status : null;
    }, "codex launch-auth job to finish");
    const settled = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id });
    if (settled.status === "queued") {
      await d.cancel({ principal: { ownerId: "owner-1" }, jobId: job.id });
    }
    const marked = await nodeReport();
    assert.equal(marked.clients.codex.state, "no", "codex launch-auth mark is reported");
    assert.match(marked.clients.codex.reason, /auth failed at launch/);

    // The codex login changes while the claude login check is slow.
    // Codex's mark must lift from codex's own refreshed reading, and
    // refreshing codex must not invoke the claude check at all.
    slowClaudeLogin = true;
    const claudeCallsAtChange = claudeLoginCalls;
    codexLogin = "codex:2222222222222222";
    await until(async () => {
      const report = await nodeReport().catch(() => null);
      return report?.clients?.codex?.state === "yes" ? report : null;
    }, "codex yes after its login changed", 30_000);
    assert.equal(
      claudeLoginCalls,
      claudeCallsAtChange,
      `refreshing codex's login invoked the claude login check ${claudeLoginCalls - claudeCallsAtChange} time(s); login refreshes must be per-runtime`,
    );
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("fleet output carries no sentinel secret smuggled into a capability report or reason", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  await enroll(d, { runtimeCapabilities: runtimeReport({ claude: "no" }) });
  const jobPath = join(dir, "job.json");
  writeFileSync(jobPath, JSON.stringify(submitJob({ id: "job-1410-dry", idempotencyKey: "idem-dry" })));
  d.close();

  // Dispatcher-level verdict.
  const d2 = createJobDispatcher({ path: dbPath, now: () => 1_700_000_000_000 });
  seedDeckKey(d2, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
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

test("a claude_code cap on node X's report does not make node Y (a different account) ineligible", async () => {
  const { eligibility, eligibilityAcrossNodes } = await import("../src/eligibility.js");
  const cappedUntil = Date.now() + 3_600_000;
  const loginA = "claude:0123456789abcdef";
  const loginB = "claude:fedcba9876543210";
  const cappedClient = (extra) => ({
    binary: true, auth: true, available: false, provider: null,
    providers: ["anthropic"], state: "unknown",
    reason: `unknown: capped until ${new Date(cappedUntil).toISOString()}`,
    cappedUntil, ...extra,
  });
  const nodeX = node({
    nodeId: "node-x",
    runtimeCapabilities: report({
      clients: { claude: cappedClient({ capLogin: loginA, capNodeId: "node-x", loginFingerprint: loginA }) },
    }),
  });
  // Node Y is a different account. Even if X's cap record is carried on
  // Y's report, it must not block Y: the cap belongs to node-x/login A.
  const nodeY = node({
    nodeId: "node-y",
    runtimeCapabilities: report({
      clients: { claude: cappedClient({ capLogin: loginA, capNodeId: "node-x", loginFingerprint: loginB }) },
    }),
  });

  const verdictX = eligibility(job(), nodeX);
  assert.equal(verdictX.ok, false);
  assert.equal(verdictX.kind, "not_now", "node X waits on its own cap");

  assert.deepEqual(eligibility(job(), nodeY), { ok: true }, "node X's cap never blocks node Y");

  const across = eligibilityAcrossNodes(job(), [nodeX, nodeY]);
  assert.equal(across.state, "eligible", "a cap on one node does not make the job waiting across nodes");
  const byId = Object.fromEntries(across.verdicts.map((v) => [v.nodeId, v]));
  assert.equal(byId["node-x"].ok, false);
  assert.equal(byId["node-x"].kind, "not_now");
  assert.equal(byId["node-y"].ok, true);

  // Same node, same login: the cap still applies.
  const nodeYSameLogin = node({
    nodeId: "node-y",
    runtimeCapabilities: report({
      clients: { claude: cappedClient({ capLogin: loginB, capNodeId: "node-y", loginFingerprint: loginB }) },
    }),
  });
  const sameLogin = eligibility(job(), nodeYSameLogin);
  assert.equal(sameLogin.ok, false);
  assert.equal(sameLogin.kind, "not_now", "a cap on the node's own login still waits");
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

// -- inputFiles eligibility (NOT-1456) ---------------------------------------

test("a job with inputFiles is never on a node without inputFiles:true and eligible on one with it; a job without is unaffected", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const repoJob = job({
    workspace: { repository: "not-so-fat/agent-runner", ref: "r", sha: "s" },
    inputFiles: [{ path: "a/b.bin", sha256: "a".repeat(64), sizeBytes: 3 }],
  });
  const without = eligibility(repoJob, node());
  assert.deepEqual(without, { ok: false, kind: "never", reason: "incompatible: node cannot deliver input files" });
  const capable = node({ runtimeCapabilities: { ...report(), inputFiles: true } });
  assert.deepEqual(eligibility(repoJob, capable), { ok: true });
  assert.deepEqual(eligibility(job(), node()), { ok: true }, "a job without inputFiles is unaffected on a node without the capability");
  assert.deepEqual(eligibility(job({ inputFiles: [] }), node()), { ok: true }, "an empty inputFiles list is unaffected");
});

test("submit with inputFiles and no capable node is refused unschedulable with the reason text", async () => {
  const { createHash } = await import("node:crypto");
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    await enroll(d);
    const principal = { ownerId: "owner-1" };
    const buf = Buffer.from("attach me");
    const sha256 = createHash("sha256").update(buf).digest("hex");
    await d.stageInputFile({ principal, sha256, sizeBytes: buf.length, offset: 0, dataBase64: buf.toString("base64") });
    const repo = {
      repository: "not-so-fat/agent-runner",
      ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    };
    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({
          id: "job-input-unschedulable",
          workspace: repo,
          inputFiles: [{ path: "a/b.bin", sha256, sizeBytes: buf.length }],
        }),
      }),
      (error) => error.code === "unschedulable" && error.message.includes("incompatible: node cannot deliver input files"),
    );
    assert.deepEqual(await d.list({ principal }), [], "nothing stored");
    // The same job is accepted once the node reports inputFiles:true.
    await d.heartbeatNode({ nodeId: "node-1", runtimeCapabilities: { ...runtimeReport(), inputFiles: true }, runnerVersion: PROTOCOL_VERSION });
    const accepted = await d.submit({
      principal,
      job: submitJob({
        id: "job-input-unschedulable",
        workspace: repo,
        inputFiles: [{ path: "a/b.bin", sha256, sizeBytes: buf.length }],
      }),
    });
    assert.equal(accepted.status, "queued");
  } finally { d.close(); }
});

// -- measured capabilities alongside named pins (NOT-1834) ---------------------
//
// Synthetic v2 reports (contract/node-report.schema.json) ride the node's
// runtime capability report: a conforming profile plus capability entries
// are the measured facts. Missing facts, a failed/missing profile, or a
// capability the node simply does not offer must fail closed (`never`).

function measuredRuntimeReport({
  capabilities = [{ name: "container", version: "24.0.7" }],
  profile = { version: "1.0.0", status: "conforms", reason: null },
} = {}) {
  return {
    ...runtimeReport(),
    ...(profile !== null ? { profile } : {}),
    capabilities,
  };
}

const REPO_WS = {
  repository: "not-so-fat/agent-runner",
  ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
};

test("measured container: no measured support cannot claim, a conforming container node can", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const needsContainer = job({ requires: ["container"] });

  const legacy = eligibility(needsContainer, node());
  assert.equal(legacy.ok, false);
  assert.equal(legacy.kind, "never");
  assert.match(legacy.reason, /container/);

  // A bare enrolment string is a claim, not a measured fact.
  const claimedOnly = eligibility(needsContainer, node({ capabilities: ["read", "write", "container"] }));
  assert.equal(claimedOnly.ok, false, "enrolment capabilities alone do not prove measured container support");
  assert.match(claimedOnly.reason, /container/);

  const capable = eligibility(needsContainer, node({ runtimeCapabilities: measuredRuntimeReport() }));
  assert.deepEqual(capable, { ok: true });

  // Conforming but offering a different capability is not enough.
  const xcodeOnly = eligibility(
    needsContainer,
    node({ runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "xcode", version: "16.2" }] }) }),
  );
  assert.equal(xcodeOnly.ok, false);
  assert.match(xcodeOnly.reason, /container/);

  // A synthetic full v2 nodeReport on the node record counts the same way.
  const viaNodeReport = node({
    nodeReport: {
      contractVersion: "2.0.0",
      nodeId: "node-1",
      profile: { version: "1.0.0", status: "conforms", reason: null },
      capabilities: [{ name: "container", version: "24.0.7" }],
    },
  });
  assert.deepEqual(eligibility(needsContainer, viaNodeReport), { ok: true });
});

test("measured capabilities fail closed on missing facts: failed/missing profile and duplicate entries offer nothing", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const needsContainer = job({ requires: ["container"] });

  const failed = eligibility(needsContainer, node({
    runtimeCapabilities: measuredRuntimeReport({
      profile: { version: "0.9.0", status: "failed", reason: "unsupported-profile" },
    }),
  }));
  assert.equal(failed.ok, false);
  assert.equal(failed.kind, "never");
  assert.match(failed.reason, /container/);

  const noProfile = eligibility(needsContainer, node({
    runtimeCapabilities: measuredRuntimeReport({ profile: null }),
  }));
  assert.equal(noProfile.ok, false, "capability entries without a conforming profile are missing facts");
  assert.match(noProfile.reason, /container/);

  const duplicate = eligibility(needsContainer, node({
    runtimeCapabilities: measuredRuntimeReport({
      capabilities: [
        { name: "container", version: "24.0.7" },
        { name: "container", version: "25.0.0" },
      ],
    }),
  }));
  assert.equal(duplicate.ok, false, "two conflicting versions for one capability prove nothing");
  assert.match(duplicate.reason, /container/);
});

test("measured capabilities: every requirement must be offered by the one claiming node (no split)", async () => {
  const { eligibility, eligibilityAcrossNodes } = await import("../src/eligibility.js");
  const needsBoth = job({ requires: ["container", "xcode"] });
  const containerNode = node({
    nodeId: "node-a",
    runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "container", version: "24.0.7" }] }),
  });
  const xcodeNode = node({
    nodeId: "node-b",
    runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "xcode", version: "16.2" }] }),
  });
  const bothNode = node({
    nodeId: "node-c",
    runtimeCapabilities: measuredRuntimeReport({
      capabilities: [
        { name: "container", version: "24.0.7" },
        { name: "xcode", version: "16.2" },
      ],
    }),
  });

  const onA = eligibility(needsBoth, containerNode);
  assert.equal(onA.ok, false);
  assert.match(onA.reason, /xcode/);
  assert.equal(eligibility(needsBoth, xcodeNode).ok, false);
  assert.deepEqual(eligibility(needsBoth, bothNode), { ok: true });

  const split = eligibilityAcrossNodes(needsBoth, [containerNode, xcodeNode]);
  assert.equal(split.state, "blocked", "requirements split across nodes satisfy no node");
});

test("measured + pin: pinned to A never runs on B even if only B has container; a matching A can claim", async () => {
  const { eligibility, eligibilityAcrossNodes } = await import("../src/eligibility.js");
  const aWithout = node({ nodeId: "node-a" });
  const bWith = node({
    nodeId: "node-b",
    runtimeCapabilities: measuredRuntimeReport(),
  });
  const pinnedToA = job({ requires: ["container"], placement: { node: "node-a" } });

  const onB = eligibility(pinnedToA, bWith);
  assert.equal(onB.ok, false);
  assert.equal(onB.kind, "never");
  assert.match(onB.reason, /node-a/);

  const onAWithout = eligibility(pinnedToA, aWithout);
  assert.equal(onAWithout.ok, false);
  assert.match(onAWithout.reason, /container/);

  const aggregate = eligibilityAcrossNodes(pinnedToA, [aWithout, bWith]);
  assert.equal(aggregate.state, "blocked");
  assert.ok(aggregate.reason.includes("node-a") && aggregate.reason.includes("container"), aggregate.reason);
  assert.ok(!aggregate.reason.includes("node-b"), `aggregate names only the pinned node: ${aggregate.reason}`);

  const aWith = node({ nodeId: "node-a", runtimeCapabilities: measuredRuntimeReport() });
  assert.deepEqual(eligibility(pinnedToA, aWith), { ok: true }, "a matching pinned node can claim");
  assert.equal(eligibilityAcrossNodes(pinnedToA, [aWith, bWith]).state, "eligible");
});

test("measured requirements retain tool:browser, unqualified jobs and resume constraints", async () => {
  const { eligibility } = await import("../src/eligibility.js");

  // Legacy tool:browser path is unchanged.
  assert.deepEqual(
    eligibility(job({ requires: ["tool:browser"] }), node({ runtimeCapabilities: { ...runtimeReport(), tools: ["browser"] } })),
    { ok: true },
  );
  const noBrowser = eligibility(job({ requires: ["tool:browser"] }), node());
  assert.equal(noBrowser.ok, false);
  assert.match(noBrowser.reason, /tool:browser/);
  // A measured browser capability offers tool:browser (NOT-1832 mapping).
  assert.deepEqual(
    eligibility(
      job({ requires: ["tool:browser"] }),
      node({ runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "browser", version: "2026.1" }] }) }),
    ),
    { ok: true },
  );

  // Unqualified jobs are unaffected on a node with no measured facts.
  assert.deepEqual(eligibility(job(), node()), { ok: true });
  assert.deepEqual(eligibility(job({ requires: undefined }), node()), { ok: true });

  // Resume affinity still binds after the measured check passes.
  const resume = eligibility(
    job({ requires: ["container"], originalNodeId: "node-other" }),
    node({ runtimeCapabilities: measuredRuntimeReport() }),
  );
  assert.equal(resume.ok, false);
  assert.equal(resume.kind, "never");
  assert.match(resume.reason, /resume.*only on node node-other/);
});

test("admission: container submit with no fit refuses immediately naming the missing capability or unknown node; nothing stored", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    await enroll(d, { nodeId: "node-a" }); // legacy node: no measured facts
    const principal = { ownerId: "owner-1" };

    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({ id: "job-1834-no-fit", requires: ["container"], workspace: { ...REPO_WS } }),
      }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /container/);
        return true;
      },
    );
    assert.deepEqual(await d.list({ principal }), [], "nothing stored for the no-fit container job");

    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({
          id: "job-1834-ghost-pin",
          requires: ["container"],
          workspace: { ...REPO_WS },
          placement: { node: "node-ghost" },
        }),
      }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /node-ghost/);
        return true;
      },
    );
    assert.deepEqual(await d.list({ principal }), [], "nothing stored for the unknown-node pin");

    // Split requirements across two conforming nodes still refuse at submit.
    await enroll(d, {
      nodeId: "node-b",
      runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "xcode", version: "16.2" }] }),
    });
    await d.heartbeatNode({
      nodeId: "node-a",
      runtimeCapabilities: measuredRuntimeReport({ capabilities: [{ name: "container", version: "24.0.7" }] }),
      runnerVersion: PROTOCOL_VERSION,
    });
    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({ id: "job-1834-split", requires: ["container", "xcode"], workspace: { ...REPO_WS } }),
      }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /xcode/);
        assert.match(error.message, /container/);
        return true;
      },
    );

    // Existing behaviour retained: unqualified and (incapable) tool:browser.
    const plain = submitJob({ id: "job-1834-plain" });
    const accepted = await d.submit({ principal, job: plain });
    assert.equal(accepted.status, "queued", "an unqualified job still queues on a legacy-capable node");
    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({ id: "job-1834-browser", requires: ["tool:browser"], mode: "edit" }),
      }),
      (error) => error.code === "unschedulable" && /tool:browser/.test(error.message),
    );
  } finally { d.close(); }
});

test("admission + claim: pinned container job never claimed by the wrong node, claimed by the matching pinned node", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    await enroll(d, { nodeId: "node-a" }); // no container
    await enroll(d, { nodeId: "node-b", runtimeCapabilities: measuredRuntimeReport() }); // container
    const principal = { ownerId: "owner-1" };

    // Pinned to node-a (no container) while only node-b has it: refused.
    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({
          id: "job-1834-pinned-a",
          requires: ["container"],
          workspace: { ...REPO_WS },
          placement: { node: "node-a" },
        }),
      }),
      (error) => error.code === "unschedulable" && /node-a/.test(error.message) && /container/.test(error.message),
    );
    assert.deepEqual(await d.list({ principal }), [], "nothing stored");

    // Unpinned container job queues (node-b fits) but node-a cannot claim it.
    const unpinned = submitJob({ id: "job-1834-unpinned", requires: ["container"], workspace: { ...REPO_WS } });
    await d.submit({ principal, job: unpinned });
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "a node without measured container cannot claim");
    const claimB = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claimB.jobId, unpinned.id);

    // The matching pinned node can claim; the other container node cannot.
    const pinned = submitJob({
      id: "job-1834-pinned-b",
      requires: ["container"],
      workspace: { ...REPO_WS },
      placement: { node: "node-b" },
    });
    await d.submit({ principal, job: pinned });
    assert.equal(await d.claimNext({ nodeId: "node-a" }), null, "pinned job never runs on node-a");
    const claimPinned = await d.claimNext({ nodeId: "node-b" });
    assert.equal(claimPinned.jobId, pinned.id, "matching pinned node-b claims its container job");
  } finally { d.close(); }
});

test("measured malformed entries fail closed: bare strings and entries without a valid version offer nothing", async () => {
  const { eligibility } = await import("../src/eligibility.js");
  const { measuredCapabilityNames, sanitizeMeasuredReportFacts } = await import("../src/adapters.js");
  const needsContainer = job({ requires: ["container"] });
  const profile = { version: "1.0.0", status: "conforms", reason: null };

  for (const capabilities of [
    ["container"],
    [{ name: "container", version: "24.0.7" }, "container"],
    [{ name: "container" }],
    [{ name: "container", version: 2407 }],
    [{ name: "container", version: "" }],
  ]) {
    const view = { profile, capabilities };
    assert.equal(measuredCapabilityNames(view).has("container"), false, `malformed entry offers nothing: ${JSON.stringify(capabilities)}`);
    assert.equal(
      (sanitizeMeasuredReportFacts(view).capabilities ?? []).some((entry) => entry.name === "container"),
      false,
      `sanitization drops malformed entry: ${JSON.stringify(capabilities)}`,
    );
    const verdict = eligibility(needsContainer, node({
      runtimeCapabilities: measuredRuntimeReport({ capabilities }),
    }));
    assert.equal(verdict.ok, false, `malformed entry cannot claim: ${JSON.stringify(capabilities)}`);
    assert.match(verdict.reason, /container/);
  }

  // Schema-valid form: an object entry with an explicit null version
  // (offered, version unread) still counts.
  assert.equal(
    measuredCapabilityNames({ profile, capabilities: [{ name: "container", version: null }] }).has("container"),
    true,
  );
});

test("admission: measured submit with no enrolled nodes refuses naming the missing capability; unqualified and tool:browser retain queueing", async () => {
  const { eligibilityAcrossNodes } = await import("../src/eligibility.js");
  assert.equal(eligibilityAcrossNodes(job({ requires: ["container"] }), []).state, "blocked");
  assert.match(eligibilityAcrossNodes(job({ requires: ["container"] }), []).reason, /container/);
  assert.equal(eligibilityAcrossNodes(job(), []).state, "waiting");

  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  try {
    const principal = { ownerId: "owner-1" };
    await assert.rejects(
      d.submit({
        principal,
        job: submitJob({ id: "job-1834-no-nodes-container", requires: ["container"], workspace: { ...REPO_WS } }),
      }),
      (error) => {
        assert.equal(error.code, "unschedulable");
        assert.match(error.message, /container/);
        return true;
      },
    );
    assert.deepEqual(await d.list({ principal }), [], "nothing stored for a measured job with no enrolled nodes");

    const plain = submitJob({ id: "job-1834-no-nodes-plain" });
    const acceptedPlain = await d.submit({ principal, job: plain });
    assert.equal(acceptedPlain.status, "queued", "an unqualified job still queues waiting for enrolment");

    const browser = submitJob({ id: "job-1834-no-nodes-browser", requires: ["tool:browser"], mode: "edit" });
    const acceptedBrowser = await d.submit({ principal, job: browser });
    assert.equal(acceptedBrowser.status, "queued", "a tool:browser job retains its queue-waiting behaviour with no enrolled nodes");
  } finally { d.close(); }
});
