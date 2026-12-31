// NOT-1469: a pull node restarted (SIGTERM) with runs in flight must never
// stay alive without heartbeats. These tests spawn the real
// `bin/agent-runner.js node --name …` daemon against an in-process test
// dispatcher, with a fake `claude` runtime on PATH whose behaviour is
// driven by a mode file, and (on Linux) the established fake-systemd
// double (AGENT_RUNNER_SYSTEMD_RUNNER) standing in for transient units.
//
// The fake runtime loops until its mode file reads "finish" (then emits a
// success result and exits 0) unless the mode is "ignore-term", in which
// case it ignores SIGTERM and never finishes. The node's heartbeat
// interval is scaled to 200ms via AGENT_RUNNER_NODE_HEARTBEAT_INTERVAL_MS
// so the heartbeat-gap bound (alive no more than ~2 intervals after the
// last heartbeat) is observable in seconds.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { startDispatcherService } from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

const BIN = join(dirname(fileURLToPath(import.meta.url)), "..", "bin", "agent-runner.js");
const DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
// The test dispatcher's host is this platform's node host label (the
// node daemon labels itself mac on Darwin, vps elsewhere), so jobs are
// local to the test node on either platform.
const LOCAL_HOST = process.platform === "darwin" ? "mac" : "vps";
const HEARTBEAT_MS = 200;
// Exit may lag the last heartbeat by at most two intervals, plus generous
// scheduling/HTTP slack so a loaded CI host does not flake; the pre-fix
// failure (alive forever, silent) exceeds this by orders of magnitude.
const HEARTBEAT_GAP_SLACK_MS = 1_500;

async function until(check, label, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await Promise.resolve().then(() => check()).catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

function pidAlive(pid) {
  if (!Number.isInteger(pid)) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

function killGroup(pid, sig) {
  if (!Number.isInteger(pid)) return;
  try {
    process.kill(-pid, sig);
    return;
  } catch { /* fall through */ }
  try { process.kill(pid, sig); } catch { /* gone */ }
}

// Fake runtime script: loops until its mode file reads "finish" unless
// the mode is "ignore-term" (ignores SIGTERM, never finishes).
function writeFakeClaude(path, pidFile, modeFile) {
  writeFileSync(path, `#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "auth") process.exit(0);
// Capability discovery (NOT-1833) also probes \`claude --version\` at
// node startup; answer it like the real CLI instead of falling into
// the run loop below (which, in ignore-term mode, would wedge the
// probe — the SIGKILL probe timeout in adapters.js is the backstop).
if (args[0] === "--version") { process.stdout.write("2.0.0 (Claude Code)" + String.fromCharCode(10)); process.exit(0); }
writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
let mode = "";
try { mode = readFileSync(${JSON.stringify(modeFile)}, "utf8").trim(); } catch { mode = ""; }
if (mode === "ignore-term") process.on("SIGTERM", () => {});
const timer = setInterval(() => {
  let current = "";
  try { current = readFileSync(${JSON.stringify(modeFile)}, "utf8").trim(); } catch { current = ""; }
  if (current === "finish") {
    clearInterval(timer);
    const s = "session-shutdown-1";
    process.stdout.write(JSON.stringify({ type: "system", subtype: "init", session_id: s }) + "\\n");
    process.stdout.write(JSON.stringify({ type: "result", subtype: "success", result: "Done.", session_id: s }) + "\\n");
    process.exit(0);
  }
}, 25);
`);
  chmodSync(path, 0o755);
}

// Linux stand-in for systemd-run/systemctl: `show` answers preflight,
// a unit invocation really runs the payload (detached, inheriting
// stdio), and `stop` SIGTERMs the payload group then SIGKILLs it
// shortly after, like a unit stop escalating.
function writeFakeSystemd(path, pidFile) {
  writeFileSync(path, `#!/usr/bin/env node
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
const args = process.argv.slice(2);
const NL = String.fromCharCode(10);
if (args.includes("show")) {
  process.stdout.write(["LoadState=loaded", "CPUWeight=10", "MemoryMax=4G", "ExecMainCode=0", "ExecMainStatus=0"].join(NL) + NL);
  process.exit(0);
}
if (args.includes("stop")) {
  let pid = null;
  try { pid = Number(readFileSync(${JSON.stringify(pidFile)}, "utf8")); } catch { pid = null; }
  if (!Number.isInteger(pid)) process.exit(0);
  try { process.kill(-pid, "SIGTERM"); } catch { try { process.kill(pid, "SIGTERM"); } catch {} }
  // Like a real systemctl stop, stay alive until the escalated SIGKILL
  // has been delivered (then exit): scheduling it on an unref'd timer and
  // exiting right away would cancel the escalation, leaving a
  // SIGTERM-ignoring payload alive and the unit done unsettled forever.
  setTimeout(() => {
    try { process.kill(-pid, "SIGKILL"); } catch { try { process.kill(pid, "SIGKILL"); } catch {} }
    process.exit(0);
  }, 400);
  // The else-if below is load-bearing: falling through to the unit
  // branch would reach its process.exit(1) and cancel this timer before
  // the SIGKILL is delivered, leaving a SIGTERM-ignoring payload alive.
} else if (args.some((arg) => arg.startsWith("--unit="))) {
  const sep = args.indexOf("--");
  const payload = args.slice(sep + 1);
  const setenv = {};
  let cwd = process.cwd();
  args.forEach((arg, i) => {
    if (arg.startsWith("--setenv=")) {
      const eq = arg.indexOf("=", "--setenv=".length);
      setenv[arg.slice("--setenv=".length, eq)] = arg.slice(eq + 1);
    }
    if (arg === "-p" && String(args[i + 1]).startsWith("WorkingDirectory=")) {
      cwd = args[i + 1].slice("WorkingDirectory=".length);
    }
  });
  const child = spawn(payload[0], payload.slice(1), { cwd, env: { ...process.env, ...setenv }, stdio: "inherit", detached: true });
  child.on("error", () => process.exit(1));
  child.on("close", (code, signal) => process.exit(code ?? (signal ? 137 : 1)));
} else {
  process.exit(1);
}
`);
  chmodSync(path, 0o755);
}

// One spawned-daemon scenario: own dispatcher service, fake runtime and
// (Linux) fake-systemd double, one spawned pull node.
async function setup(t, { name, mode, stopGraceMs }) {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-node-shutdown-"));
  const workspace = join(root, "workspace");
  mkdirSync(workspace, { recursive: true });
  const stateDir = join(root, "state");
  const modeFile = join(root, "fake-claude-mode");
  const pidFile = join(root, "fake-claude.pid");
  writeFileSync(modeFile, mode);

  const fixtureBin = join(root, "fixture-bin");
  mkdirSync(fixtureBin, { recursive: true });
  const fakeClaude = join(fixtureBin, "claude");
  writeFakeClaude(fakeClaude, pidFile, modeFile);

  const fakeSystemd = join(root, "fake-systemd");
  writeFakeSystemd(fakeSystemd, pidFile);

  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir,
    log: () => {},
    wakeHook: null,
    sweepIntervalMs: 300_000,
    dispatcherHost: LOCAL_HOST,
  });
  const dispatcher = service.dispatcher;
  seedDeckKey(dispatcher, DECK);
  const endpoint = `127.0.0.1:${service.address.port}`;

  const env = {
    ...process.env,
    NODE_NO_WARNINGS: "1",
    HOME: root,
    PATH: `${fixtureBin}:${process.env.PATH ?? ""}`,
    AGENT_RUNNER_STATE_DIR: stateDir,
    AGENT_RUNNER_DISPATCHER: endpoint,
    AGENT_RUNNER_NODE_STOP_GRACE_MS: String(stopGraceMs),
    AGENT_RUNNER_NODE_HEARTBEAT_INTERVAL_MS: String(HEARTBEAT_MS),
    AGENT_RUNNER_SYSTEMD_RUNNER: fakeSystemd,
    ANTHROPIC_API_KEY: "fixture-anthropic-key-for-capability-discovery",
    RUNNER_NODE_WORKSPACES: workspace,
  };
  delete env.AGENT_RUNNER_TRANSPORT;

  const node = spawn(process.execPath, [BIN, "node", "--name", name], { env, stdio: ["ignore", "pipe", "pipe"] });
  node.log = "";
  node.stdout.on("data", (d) => { node.log += d; });
  node.stderr.on("data", (d) => { node.log += d; });
  const exited = new Promise((resolve) => node.once("close", (code, signal) => resolve({ code, signal })));

  // Heartbeat sampler: the dispatcher's lastHeartbeatAt for this node,
  // sampled until the daemon exits.
  const heartbeats = [];
  let sampling = true;
  const sampler = (async () => {
    while (sampling) {
      try {
        const record = await dispatcher.getNode({ nodeId: name });
        const at = record?.lastHeartbeatAt ?? record?.heartbeatAt ?? null;
        if (at !== null && heartbeats.at(-1) !== at) heartbeats.push(at);
      } catch { /* node may not be enrolled yet */ }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  })();

  const ctx = {
    root, workspace, dispatcher, node, exited, heartbeats, modeFile, pidFile,
    async submit(id) {
      await dispatcher.submit({
        principal: { ownerId: "owner-1" },
        job: {
          contractVersion: "2.0.0",
          id,
          clientId: "claude",
          prompt: "run until the mode file says finish",
          mode: "edit",
          deckId: DECK,
          workspace: { path: workspace },
          wakeTarget: id,
          // Local to the test node on either platform (see LOCAL_HOST).
          placement: { host: LOCAL_HOST, remote: true },
        },
      });
    },
    async jobStatus(id) {
      const record = await dispatcher.status({ principal: { ownerId: "owner-1" }, jobId: id }).catch(() => null);
      return record?.status ?? null;
    },
    async waitForRun(id) {
      await until(async () => (await ctx.jobStatus(id)) === "running", `${id} to be running`);
      await until(() => existsSync(pidFile) && readFileSync(pidFile, "utf8").trim().length > 0, "fake runtime pid");
      return Number(readFileSync(pidFile, "utf8").trim());
    },
    setMode(next) { writeFileSync(modeFile, next); },
    heartbeatsAfter(ms) { return heartbeats.filter((at) => at > ms); },
    async assertHeartbeatGapBound() {
      const { code } = await exited;
      const exitAt = Date.now();
      assert.ok(heartbeats.length > 0, "the dispatcher saw heartbeats");
      const last = heartbeats.at(-1);
      const gap = exitAt - last;
      assert.ok(
        gap <= 2 * HEARTBEAT_MS + HEARTBEAT_GAP_SLACK_MS,
        `daemon exited ${gap}ms after its last heartbeat (bound ${2 * HEARTBEAT_MS + HEARTBEAT_GAP_SLACK_MS}ms); never alive-and-silent`,
      );
      return code;
    },
    async cleanup() {
      sampling = false;
      await sampler.catch(() => {});
      if (node.exitCode === null) killGroup(node.pid, "SIGKILL");
      if (existsSync(pidFile)) killGroup(Number(readFileSync(pidFile, "utf8").trim()), "SIGKILL");
      await exited.catch(() => {});
      await service.close().catch(() => {});
      rmSync(root, { recursive: true, force: true });
    },
  };
  t.after(() => ctx.cleanup());
  await until(() => node.log.includes("pulling from"), `node pull loop started: ${node.log}`);
  return ctx;
}

test("SIGTERM with a run that finishes within the grace: heartbeats continue, outcome reported, daemon exits 0", { timeout: 90_000 }, async (t) => {
  const ctx = await setup(t, { name: "node-shutdown-finish", mode: "run", stopGraceMs: 60_000 });
  await ctx.submit("job-shutdown-finish-1");
  const childPid = await ctx.waitForRun("job-shutdown-finish-1");

  const signalAt = Date.now();
  ctx.node.kill("SIGTERM");

  // While the run is still in flight after the signal, the node keeps
  // heartbeating (the lease stays live; the job is not lost) and no new
  // work is claimed.
  await until(() => ctx.heartbeatsAfter(signalAt).length >= 2, "heartbeats after SIGTERM", 15_000);
  assert.equal(ctx.node.exitCode, null, "daemon stays up while its run finishes");
  assert.equal(await ctx.jobStatus("job-shutdown-finish-1"), "running", "job lease stays live during drain, not lost");
  await ctx.submit("job-shutdown-finish-2");
  await new Promise((resolve) => setTimeout(resolve, 800));
  assert.equal(await ctx.jobStatus("job-shutdown-finish-2"), "queued", "no further claims after SIGTERM");

  ctx.setMode("finish");
  await until(async () => (await ctx.jobStatus("job-shutdown-finish-1")) === "completed", "run to complete during drain");
  const { code, signal } = await ctx.exited;
  assert.equal(signal, null);
  assert.equal(code, 0, ctx.node.log);
  assert.equal(pidAlive(childPid), false, "runtime child is gone");
  await ctx.assertHeartbeatGapBound();
});

test("SIGTERM with a run that never finishes: after the stop grace the group is terminated and the daemon exits", { timeout: 90_000 }, async (t) => {
  const ctx = await setup(t, { name: "node-shutdown-stuck", mode: "ignore-term", stopGraceMs: 1_200 });
  await ctx.submit("job-shutdown-stuck-1");
  const childPid = await ctx.waitForRun("job-shutdown-stuck-1");

  const signalAt = Date.now();
  ctx.node.kill("SIGTERM");
  await until(() => ctx.node.exitCode !== null, "daemon to exit after the stop grace", 45_000);
  const outcome = await ctx.exited;
  assert.equal(outcome.signal, null);
  assert.equal(outcome.code, 0, ctx.node.log);
  assert.ok(ctx.heartbeatsAfter(signalAt).length >= 2, "heartbeats continued after SIGTERM until termination");
  assert.equal(await ctx.jobStatus("job-shutdown-stuck-1"), "canceled", "terminal outcome reported for the terminated run");
  await until(() => !pidAlive(childPid), "fake runtime pid to be gone", 10_000);
  await ctx.assertHeartbeatGapBound();
});

test("a second SIGTERM during the drain skips the remaining grace and terminates immediately", { timeout: 90_000 }, async (t) => {
  const ctx = await setup(t, { name: "node-shutdown-force", mode: "ignore-term", stopGraceMs: 60_000 });
  await ctx.submit("job-shutdown-force-1");
  const childPid = await ctx.waitForRun("job-shutdown-force-1");

  const signalAt = Date.now();
  ctx.node.kill("SIGTERM");
  await until(() => ctx.heartbeatsAfter(signalAt).length >= 2, "heartbeats after first SIGTERM", 15_000);
  assert.equal(ctx.node.exitCode, null, "daemon is draining, still up");

  const forceAt = Date.now();
  ctx.node.kill("SIGTERM");
  await until(() => ctx.node.exitCode !== null, "daemon to exit after the second SIGTERM", 45_000);
  const settled = await ctx.exited;
  assert.equal(settled.signal, null);
  assert.equal(settled.code, 0, ctx.node.log);
  assert.ok(Date.now() - forceAt < 30_000, "second signal skipped the 60s grace");
  assert.equal(await ctx.jobStatus("job-shutdown-force-1"), "canceled", "terminal outcome reported for the terminated run");
  await until(() => !pidAlive(childPid), "fake runtime pid to be gone", 10_000);
  await ctx.assertHeartbeatGapBound();
});

test("SIGTERM with no in-flight runs: the daemon exits 0 within a few seconds", { timeout: 60_000 }, async (t) => {
  const ctx = await setup(t, { name: "node-shutdown-idle", mode: "run", stopGraceMs: 60_000 });
  const signalAt = Date.now();
  ctx.node.kill("SIGTERM");
  await until(() => ctx.node.exitCode !== null, "idle daemon to exit", 15_000);
  const settled = await ctx.exited;
  assert.equal(settled.signal, null);
  assert.equal(settled.code, 0, ctx.node.log);
  assert.ok(Date.now() - signalAt < 10_000, "idle exit is prompt");
  await ctx.assertHeartbeatGapBound();
});

// The Linux scenarios above only exercise the fake-systemd double on
// Linux hosts; this standalone check runs the double on every platform
// so a broken `stop` escalation (e.g. the SIGKILL timer being cancelled
// by an early exit) fails locally too, not only in Linux CI.
test("fake-systemd double: stop escalates to SIGKILL and exits 0 for a SIGTERM-ignoring payload", { timeout: 30_000 }, async (t) => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-fake-systemd-"));
  const modeFile = join(root, "fake-claude-mode");
  const pidFile = join(root, "fake-claude.pid");
  writeFileSync(modeFile, "ignore-term");
  const fakeClaude = join(root, "claude");
  writeFakeClaude(fakeClaude, pidFile, modeFile);
  const fakeSystemd = join(root, "fake-systemd");
  writeFakeSystemd(fakeSystemd, pidFile);

  const unit = spawn(fakeSystemd, ["--unit=agent-deck-worker-double.service", "--", fakeClaude, "-p", "hi"], { stdio: "ignore" });
  const unitExited = new Promise((resolve) => unit.once("close", (code, signal) => resolve({ code, signal })));
  let payloadPid = null;
  t.after(async () => {
    if (payloadPid !== null) killGroup(payloadPid, "SIGKILL");
    if (unit.exitCode === null) killGroup(unit.pid, "SIGKILL");
    await unitExited.catch(() => {});
    rmSync(root, { recursive: true, force: true });
  });
  await until(() => existsSync(pidFile) && readFileSync(pidFile, "utf8").trim().length > 0, "fake runtime pid");
  payloadPid = Number(readFileSync(pidFile, "utf8").trim());
  assert.ok(pidAlive(payloadPid), "payload is running");

  const stop = spawn(fakeSystemd, ["--user", "stop", "agent-deck-worker-double.service"], { stdio: "ignore" });
  const stopExited = await new Promise((resolve) => stop.once("close", (code, signal) => resolve({ code, signal })));
  assert.equal(stopExited.signal, null);
  assert.equal(stopExited.code, 0, "systemctl stop double exits 0 after delivering the escalation");
  await until(() => !pidAlive(payloadPid), "SIGTERM-ignoring payload to be SIGKILLed", 10_000);
  const settled = await unitExited;
  assert.equal(settled.code, 137, "unit propagates the payload's SIGKILL death");
});
