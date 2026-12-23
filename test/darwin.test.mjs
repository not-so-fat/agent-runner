import { readFileSync } from "node:fs";
import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
const NOW = 1_700_000_000_000;
const now = () => NOW;

const {
  createDarwinBudget,
  createDarwinLauncher,
  parseMemoryPressureOutput,
  createMemoryPressureSampler,
  createKeepAwakeLeaseManager,
  createNode,
  validateNodeHeartbeat,
} = api;

async function flush() {
  for (let i = 0; i < 3; i += 1) await new Promise((resolvePromise) => setImmediate(resolvePromise));
}

function fakeChildren(startPid = 100) {
  let nextPid = startPid;
  const byPid = new Map();
  const spawnChild = (command) => {
    const pid = nextPid;
    nextPid += 100;
    let settle;
    const done = new Promise((resolvePromise, rejectPromise) => { settle = { resolvePromise, rejectPromise }; });
    const child = {
      pid,
      command: [...command],
      closed: false,
      done,
      close(exitCode = 0) {
        if (child.closed) return;
        child.closed = true;
        settle.resolvePromise({ exitCode, stdout: "", stderr: "" });
      },
      crash(error) {
        if (child.closed) return;
        child.closed = true;
        settle.rejectPromise(error);
      },
    };
    byPid.set(pid, child);
    return child;
  };
  return { spawnChild, byPid };
}

function fakeKillTree(children) {
  const kills = [];
  const killTree = (pid, signal) => {
    kills.push({ pid, signal });
    children.byPid.get(pid)?.close(143);
    return true;
  };
  return { killTree, kills };
}

function fakeTimeoutScheduler() {
  const timers = [];
  return {
    timers,
    setTimeoutFn(fn, ms) {
      const timer = { fn, ms, cleared: false, fired: false, unref() {} };
      timers.push(timer);
      return timer;
    },
    clearTimeoutFn(timer) {
      if (timer) timer.cleared = true;
    },
    fireNext() {
      const timer = timers.find((t) => !t.cleared && !t.fired);
      if (!timer) throw new Error("no pending fake timer to fire");
      timer.fired = true;
      timer.fn();
      return timer;
    },
    pending() {
      return timers.filter((t) => !t.cleared && !t.fired).length;
    },
  };
}

function fakeCaffeinate() {
  const spawned = [];
  const spawnCaffeinate = (command) => {
    const closeListeners = [];
    const fake = {
      pid: 4242 + spawned.length,
      command: [...command],
      signals: [],
      closed: false,
      kill(signal) { this.signals.push(signal); },
      onClose(listener) { closeListeners.push(listener); },
      simulateClose() {
        if (fake.closed) return;
        fake.closed = true;
        for (const listener of closeListeners) listener();
      },
    };
    spawned.push(fake);
    return fake;
  };
  return { spawnCaffeinate, spawned };
}

test("no local budget: memory pressure and unit counts never refuse or pause a claim", async () => {
  // Pressure parsing: percentages map through the warn/critical thresholds (reported only).
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 42%"), { level: "normal", freePercent: 42 });
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 20%"), { level: "warn", freePercent: 20 });
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 5%"), { level: "critical", freePercent: 5 });
  assert.equal(parseMemoryPressureOutput("memory pressure: critical").level, "critical");
  assert.throws(() => parseMemoryPressureOutput("no numbers here"), /unrecognized memory pressure/);

  let freePercent = 60;
  const children = fakeChildren(300);
  const { killTree } = fakeKillTree(children);
  const { spawnCaffeinate, spawned } = fakeCaffeinate();
  const budget = createDarwinBudget({ pressureSampler: () => ({ freePercent }) });
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    keepAwake: createKeepAwakeLeaseManager({ spawnCaffeinate }),
  });

  // No unit budget: far more heavy jobs than the old 8-unit total all fit.
  for (let i = 0; i < 20; i += 1) budget.reserve({ jobId: `heavy-${i}` });
  assert.equal(budget.runningJobIds().length, 20);
  for (let i = 0; i < 20; i += 1) budget.release(`heavy-${i}`);

  for (const [percent, level] of [[20, "warn"], [5, "critical"]]) {
    freePercent = percent;
    assert.equal(budget.pressure(), level);

    // A launch under pressure starts the job.
    const job = await launcher.launch({ jobId: `job-${level}`, command: ["worker", level] });
    assert.equal("softCapBytes" in job, false);
    children.byPid.get(job.pid).close(0);
    await job.done;
    assert.equal(await job.stop(), true);
  }
  assert.equal(spawned.length, 2, "each launch under pressure took a keep-awake lease");

  freePercent = 5;
  const node = createNode({ id: "node-mac-1", now, budget });
  const heartbeat = node.heartbeat();
  assert.equal("capacity" in heartbeat.payload, false);
  assert.deepEqual(validateNodeHeartbeat(heartbeat.payload), { ok: true, errors: [] });

  // The production async sampler still reads `memory_pressure` and
  // reports its level; a failing sampler reads as warn; neither gates.
  {
    let prodFreePercent = 5;
    let prodSamplerFails = false;
    const prodRunnerCalls = [];
    const prodRunner = async (argv) => {
      prodRunnerCalls.push([...argv]);
      if (prodSamplerFails) return { code: 1, stdout: "", stderr: "memory_pressure unavailable" };
      return { code: 0, stdout: `System-wide memory free percentage: ${prodFreePercent}%\n`, stderr: "" };
    };
    const prodBudget = createDarwinBudget({ pressureSampler: createMemoryPressureSampler({ runner: prodRunner }) });
    await prodBudget.refreshPressure();
    assert.deepEqual(prodRunnerCalls.at(-1), ["memory_pressure"]);
    assert.equal(prodBudget.pressure(), "critical");
    prodSamplerFails = true;
    await prodBudget.refreshPressure();
    assert.equal(prodBudget.pressure(), "warn");
  }

  // Production wiring: the Darwin branch attaches this sampler, keeps
  // the cached sample fresh while idle.
  const binSource = readFileSync(new URL("../bin/agent-runner.js", import.meta.url), "utf8");
  assert.match(
    binSource,
    /createDarwinBudget\(\{ pressureSampler: createMemoryPressureSampler\(\) \}\)/,
    "production Darwin budget carries the memory_pressure sampler",
  );
  assert.match(
    binSource,
    /setInterval\(\(\) => \{ void budget\.refreshPressure\(\); \}/,
    "idle hosts refresh cached pressure",
  );
});

test("fake caffeinate handle exists only while leases are live; bounded stop escalates and retains on failure", async () => {
  const children = fakeChildren(400);
  const { killTree, kills } = fakeKillTree(children);
  const { spawnCaffeinate, spawned } = fakeCaffeinate();
  let freePercent = 60;
  const budget = createDarwinBudget({ totalUnits: 8, pressureSampler: () => ({ freePercent }) });
  const keepAwake = createKeepAwakeLeaseManager({ spawnCaffeinate });
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    keepAwake,
  });
  assert.equal(keepAwake.handle, null, "no handle before any lease");
  assert.equal(keepAwake.hasHandle(), false);

  // Completion: done settling releases the lease even before stop().
  const done = await launcher.launch({ jobId: "job-done", command: ["worker", "done"] });
  assert.equal(spawned.length, 1);
  assert.deepEqual(spawned[0].command, ["caffeinate", "-dimsu"]);
  assert.equal(keepAwake.hasHandle(), true);
  assert.equal(keepAwake.handle.pid, spawned[0].pid);
  assert.equal(keepAwake.leaseCount, 1);
  assert.equal(done.lease.released, false);
  children.byPid.get(done.pid).close(0);
  assert.equal((await done.done).exitCode, 0);
  assert.equal(done.lease.released, true, "completion releases the lease");
  assert.equal(keepAwake.handle, null, "completion releases the caffeinate handle");
  assert.deepEqual(spawned[0].signals, ["SIGTERM"]);
  assert.equal(await done.stop(), true, "stop after completion still frees the reservation");
  assert.equal(budget.has("job-done"), false);
  assert.equal(await done.stop(), false, "stop is idempotent once freed");

  // Crash: a rejecting child also releases the handle before stop().
  const crashed = await launcher.launch({ jobId: "job-crash", command: ["worker", "crash"] });
  assert.equal(spawned.length, 2, "a fresh lease spawns a fresh handle");
  assert.equal(keepAwake.hasHandle(), true);
  children.byPid.get(crashed.pid).crash(new Error("child exploded"));
  await assert.rejects(crashed.done, /child exploded/);
  assert.equal(crashed.lease.released, true, "crash releases the lease");
  assert.equal(keepAwake.handle, null, "crash releases the caffeinate handle");
  assert.deepEqual(spawned[1].signals, ["SIGTERM"]);
  assert.equal(await crashed.stop(), true);
  assert.equal(budget.has("job-crash"), false);

  // Cancel: aborting the launch signal terminates the tree and the lease.
  const controller = new AbortController();
  const canceled = await launcher.launch({
    jobId: "job-cancel", command: ["worker", "cancel"], signal: controller.signal,
  });
  assert.equal(keepAwake.hasHandle(), true);
  controller.abort();
  assert.equal((await canceled.done).exitCode, 143);
  assert.deepEqual(kills.at(-1), { pid: canceled.pid, signal: "SIGTERM" });
  assert.equal(canceled.lease.released, true, "cancel releases the lease");
  assert.equal(keepAwake.handle, null, "cancel releases the caffeinate handle");
  assert.equal(await canceled.stop(), true);
  assert.equal(budget.has("job-cancel"), false);

  // Overlap: two live jobs share one handle; it survives the first
  // completion and is released only with the last lease.
  const first = await launcher.launch({ jobId: "job-one", command: ["worker", "one"] });
  const second = await launcher.launch({ jobId: "job-two", command: ["worker", "two"] });
  assert.equal(spawned.length, 4, "overlapping leases share a single caffeinate handle");
  assert.equal(keepAwake.leaseCount, 2);
  children.byPid.get(first.pid).close(0);
  await first.done;
  assert.equal(keepAwake.hasHandle(), true, "handle survives while a sibling lease is live");
  assert.equal(keepAwake.leaseCount, 1);
  assert.deepEqual(spawned.at(-1).signals, [], "shared handle not signalled yet");
  await first.stop();
  assert.equal(keepAwake.hasHandle(), true);
  children.byPid.get(second.pid).close(0);
  await second.done;
  assert.equal(keepAwake.handle, null, "handle released with the last lease");
  assert.deepEqual(spawned.at(-1).signals, ["SIGTERM"]);
  await second.stop();

  // Memory pressure never refuses a claim (reported only).
  freePercent = 10;
  assert.equal(keepAwake.handle, null);
  assert.equal(spawned.length, 4);
  freePercent = 60;

  // Unexpected caffeinate exit: while a lease is live the handle is
  // respawned (the job keeps its keep-awake cover); the deliberate
  // termination on last-lease release does not respawn.
  {
    const awake = await launcher.launch({ jobId: "job-awake", command: ["worker", "awake"] });
    assert.equal(spawned.length, 5);
    assert.equal(keepAwake.hasHandle(), true);
    assert.equal(keepAwake.handle.pid, spawned[4].pid);
    spawned[4].simulateClose();
    assert.equal(awake.lease.released, false, "lease survives the caffeinate exit");
    assert.equal(keepAwake.leaseCount, 1);
    assert.equal(spawned.length, 6, "unexpected close respawns the caffeinate handle while leases remain");
    assert.equal(keepAwake.hasHandle(), true, "live lease keeps a keep-awake handle after unexpected exit");
    assert.equal(keepAwake.handle.pid, spawned[5].pid, "respawned handle replaces the exited one");
    assert.notEqual(spawned[5].pid, spawned[4].pid);
    assert.deepEqual(spawned[4].signals, [], "exited handle was not signalled by the manager");
    children.byPid.get(awake.pid).close(0);
    await awake.done;
    assert.equal(awake.lease.released, true);
    assert.equal(keepAwake.handle, null, "last lease releases the respawned handle");
    assert.deepEqual(spawned[5].signals, ["SIGTERM"], "deliberate termination signals the respawned handle");
    spawned[5].simulateClose();
    assert.equal(spawned.length, 6, "deliberate last-lease termination does not respawn");
    assert.equal(keepAwake.hasHandle(), false);
    assert.equal(await awake.stop(), true);
    assert.equal(budget.has("job-awake"), false);
  }

  // Bounded stop: SIGTERM → grace → SIGKILL escalation on virtual
  // timers. A tree that survives both graces fails the stop and
  // retains containment; a later observed exit lets a retried stop
  // release everything.
  {
    const stopTimers = fakeTimeoutScheduler();
    const stopChildren = fakeChildren(600);
    const stopKills = [];
    let stopMode = "sigkill-only";
    const stopKillTree = (pid, signal) => {
      stopKills.push({ pid, signal });
      if (stopMode === "sigkill-only" && signal === "SIGKILL") stopChildren.byPid.get(pid)?.close(137);
      return true;
    };
    const { spawnCaffeinate: spawnCaffeinateS, spawned: spawnedS } = fakeCaffeinate();
    const stopBudget = createDarwinBudget({ totalUnits: 8, pressureSampler: () => ({ freePercent: 60 }) });
    const stopKeepAwake = createKeepAwakeLeaseManager({ spawnCaffeinate: spawnCaffeinateS });
    const stopLauncher = createDarwinLauncher({
      budget: stopBudget,
      spawnChild: stopChildren.spawnChild,
      killTree: stopKillTree,
      keepAwake: stopKeepAwake,
      terminateGraceMs: 1_000,
      setTimeoutFn: stopTimers.setTimeoutFn,
      clearTimeoutFn: stopTimers.clearTimeoutFn,
    });

    // SIGTERM ignored: grace expiry escalates to SIGKILL, stop succeeds.
    const stubborn = await stopLauncher.launch({ jobId: "job-stubborn", command: ["worker", "stubborn"] });
    assert.equal(stopKeepAwake.hasHandle(), true);
    const stopping = stubborn.stop();
    await flush();
    assert.deepEqual(stopKills, [{ pid: stubborn.pid, signal: "SIGTERM" }]);
    assert.equal(stopChildren.byPid.get(stubborn.pid).closed, false, "SIGTERM ignored: still running");
    assert.equal(stopTimers.pending(), 1, "stop waits out the SIGTERM grace, bounded");
    assert.equal(stopTimers.timers.at(-1).ms, 1_000);
    assert.equal(stopBudget.has("job-stubborn"), true, "reservation held while terminating");
    stopTimers.fireNext();
    await flush();
    assert.deepEqual(stopKills.at(-1), { pid: stubborn.pid, signal: "SIGKILL" }, "grace expiry escalates to SIGKILL");
    assert.equal(await stopping, true, "stop settles once SIGKILL lands");
    assert.equal(stopChildren.byPid.get(stubborn.pid).closed, true);
    assert.equal(stopBudget.has("job-stubborn"), false, "reservation freed after escalation");
    assert.equal(stubborn.lease.released, true, "keep-awake lease released");
    assert.equal(stopKeepAwake.handle, null);
    assert.deepEqual(spawnedS.at(-1).signals, ["SIGTERM"]);

    // Even SIGKILL ignored: stop fails (bounded, never hangs) and
    // retains handle, reservation and lease.
    stopMode = "ignore-all";
    const immortal = await stopLauncher.launch({ jobId: "job-immortal", command: ["worker", "immortal"] });
    let settled = false;
    const stoppingImmortal = immortal.stop().then(
      (value) => { settled = true; return value; },
      (error) => { settled = true; throw error; },
    );
    await flush();
    assert.deepEqual(stopKills.at(-1), { pid: immortal.pid, signal: "SIGTERM" });
    stopTimers.fireNext();
    await flush();
    assert.deepEqual(stopKills.at(-1), { pid: immortal.pid, signal: "SIGKILL" });
    assert.equal(settled, false, "still waiting out the SIGKILL grace");
    assert.equal(stopBudget.has("job-immortal"), true);
    stopTimers.fireNext();
    await assert.rejects(stoppingImmortal, /failed to stop job job-immortal: process tree still running/);
    assert.equal(settled, true, "stop settled after both graces, as a failure");
    assert.equal(stopChildren.byPid.get(immortal.pid).closed, false, "tree survives both signals");
    assert.equal(stopBudget.has("job-immortal"), true, "reservation retained while tree alive");
    assert.equal(immortal.lease.released, false, "keep-awake lease retained while tree alive");
    assert.equal(stopKeepAwake.hasHandle(), true, "caffeinate handle retained while tree alive");
    assert.equal(stopLauncher.hasHandle("job-immortal"), true, "handle retained for reconciliation");

    // Reconcile: the tree is finally observed down; a retried stop
    // releases containment and stays idempotent afterwards.
    stopChildren.byPid.get(immortal.pid).close(137);
    await immortal.done;
    assert.equal(await immortal.stop(), true, "retried stop succeeds once exit is observed");
    assert.equal(stopBudget.has("job-immortal"), false);
    assert.equal(immortal.lease.released, true);
    assert.equal(stopKeepAwake.handle, null);
    assert.equal(stopLauncher.hasHandle("job-immortal"), false);
    assert.equal(await immortal.stop(), false, "stop stays idempotent after successful retry");
  }
});
