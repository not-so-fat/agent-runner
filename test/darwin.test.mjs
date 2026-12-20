// Focused Darwin worker-budget checks for @not-so-fat/agent-runner/darwin.
//
// Deterministic cases, doubles and virtual time only, no live
// service calls: (1) injected process samples count a job tree's
// children and the 2s watchdog kills only the over-budget tree,
// (2) weighted admission pauses under memory pressure until normal,
// (3) the shared fake caffeinate handle exists only while leases are
// live and is released after completion, crash, and cancel, plus
// repair-round regressions: a failed tree kill stays tracked and is
// retried, stop() escalates SIGTERM→SIGKILL within bounded grace
// waits, and the production memory-pressure sampler drives the pause.

import { readFileSync } from "node:fs";
import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
import * as darwinModule from "../src/darwin.js";

const MiB = 1024 ** 2;
const GiB = 1024 ** 3;
const NOW = 1_700_000_000_000;
const now = () => NOW;

const {
  createDarwinBudget,
  createDarwinLauncher,
  createDarwinWatchdog,
  aggregateProcessTree,
  parsePsOutput,
  parseMemoryPressureOutput,
  createMemoryPressureSampler,
  createKeepAwakeLeaseManager,
  createNode,
  validateCapacity,
  validateNodeHeartbeat,
} = api;

async function flush() {
  for (let i = 0; i < 3; i += 1) await new Promise((resolvePromise) => setImmediate(resolvePromise));
}

function fakeScheduler() {
  const timers = [];
  return {
    timers,
    setIntervalFn(fn, ms) {
      const timer = { fn, ms, cleared: false, unref() {} };
      timers.push(timer);
      return timer;
    },
    clearIntervalFn(timer) {
      if (timer) timer.cleared = true;
    },
  };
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
    const fake = {
      pid: 4242 + spawned.length,
      command: [...command],
      signals: [],
      kill(signal) { this.signals.push(signal); },
    };
    spawned.push(fake);
    return fake;
  };
  return { spawnCaffeinate, spawned };
}

test("injected samples count children and kill only the over-budget job", async () => {
  assert.equal(api.createDarwinBudget, darwinModule.createDarwinBudget);
  assert.equal(api.createDarwinLauncher, darwinModule.createDarwinLauncher);
  assert.equal(api.DARWIN_DEFAULT_TOTAL_UNITS, 8);
  assert.equal(api.DEFAULT_WATCHDOG_INTERVAL_MS, 2_000);

  // Pure sampling surface: ps output (KiB) and tree aggregation edges.
  const parsed = parsePsOutput("  100     1 600000\n 101   100 500000\n");
  assert.deepEqual(parsed.map((p) => [p.pid, p.ppid, p.rssBytes]), [
    [100, 1, 600_000 * 1024],
    [101, 100, 500_000 * 1024],
  ]);
  assert.equal(aggregateProcessTree(parsed, 999).found, false);
  assert.equal(aggregateProcessTree(parsed, 999).childCount, 0);
  assert.equal(aggregateProcessTree(parsed, 999).totalRssBytes, 0);

  let samples = [];
  const scheduler = fakeScheduler();
  const children = fakeChildren(100);
  const { killTree, kills } = fakeKillTree(children);
  const overBudgetEvents = [];
  const budget = createDarwinBudget({ totalUnits: 4 });
  const watchdog = createDarwinWatchdog({
    intervalMs: 2_000,
    sampleProcesses: async () => samples,
    killTree,
    setIntervalFn: scheduler.setIntervalFn,
    clearIntervalFn: scheduler.clearIntervalFn,
    now,
    budget,
    onOverBudget: (info) => overBudgetEvents.push(info),
  });
  const { spawnCaffeinate } = fakeCaffeinate();
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    watchdog,
    keepAwake: createKeepAwakeLeaseManager({ spawnCaffeinate }),
  });

  const heavyJobRoot = 100;
  const lightJobRoot = 200;
  const jobA = await launcher.launch({ jobId: "job-a", weight: "light", command: ["worker", "a"] });
  const jobB = await launcher.launch({ jobId: "job-b", weight: "standard", command: ["worker", "b"] });
  assert.equal(jobA.pid, heavyJobRoot);
  assert.equal(jobB.pid, lightJobRoot);
  assert.equal(jobA.softCapBytes, GiB, "light soft cap is one unit");
  assert.equal(jobA.reservation.enforcement, "soft", "no per-process RSS hard limit is claimed");
  assert.equal(watchdog.has("job-a"), true);
  assert.equal(scheduler.timers.length, 1, "watchdog started once");
  assert.equal(scheduler.timers[0].ms, 2_000, "watchdog samples every 2s");

  const tick = scheduler.timers[0].fn;
  const tree = (aRootMiB, aChildMiB, aGrandMiB) => [
    { pid: 100, ppid: 1, rssBytes: aRootMiB * MiB },
    { pid: 101, ppid: 100, rssBytes: aChildMiB * MiB },
    { pid: 102, ppid: 101, rssBytes: aGrandMiB * MiB },
    // Duplicate pid: counted once, never double-counted toward the cap.
    { pid: 101, ppid: 100, rssBytes: 900 * MiB },
    { pid: 200, ppid: 1, rssBytes: 500 * MiB },
    { pid: 201, ppid: 200, rssBytes: 100 * MiB },
    // Unrelated host process far over any cap: never attributed to a job.
    { pid: 999, ppid: 1, rssBytes: 64 * GiB },
  ];

  // Exactly at the soft cap: strictly-over enforcement leaves it running.
  samples = tree(600, 390, 34); // 1024 MiB == 1 GiB light cap
  tick();
  await flush();
  assert.deepEqual(kills, [], "a tree exactly at its soft cap is not killed");
  assert.equal(children.byPid.get(100).closed, false);

  // Children push job-a over its cap although every single process is
  // under it (max 600 MiB individual RSS): the aggregate tree is killed.
  samples = tree(600, 500, 10); // 1110 MiB over the 1 GiB cap, 2 descendants
  tick();
  await flush();
  assert.deepEqual(kills, [{ pid: 100, signal: "SIGTERM" }], "only the over-budget job is killed");
  assert.deepEqual(overBudgetEvents.map((e) => e.jobId), ["job-a"]);
  assert.equal(overBudgetEvents[0].childCount, 2);
  assert.equal(overBudgetEvents[0].processCount, 3);
  assert.equal(overBudgetEvents[0].totalRssBytes, 1110 * MiB);
  assert.equal(launcher.isOverBudget("job-a"), true);
  assert.equal(launcher.isOverBudget("job-b"), false);
  assert.equal(children.byPid.get(100).closed, true, "killed tree's child settles");
  assert.equal(children.byPid.get(200).closed, false, "sibling job untouched");

  const record = watchdog.lastSample;
  const sampleA = record.samples.find((s) => s.jobId === "job-a");
  assert.equal(sampleA.childCount, 2, "sample counts children (grandchild included)");
  assert.equal(sampleA.processCount, 3);
  assert.equal(sampleA.totalRssBytes, 1110 * MiB);
  assert.equal(sampleA.killed, true);
  const sampleB = record.samples.find((s) => s.jobId === "job-b");
  assert.equal(sampleB.childCount, 1);
  assert.equal(sampleB.totalRssBytes, 600 * MiB);
  assert.equal(sampleB.overBudget, false);
  assert.equal(sampleB.killed, false);
  assert.equal(record.killedJobIds.length, 1);
  assert.equal(record.killedJobIds[0], "job-a");
  assert.equal(watchdog.has("job-a"), false, "killed job untracked so later ticks do not re-signal it");
  assert.equal(watchdog.has("job-b"), true);

  // The killed job's reservation is freed only by stop(); the sibling's is live.
  assert.equal(budget.has("job-a"), true);
  assert.equal(await jobA.stop(), true);
  assert.equal(budget.has("job-a"), false);
  assert.equal(budget.has("job-b"), true);
  assert.equal(budget.freeForOverBudget("job-b").reason, "over_budget");
  assert.equal(budget.has("job-b"), false);

  children.byPid.get(200).close(0);
  await jobB.done;
  await jobB.stop();
  watchdog.stop();
  assert.equal(scheduler.timers[0].cleared, true);
});

test("memory pressure stops claims until normal; admission is by weight", async () => {
  // Pressure parsing: percentages map through the warn/critical thresholds.
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 42%"), { level: "normal", freePercent: 42 });
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 20%"), { level: "warn", freePercent: 20 });
  assert.deepEqual(parseMemoryPressureOutput("System-wide memory free percentage: 5%"), { level: "critical", freePercent: 5 });
  assert.equal(parseMemoryPressureOutput("memory pressure: critical").level, "critical");
  assert.throws(() => parseMemoryPressureOutput("no numbers here"), /unrecognized memory pressure/);

  let freePercent = 60;
  const children = fakeChildren(300);
  const { killTree } = fakeKillTree(children);
  const { spawnCaffeinate, spawned } = fakeCaffeinate();
  const budget = createDarwinBudget({
    totalUnits: 2,
    pressureSampler: () => ({ freePercent }),
  });
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    keepAwake: createKeepAwakeLeaseManager({ spawnCaffeinate }),
    autoStartWatchdog: false,
  });

  // Weighted admission at the boundary: standard (2) fits, heavy (4) never does.
  assert.equal(budget.check("heavy").ok, false);
  assert.match(budget.check("heavy").errors.join("; "), /insufficient units/);
  budget.reserve({ jobId: "job-a", weight: "standard" });
  assert.equal(budget.capacitySnapshot().availableWeight, 0);
  assert.throws(() => budget.reserve({ jobId: "job-b", weight: "light" }), /refused claim.*insufficient units/);
  assert.equal(budget.release("job-a").units, 2);

  for (const [percent, level] of [[20, "warn"], [5, "critical"]]) {
    freePercent = percent;
    const refused = budget.check("light");
    assert.equal(refused.ok, false, level);
    assert.equal(refused.pressure, level);
    assert.equal(refused.claimsPaused, true);
    assert.match(refused.errors.join("; "), /memory pressure is \w+: claims paused until pressure returns to normal/);
    assert.throws(() => budget.reserve({ jobId: "job-x", weight: "light" }), /refused claim.*memory pressure/);
    const snapshot = budget.capacitySnapshot();
    assert.equal(snapshot.availableWeight, 0, `${level}: advertised fit is zero while paused`);
    assert.deepEqual(snapshot.fits, { light: false, standard: false, heavy: false });
    assert.deepEqual(validateCapacity(snapshot), { ok: true, errors: [] });
    assert.equal(budget.residual().reservedUnits, 0, "refused claims mutated nothing");

    // A paused host also refuses at launch: nothing spawns, no lease is taken.
    await assert.rejects(
      launcher.launch({ jobId: "job-x", weight: "light", command: ["worker", "x"] }),
      /refused claim.*memory pressure/,
    );
    assert.equal(children.byPid.size, 0, `${level}: no child spawned`);
    assert.equal(spawned.length, 0, `${level}: no caffeinate handle spawned`);
    assert.equal(launcher.keepAwake.hasHandle(), false);
  }

  // The heartbeat surface under pressure advertises the pause in-contract.
  freePercent = 20;
  const node = createNode({ id: "node-mac-1", now, budget });
  const heartbeat = node.heartbeat();
  assert.equal(heartbeat.payload.capacity.availableWeight, 0);
  assert.equal(heartbeat.payload.capacity.claimsPaused, true);
  assert.deepEqual(validateNodeHeartbeat(heartbeat.payload), { ok: true, errors: [] });

  // Back to normal: claims resume immediately.
  freePercent = 60;
  assert.equal(budget.pressure(), "normal");
  assert.equal(budget.claimsPaused(), false);
  assert.equal(budget.check("light").ok, true);
  budget.reserve({ jobId: "job-b", weight: "light" });
  assert.equal(budget.residual().reservedUnits, 1);
  assert.equal(budget.release("job-b").reason, "released");
});

test("fake caffeinate handle exists only while leases are live (cancel, crash, completion)", async () => {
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
    autoStartWatchdog: false,
  });
  assert.equal(keepAwake.handle, null, "no handle before any lease");
  assert.equal(keepAwake.hasHandle(), false);

  // Completion: done settling releases the lease even before stop().
  const done = await launcher.launch({ jobId: "job-done", weight: "light", command: ["worker", "done"] });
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
  const crashed = await launcher.launch({ jobId: "job-crash", weight: "light", command: ["worker", "crash"] });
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
    jobId: "job-cancel", weight: "light", command: ["worker", "cancel"], signal: controller.signal,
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
  const first = await launcher.launch({ jobId: "job-one", weight: "light", command: ["worker", "one"] });
  const second = await launcher.launch({ jobId: "job-two", weight: "light", command: ["worker", "two"] });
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

  // A refused claim (pressure) takes no lease and spawns no handle.
  freePercent = 10;
  await assert.rejects(
    launcher.launch({ jobId: "job-refused", weight: "light", command: ["worker", "refused"] }),
    /memory pressure/,
  );
  assert.equal(keepAwake.handle, null);
  assert.equal(spawned.length, 4, "refused claim spawned no caffeinate handle");
  freePercent = 60;
});

test("watchdog retries a tree whose kill could not be delivered", async () => {
  let samples = [];
  const scheduler = fakeScheduler();
  const children = fakeChildren(100);
  const killAttempts = [];
  let deliver = false;
  // First tick: neither process group nor root can be signalled, so the
  // kill double reports failure (false) exactly like defaultKillTree.
  const killTree = (pid, signal) => {
    killAttempts.push({ pid, signal });
    if (!deliver) return false;
    children.byPid.get(pid)?.close(143);
    return true;
  };
  const overBudgetEvents = [];
  const budget = createDarwinBudget({ totalUnits: 4 });
  const watchdog = createDarwinWatchdog({
    intervalMs: 2_000,
    sampleProcesses: async () => samples,
    killTree,
    setIntervalFn: scheduler.setIntervalFn,
    clearIntervalFn: scheduler.clearIntervalFn,
    now,
    budget,
    onOverBudget: (info) => overBudgetEvents.push(info),
  });
  const { spawnCaffeinate } = fakeCaffeinate();
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    watchdog,
    keepAwake: createKeepAwakeLeaseManager({ spawnCaffeinate }),
  });
  const job = await launcher.launch({ jobId: "job-a", weight: "light", command: ["worker", "a"] });

  // 1100 MiB aggregate over the 1 GiB light cap: every tick is over-budget.
  samples = [
    { pid: 100, ppid: 1, rssBytes: 600 * MiB },
    { pid: 101, ppid: 100, rssBytes: 500 * MiB },
  ];
  const tick = scheduler.timers[0].fn;
  tick();
  await flush();
  assert.deepEqual(killAttempts, [{ pid: 100, signal: "SIGTERM" }]);
  assert.equal(watchdog.lastSample.samples[0].killed, false, "undelivered kill is not a successful kill");
  assert.match(watchdog.lastSample.samples[0].killError, /could not signal/);
  assert.deepEqual(watchdog.lastSample.killedJobIds, []);
  assert.equal(watchdog.has("job-a"), true, "failed kill keeps the job tracked for retry");
  assert.deepEqual(overBudgetEvents, [], "no over-budget kill is reported for a failed signal");
  assert.equal(launcher.isOverBudget("job-a"), false);
  assert.equal(children.byPid.get(100).closed, false, "the tree is still running");
  assert.equal(budget.has("job-a"), true);

  // Next tick retries the still-over-budget tree and now delivers.
  deliver = true;
  tick();
  await flush();
  assert.equal(killAttempts.length, 2, "later sample retries the kill");
  assert.deepEqual(killAttempts[1], { pid: 100, signal: "SIGTERM" });
  assert.equal(watchdog.lastSample.samples[0].killed, true);
  assert.deepEqual(watchdog.lastSample.killedJobIds, ["job-a"]);
  assert.equal(watchdog.has("job-a"), false, "delivered kill untracks the job");
  assert.deepEqual(overBudgetEvents.map((e) => e.jobId), ["job-a"]);
  assert.equal(launcher.isOverBudget("job-a"), true);
  assert.equal(children.byPid.get(100).closed, true);

  assert.equal(await job.stop(), true);
  assert.equal(budget.has("job-a"), false);
  watchdog.stop();
});

test("stop escalates past a SIGTERM-ignoring process and never waits forever", async () => {
  const timers = fakeTimeoutScheduler();
  const children = fakeChildren(600);
  const kills = [];
  let mode = "sigkill-only";
  const killTree = (pid, signal) => {
    kills.push({ pid, signal });
    if (mode === "sigkill-only" && signal === "SIGKILL") children.byPid.get(pid)?.close(137);
    return true;
  };
  const { spawnCaffeinate, spawned } = fakeCaffeinate();
  const budget = createDarwinBudget({ totalUnits: 8, pressureSampler: () => ({ freePercent: 60 }) });
  const keepAwake = createKeepAwakeLeaseManager({ spawnCaffeinate });
  const launcher = createDarwinLauncher({
    budget,
    spawnChild: children.spawnChild,
    killTree,
    keepAwake,
    autoStartWatchdog: false,
    terminateGraceMs: 1_000,
    setTimeoutFn: timers.setTimeoutFn,
    clearTimeoutFn: timers.clearTimeoutFn,
  });

  // Phase 1: SIGTERM is ignored; the grace expiry escalates to SIGKILL.
  const stubborn = await launcher.launch({ jobId: "job-stubborn", weight: "light", command: ["worker", "stubborn"] });
  assert.equal(keepAwake.hasHandle(), true);
  const stopping = stubborn.stop();
  await flush();
  assert.deepEqual(kills, [{ pid: stubborn.pid, signal: "SIGTERM" }]);
  assert.equal(children.byPid.get(stubborn.pid).closed, false, "SIGTERM ignored: still running");
  assert.equal(timers.pending(), 1, "stop waits out the SIGTERM grace, bounded");
  assert.equal(timers.timers.at(-1).ms, 1_000);
  assert.equal(budget.has("job-stubborn"), true, "reservation held while terminating");
  timers.fireNext();
  await flush();
  assert.deepEqual(kills.at(-1), { pid: stubborn.pid, signal: "SIGKILL" }, "grace expiry escalates to SIGKILL");
  assert.equal(await stopping, true, "stop settles once SIGKILL lands");
  assert.equal(children.byPid.get(stubborn.pid).closed, true);
  assert.equal(budget.has("job-stubborn"), false, "reservation freed after escalation");
  assert.equal(stubborn.lease.released, true, "keep-awake lease released");
  assert.equal(keepAwake.handle, null);
  assert.deepEqual(spawned.at(-1).signals, ["SIGTERM"]);

  // Phase 2: even SIGKILL is ignored. stop() must still settle after
  // the second grace and release the reservation/lease, not hang.
  mode = "ignore-all";
  const immortal = await launcher.launch({ jobId: "job-immortal", weight: "light", command: ["worker", "immortal"] });
  let settled = false;
  const stoppingImmortal = immortal.stop().then((value) => { settled = true; return value; });
  await flush();
  assert.deepEqual(kills.at(-1), { pid: immortal.pid, signal: "SIGTERM" });
  timers.fireNext();
  await flush();
  assert.deepEqual(kills.at(-1), { pid: immortal.pid, signal: "SIGKILL" });
  assert.equal(settled, false, "still waiting out the SIGKILL grace");
  assert.equal(budget.has("job-immortal"), true);
  timers.fireNext();
  assert.equal(await stoppingImmortal, true, "stop settles after both graces expire");
  assert.equal(settled, true);
  assert.equal(children.byPid.get(immortal.pid).closed, false, "process survived, but stop did not hang on it");
  assert.equal(budget.has("job-immortal"), false, "reservation released instead of retained forever");
  assert.equal(immortal.lease.released, true, "lease released instead of retained forever");
  assert.equal(keepAwake.handle, null);
  assert.equal(await immortal.stop(), false, "stop stays idempotent after the bounded give-up");
});

test("production memory_pressure sampler pauses claims until normal", async () => {
  // The exact sampler factory the production Darwin branch wires in
  // bin/agent-runner.js, driven by a fake `memory_pressure` runner.
  let freePercent = 60;
  let samplerFails = false;
  const runnerCalls = [];
  const runner = async (argv) => {
    runnerCalls.push([...argv]);
    if (samplerFails) return { code: 1, stdout: "", stderr: "memory_pressure unavailable" };
    return { code: 0, stdout: `System-wide memory free percentage: ${freePercent}%\n`, stderr: "" };
  };
  const budget = createDarwinBudget({
    totalUnits: 2,
    pressureSampler: createMemoryPressureSampler({ runner }),
  });

  // Async sampler: sync checks read the cache that refreshPressure fills.
  await budget.refreshPressure();
  assert.deepEqual(runnerCalls.at(-1), ["memory_pressure"]);
  assert.equal(budget.pressure(), "normal");
  assert.equal(budget.check("light").ok, true);

  freePercent = 5;
  await budget.refreshPressure();
  assert.equal(budget.pressure(), "critical");
  assert.equal(budget.claimsPaused(), true);
  assert.equal(budget.check("light").ok, false);
  assert.match(budget.check("light").errors.join("; "), /memory pressure is critical: claims paused/);
  assert.equal(budget.capacitySnapshot().availableWeight, 0, "heartbeats advertise no capacity while paused");
  assert.throws(() => budget.reserve({ jobId: "job-x", weight: "light" }), /refused claim.*memory pressure/);

  // An unreadable sampler fails closed for admission (warn), never open.
  samplerFails = true;
  await budget.refreshPressure();
  assert.equal(budget.pressure(), "warn");
  assert.equal(budget.claimsPaused(), true);
  assert.equal(budget.capacitySnapshot().availableWeight, 0);

  // Pressure back to normal: claims resume.
  samplerFails = false;
  freePercent = 60;
  await budget.refreshPressure();
  assert.equal(budget.pressure(), "normal");
  assert.equal(budget.claimsPaused(), false);
  assert.equal(budget.check("light").ok, true);

  // Production wiring: the Darwin branch in bin/agent-runner.js really
  // attaches this sampler and keeps the cached sample fresh while idle.
  const binSource = readFileSync(new URL("../bin/agent-runner.js", import.meta.url), "utf8");
  assert.match(
    binSource,
    /createDarwinBudget\(\{ pressureSampler: createMemoryPressureSampler\(\) \}\)/,
    "production Darwin budget carries the memory_pressure sampler",
  );
  assert.match(
    binSource,
    /setInterval\(\(\) => \{ void budget\.refreshPressure\(\); \}/,
    "idle hosts refresh cached pressure so heartbeats advertise the pause",
  );
});
