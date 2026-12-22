// Focused Linux worker-budget checks for @not-so-fat/agent-runner/linux-budget.
//
// Three deterministic cases, doubles and virtual time only, no live service
// calls and no live host memory: (1) captured transient-unit properties show
// NO per-job MemoryMax for any weight (jobs share the slice), with
// MemorySwapMax=0, OOMPolicy=kill, low slice CPUWeight and the unchanged
// 4 GiB aggregate slice ceiling, (2) a claim is refused when either measured
// memory reading (host MemAvailable, slice headroom) is below the configured
// floor or the CPU budget is short, and allowed at/above the floor with
// sufficient CPU — weight no longer gates memory, (3) a failed isolation
// preflight never
// starts a bare process, a post-start capture failure stops the unit before
// releasing (or retains the reservation with a recoverable handle), and OOM
// frees only the affected reservation.
//
// The fake runner simulates `systemctl --user show` / `systemd-run --user`:
// it records every argv, stores the properties from `-p` flags, and reports
// them back on `show`, which is what the launcher captures.

import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
import * as budgetModule from "../src/linux-budget.js";

const GiB = 1024 ** 3;
const NOW = 1_700_000_000_000;
const now = () => NOW;

const {
  WORKERS_SLICE,
  WEIGHT_UNITS,
  createLinuxBudget,
  createLinuxUnitLauncher,
  sliceUnitProperties,
  workerUnitProperties,
  systemdRunArgv,
  unitsForWeight,
  createNode,
  validateCapacity,
  validateNodeHeartbeat,
  parseMemInfoAvailableBytes,
} = api;

const lines = (props) => Object.entries(props).map(([k, v]) => `${k}=${v}`).join("\n") + "\n";

/** Ample measured memory, so non-memory scenarios never depend on the host. */
const ampleMemory = () => ({ hostAvailableBytes: 8 * GiB, sliceHeadroomBytes: 4 * GiB });
const ampleConfig = { memorySampler: ampleMemory };

function fakeSystemd(options = {}) {
  const { sliceProps, failRun = false, failCapture = false, failStop = false, nullStopCode = false, nullRunCode = false, captureProps = null } = options;
  const calls = [];
  const units = new Map();
  // Mutable so a test can flip a failure off mid-scenario (e.g. let a retry
  // stop succeed after the cleanup stop failed). `stopCode` is only present
  // when explicitly passed, so indeterminate values (undefined, NaN) work.
  const flags = { failRun, failCapture, failStop, nullStopCode, nullRunCode, captureProps };
  if ("stopCode" in options) flags.stopCode = options.stopCode;
  const slice = sliceProps ?? {
    LoadState: "loaded",
    CPUWeight: "10",
    MemoryMax: "4G",
    MemorySwapMax: "0",
    OOMPolicy: "kill",
  };
  const runner = async (argv) => {
    calls.push([...argv]);
    if (argv[0] === "systemctl" && argv[2] === "show" && argv[3] === WORKERS_SLICE) {
      return { code: 0, stdout: lines(slice), stderr: "" };
    }
    if (argv[0] === "systemd-run") {
      if (flags.failRun) return { code: 1, stdout: "", stderr: "unit failed" };
      const unit = argv.find((a) => a.startsWith("--unit=")).slice("--unit=".length);
      const props = { Slice: argv.find((a) => a.startsWith("--slice=")).slice("--slice=".length) };
      argv.forEach((arg, i) => {
        if (arg === "-p") {
          const [key, value] = argv[i + 1].split("=");
          props[key] = value;
        }
      });
      units.set(unit, props);
      if (flags.nullRunCode) return { code: null, stdout: "", stderr: "" };
      return { code: 0, stdout: `Running as unit: ${unit}\n`, stderr: "" };
    }
    if (argv[0] === "systemctl" && argv[2] === "show" && units.has(argv[3])) {
      if (flags.failCapture) return { code: 1, stdout: "", stderr: "capture failed" };
      if (flags.captureProps) return { code: 0, stdout: lines(flags.captureProps), stderr: "" };
      return { code: 0, stdout: lines(units.get(argv[3])), stderr: "" };
    }
    if (argv[0] === "systemctl" && argv[2] === "stop") {
      if ("stopCode" in flags) {
        if (flags.stopCode === 0) units.delete(argv[3]);
        return { code: flags.stopCode, stdout: "", stderr: "" };
      }
      if (flags.nullStopCode) return { code: null, stdout: "", stderr: "" };
      if (flags.failStop) return { code: 1, stdout: "", stderr: "stop failed" };
      units.delete(argv[3]);
      return { code: 0, stdout: "", stderr: "" };
    }
    return { code: 1, stdout: "", stderr: `unexpected argv: ${argv.join(" ")}` };
  };
  return { runner, calls, units, flags };
}

test("captured unit properties show no per-job MemoryMax, no swap, OOM kill, low slice CPUWeight, unchanged 4 GiB aggregate", async () => {
  assert.equal(api.createLinuxBudget, budgetModule.createLinuxBudget);
  assert.deepEqual({ ...WEIGHT_UNITS }, { light: 1, standard: 2, heavy: 4 });
  assert.equal(unitsForWeight("light"), 1);
  assert.equal(unitsForWeight(2), 2);
  assert.throws(() => unitsForWeight(3), /unknown worker weight/);
  // Inherited Object.prototype keys are not weights: lookup is own-key only.
  for (const inherited of ["toString", "constructor", "__proto__", "valueOf"]) {
    assert.throws(() => unitsForWeight(inherited), /unknown worker weight/, inherited);
  }

  // Pure properties: slice carries the aggregate ceiling and yields CPU.
  const budget = createLinuxBudget(ampleConfig);
  assert.equal(budget.config.totalUnits, 4);
  assert.equal(budget.config.unitMemoryBytes, GiB);
  assert.equal(budget.config.aggregateMemoryBytes, 4 * GiB);
  assert.equal(budget.config.minAvailableMemoryBytes, 2 * GiB, "default measured-memory floor is 2 GiB");
  assert.equal(
    parseMemInfoAvailableBytes("MemTotal: 8192000 kB\nMemAvailable: 2048 kB\n"),
    2048 * 1024,
    "host MemAvailable is parsed from meminfo (kB)",
  );
  const sliceProps = sliceUnitProperties(budget);
  assert.equal(sliceProps.Slice, "agent-deck-workers.slice");
  assert.equal(sliceProps.MemoryMax, "4G");
  assert.equal(sliceProps.MemoryMaxBytes, 4 * GiB);
  assert.equal(sliceProps.MemorySwapMax, 0);
  assert.equal(sliceProps.OOMPolicy, "kill");
  assert.equal(sliceProps.CPUWeight, 10);
  assert.ok(sliceProps.CPUWeight < 100, "slice CPUWeight is below the systemd default");

  for (const [weight, units] of [["light", 1], ["standard", 2], ["heavy", 4]]) {
    const { runner, calls } = fakeSystemd();
    const isolated = createLinuxBudget(ampleConfig);
    const launcher = createLinuxUnitLauncher({ budget: isolated, runner });
    const command = ["worker-binary", "--job", `job-${weight}`];
    const handle = await launcher.launch({ jobId: `job-${weight}`, weight, command });

    // Captured (systemctl show) unit properties, per weight: uncapped.
    // The fake stores only rendered -p flags, so no MemoryMax at all is
    // the captured proof of no per-job cap.
    assert.equal(handle.properties.MemoryMax, undefined, weight);
    assert.ok(!("MemoryMax" in (handle.properties ?? {})), weight);
    assert.equal(handle.properties.MemorySwapMax, "0", weight);
    assert.equal(handle.properties.OOMPolicy, "kill", weight);
    assert.equal(handle.properties.Slice, "agent-deck-workers.slice", weight);
    assert.equal(handle.properties.CPUQuota, `${units * 100}%`, weight);
    assert.equal(handle.unitName, `agent-deck-worker-job-${weight}.service`);
    // Captured slice properties from preflight: low weight, 4 GiB ceiling.
    assert.equal(handle.sliceProperties.CPUWeight, "10", weight);
    assert.equal(handle.sliceProperties.MemoryMax, "4G", weight);

    // The launch itself went through systemd-run --user in the slice.
    const runArgv = calls.find((argv) => argv[0] === "systemd-run");
    assert.deepEqual(runArgv.slice(0, 3), ["systemd-run", "--user", `--unit=${handle.unitName}`]);
    assert.ok(runArgv.includes("--slice=agent-deck-workers.slice"));
    assert.ok(!runArgv.some((a) => a.startsWith("MemoryMax=")), `no per-job MemoryMax rendered for ${weight}`);
    assert.ok(runArgv.includes("MemorySwapMax=0"));
    assert.ok(runArgv.includes("OOMPolicy=kill"));
    assert.deepEqual(runArgv.slice(runArgv.indexOf("--") + 1), command);

    // Pure-property surface agrees with the captured fixture.
    const pure = workerUnitProperties({ budget: isolated, jobId: `job-${weight}`, weight });
    assert.ok(!("MemoryMax" in pure), weight);
    assert.equal(pure.MemoryMaxBytes, undefined, weight);
    assert.equal(pure.Units, units, weight);
    assert.deepEqual(
      systemdRunArgv({ unitName: pure.Unit, properties: pure, command }).slice(0, 3),
      runArgv.slice(0, 3),
    );

    // Stopping frees the whole reservation again.
    assert.equal(await handle.stop(), true);
    assert.equal(isolated.residual().reservedUnits, 0);
  }

  // Omitted weight (legacy submission without a weight) renders the same
  // uncapped unit and launches: weight only selects the CPU quota.
  {
    const pure = workerUnitProperties({ budget, jobId: "job-omitted" });
    assert.ok(!("MemoryMax" in pure));
    assert.equal(pure.MemorySwapMax, 0);
    assert.equal(pure.OOMPolicy, "kill");
    const { runner, calls } = fakeSystemd();
    const isolated = createLinuxBudget(ampleConfig);
    const launcher = createLinuxUnitLauncher({ budget: isolated, runner });
    const handle = await launcher.launch({ jobId: "job-omitted", command: ["worker-binary"] });
    assert.equal(handle.weight, "standard");
    assert.equal(handle.memoryBytes, null);
    assert.ok(!("MemoryMax" in handle.properties));
    const runArgv = calls.find((argv) => argv[0] === "systemd-run");
    assert.ok(runArgv.includes("--slice=agent-deck-workers.slice"));
    assert.ok(!runArgv.some((a) => a.startsWith("MemoryMax=")));
    assert.equal(await handle.stop(), true);
  }
});

test("claims gate on measured memory floor and CPU budget, not weight-unit memory; residual fit is advertised", () => {
  // No weight-unit memory gating: with ample measured memory, memory is
  // never reserved for any weight (including omitted). But the finite
  // totalUnits CPU-unit budget still bounds claims even when no explicit
  // cpuBudgetMilliCores is configured (the production default): units are
  // CPU admission, not a memory reservation.
  const budget = createLinuxBudget(ampleConfig);
  assert.equal(budget.config.cpuBudgetMilliCores, null, "no explicit millicore budget configured");
  for (const [jobId, weight] of [
    ["job-a", "standard"],
    ["job-b", "light"],
    ["job-c", 1],
  ]) {
    const reservation = budget.reserve({ jobId, weight });
    assert.equal(reservation.memoryBytes, null, `${jobId} carries no memory reservation`);
  }
  assert.equal(budget.residual().reservedUnits, 2 + 1 + 1, "CPU units sum to the 4-unit total");
  assert.equal(budget.residual().availableUnits, 0);
  assert.equal(budget.residual().reservedMemoryBytes, 0, "no weight-based memory reservation");
  assert.equal(
    budget.residual().availableMemoryBytes,
    4 * GiB,
    "available memory is the lesser measured reading (slice headroom)",
  );
  for (const [jobId, weight] of [
    ["job-d", "heavy"],
    ["job-e", "light"],
    ["job-f", undefined],
  ]) {
    assert.throws(
      () => budget.reserve({ jobId, weight }),
      /refused claim.*insufficient units/,
      `${jobId} exceeds the finite CPU-unit budget`,
    );
  }
  assert.equal(budget.residual().reservedUnits, 4, "unit refusals mutated nothing");
  assert.equal(budget.residual().availableUnits, 0, "available units never go negative");
  assert.deepEqual(budget.capacitySnapshot().fits, { light: false, standard: false, heavy: false });
  assert.equal(budget.capacitySnapshot().availableWeight, 0);
  // Freeing one light unit admits exactly one more light (or numeric 1)
  // claim — omitted weight is standard (2 units) and still refuses.
  budget.release("job-b");
  assert.equal(budget.capacitySnapshot().availableWeight, 1);
  assert.throws(() => budget.reserve({ jobId: "job-f", weight: undefined }), /insufficient units/);
  assert.equal(budget.reserve({ jobId: "job-e", weight: "light" }).memoryBytes, null);

  // Regression: three heavy reservations against a default budget (no
  // cpuBudgetMilliCores) must not overcommit past the 4-unit CPU budget.
  const defaultBudget = createLinuxBudget(ampleConfig);
  defaultBudget.reserve({ jobId: "heavy-a", weight: "heavy" });
  assert.equal(defaultBudget.residual().reservedUnits, 4);
  assert.equal(defaultBudget.residual().availableUnits, 0);
  for (const jobId of ["heavy-b", "heavy-c"]) {
    assert.throws(
      () => defaultBudget.reserve({ jobId, weight: "heavy" }),
      /refused claim.*insufficient units/,
      jobId,
    );
  }
  assert.equal(defaultBudget.residual().reservedUnits, 4, "three heavies are 4 units on the books, not 12");
  const defaultSnap = defaultBudget.capacitySnapshot();
  assert.equal(defaultSnap.availableWeight, 0);
  assert.deepEqual(defaultSnap.fits, { light: false, standard: false, heavy: false });
  // Partial default reservation bounds the advertised weight by the
  // remaining units, not by the full totalUnits.
  const partialDefault = createLinuxBudget(ampleConfig);
  partialDefault.reserve({ jobId: "partial-light", weight: "light" });
  assert.equal(partialDefault.capacitySnapshot().availableWeight, 3);
  assert.deepEqual(partialDefault.capacitySnapshot().fits, { light: true, standard: true, heavy: false });

  // Measured-memory floor (default 2 GiB): either reading below the floor
  // refuses admission without mutating state; at the floor it admits.
  let reading = { hostAvailableBytes: 8 * GiB, sliceHeadroomBytes: 4 * GiB };
  const measured = createLinuxBudget({ memorySampler: () => reading });
  reading = { hostAvailableBytes: 2 * GiB - 1, sliceHeadroomBytes: 4 * GiB };
  assert.equal(measured.check("light").ok, false);
  assert.match(measured.check("light").errors.join("; "), /insufficient memory.*host MemAvailable/);
  assert.throws(
    () => measured.reserve({ jobId: "low-host", weight: "light" }),
    /refused claim.*insufficient memory/,
  );
  reading = { hostAvailableBytes: 8 * GiB, sliceHeadroomBytes: 1 * GiB };
  assert.equal(measured.check("standard").ok, false);
  assert.match(measured.check("standard").errors.join("; "), /insufficient memory.*slice headroom/);
  assert.throws(
    () => measured.reserve({ jobId: "low-slice", weight: "standard" }),
    /refused claim.*insufficient memory/,
  );
  assert.equal(measured.residual().reservedUnits, 0, "memory refusals mutated nothing");
  assert.deepEqual(measured.capacitySnapshot().fits, { light: false, standard: false, heavy: false });
  assert.equal(measured.capacitySnapshot().availableWeight, 0);
  reading = { hostAvailableBytes: 2 * GiB, sliceHeadroomBytes: 2 * GiB };
  assert.equal(measured.check("heavy").ok, true, "at the floor admits");
  measured.reserve({ jobId: "at-floor", weight: "heavy" });
  assert.equal(measured.residual().reservedUnits, 4);
  assert.throws(() => measured.reserve({ jobId: "at-floor", weight: "light" }), /already holds/);
  assert.equal(measured.release("at-floor").units, 4);
  assert.equal(measured.release("job-unknown"), null);

  // A configured floor is honored (bytes): 2.5 GiB refuses under a 3 GiB
  // floor even though it passes the 2 GiB default; exactly 3 GiB admits.
  const custom = createLinuxBudget({
    minAvailableMemoryBytes: 3 * GiB,
    memorySampler: () => reading,
  });
  reading = { hostAvailableBytes: 5 * GiB / 2, sliceHeadroomBytes: 5 * GiB / 2 };
  assert.equal(custom.check("light").ok, false);
  assert.match(custom.check("light").errors.join("; "), /below the .* floor/);
  reading = { hostAvailableBytes: 3 * GiB, sliceHeadroomBytes: 3 * GiB };
  assert.equal(custom.check("light").ok, true);
  // A per-call measured reading overrides the sampler.
  assert.equal(
    custom.check("light", { memory: { hostAvailableBytes: 1, sliceHeadroomBytes: 9 * GiB } }).ok,
    false,
  );
  assert.throws(() => createLinuxBudget({ minAvailableMemoryBytes: -1 }), /minAvailableMemoryBytes/);

  // CPU boundary: host config reserves 1 core for control services, leaving
  // a 2000m worker CPU budget on a 3-core host. Units remain (2 of 4 used)
  // but CPU is exhausted, so even a light claim refuses on CPU alone.
  const cpuBudget = createLinuxBudget({ hostCpus: 3, controlReserveMilliCores: 1000, memorySampler: ampleMemory });
  assert.equal(cpuBudget.config.cpuBudgetMilliCores, 2000);
  assert.equal(cpuBudget.check("heavy").ok, false);
  assert.match(cpuBudget.check("heavy").errors.join("; "), /insufficient CPU budget/);
  cpuBudget.reserve({ jobId: "cpu-a", weight: "light" });
  cpuBudget.reserve({ jobId: "cpu-b", weight: "light" });
  const snapshot = cpuBudget.capacitySnapshot();
  // Effective residual: units remain but CPU is exhausted, so a v1 consumer
  // validating claims against availableWeight alone must see 0 — never a
  // claimable weight this worker would refuse on CPU.
  assert.equal(snapshot.availableWeight, 0, "effective weight is CPU-bounded, not raw units");
  assert.equal(cpuBudget.residual().availableUnits, 2, "raw units still remain");
  assert.equal(snapshot.availableCpuMilliCores, 0, "CPU does not");
  assert.deepEqual(snapshot.fits, { light: false, standard: false, heavy: false });
  const refused = cpuBudget.check("light");
  assert.equal(refused.ok, false);
  assert.match(refused.errors.join("; "), /insufficient CPU budget: light claim needs 1000m/);
  assert.throws(() => cpuBudget.reserve({ jobId: "cpu-c", weight: "light" }), /refused claim.*insufficient CPU/);
  assert.equal(cpuBudget.residual().reservedUnits, 2, "refusal mutated nothing");

  // Partial CPU bounds the advertised weight below raw units: 1500m left
  // fits exactly one more light unit, so availableWeight is 1 (not 3).
  const partial = createLinuxBudget({ cpuBudgetMilliCores: 2500, memorySampler: ampleMemory });
  partial.reserve({ jobId: "part-a", weight: "light" });
  const partialSnap = partial.capacitySnapshot();
  assert.equal(partial.residual().availableUnits, 3);
  assert.equal(partialSnap.availableCpuMilliCores, 1500);
  assert.equal(partialSnap.availableWeight, 1, "advertised weight is min(units, CPU units)");
  assert.deepEqual(partialSnap.fits, { light: true, standard: false, heavy: false });
  assert.ok(partial.canFit("light"));
  assert.ok(!partial.canFit("standard"));
  // No reservations and no explicit CPU budget advertises the full
  // (finite) totalUnits residual.
  assert.equal(createLinuxBudget(ampleConfig).capacitySnapshot().availableWeight, 4);

  // Residual fit rides the protocol capacity shape and the node heartbeat.
  assert.deepEqual(validateCapacity(snapshot), { ok: true, errors: [] });
  const node = createNode({ id: "node-1", now, budget: cpuBudget });
  const heartbeat = node.heartbeat();
  assert.equal(heartbeat.type, "node.heartbeat");
  assert.deepEqual(validateCapacity(heartbeat.payload.capacity), { ok: true, errors: [] });
  assert.equal(heartbeat.payload.capacity.availableWeight, 0);
  assert.equal(heartbeat.payload.capacity.availableCpuMilliCores, 0);
  assert.deepEqual(heartbeat.payload.capacity.fits, { light: false, standard: false, heavy: false });
  assert.deepEqual(heartbeat.payload.runningJobIds, ["cpu-a", "cpu-b"]);
  assert.equal(node.heartbeat().ts, NOW);

  // The budget-attached heartbeat payload is a valid frozen v1 contract
  // object: a v1 consumer must not reject the advertised residual fit.
  assert.equal(heartbeat.payload.contractVersion, "1.0.0");
  assert.equal(heartbeat.payload.ts, NOW);
  assert.deepEqual(validateNodeHeartbeat(heartbeat.payload), { ok: true, errors: [] });

  // Inherited-property names refuse like any unknown weight and never
  // corrupt the ledger (no NaN units/memory, residual stays in budget).
  const inheritedBudget = createLinuxBudget(ampleConfig);
  for (const inherited of ["toString", "constructor", "__proto__"]) {
    const checked = inheritedBudget.check(inherited);
    assert.equal(checked.ok, false, inherited);
    assert.equal(checked.weight, null, inherited);
    assert.equal(checked.units, null, inherited);
    assert.match(checked.errors.join("; "), /unknown worker weight/, inherited);
    assert.throws(
      () => inheritedBudget.reserve({ jobId: `bad-${inherited}`, weight: inherited }),
      /refused claim.*unknown worker weight/,
      inherited,
    );
  }
  assert.equal(inheritedBudget.residual().reservedUnits, 0);
  assert.equal(inheritedBudget.residual().availableUnits, 4);
  assert.equal(inheritedBudget.residual().reservedMemoryBytes, 0);
  assert.equal(inheritedBudget.check("heavy").ok, true, "valid claim still fits after refusals");
});

test("failed preflight never starts a bare process; OOM frees only the affected reservation", async () => {
  const command = ["worker-binary", "--job", "job-x"];

  // Slice not loaded with the configured properties: preflight fails closed.
  const bad = fakeSystemd({
    sliceProps: { LoadState: "not-found", CPUWeight: "100", MemoryMax: "infinity" },
  });
  const badBudget = createLinuxBudget(ampleConfig);
  const badLauncher = createLinuxUnitLauncher({ budget: badBudget, runner: bad.runner });
  await assert.rejects(
    badLauncher.launch({ jobId: "job-x", weight: "light", command }),
    /isolation preflight failed.*LoadState/,
  );
  assert.ok(bad.calls.length > 0);
  assert.ok(bad.calls.every((argv) => argv[0] === "systemctl"), "only preflight ran");
  assert.ok(!bad.calls.some((argv) => argv[0] === "systemd-run"), "no unit started");
  assert.ok(!bad.calls.some((argv) => argv[0] === command[0]), "command never ran bare");
  assert.equal(badBudget.residual().reservedUnits, 0, "reservation rolled back");

  // systemd-run itself failing also rolls back, still with no bare fallback.
  const failing = fakeSystemd({ failRun: true });
  const failingBudget = createLinuxBudget(ampleConfig);
  const failingLauncher = createLinuxUnitLauncher({ budget: failingBudget, runner: failing.runner });
  await assert.rejects(
    failingLauncher.launch({ jobId: "job-x", weight: "standard", command }),
    /failed to start transient unit.*systemd-run exited 1/,
  );
  assert.ok(!failing.calls.some((argv) => argv[0] === command[0]), "command never ran bare");
  assert.equal(failingBudget.residual().reservedUnits, 0);

  // Post-start failure: systemd-run succeeds (unit is running) but capturing
  // its properties fails. The unit must be stopped before the reservation is
  // released, so no replacement claim can spend units the still-running
  // worker holds.
  const capFail = fakeSystemd({ failCapture: true });
  const capBudget = createLinuxBudget(ampleConfig);
  const capLauncher = createLinuxUnitLauncher({ budget: capBudget, runner: capFail.runner });
  await assert.rejects(
    capLauncher.launch({ jobId: "job-cap", weight: "light", command }),
    /failed to capture properties.*systemctl exited 1/,
  );
  assert.ok(capFail.calls.some((argv) => argv[0] === "systemd-run"), "unit did start");
  assert.ok(
    capFail.calls.some((argv) => argv[0] === "systemctl" && argv[2] === "stop"),
    "cleanup stopped the started unit",
  );
  assert.equal(capFail.units.size, 0, "started unit is down");
  assert.equal(capBudget.residual().reservedUnits, 0, "released only after the stop");
  assert.equal(capLauncher.hasHandle("job-cap"), false);
  assert.equal(capLauncher.getHandle("job-cap"), null);

  // Post-start failure where the cleanup stop also fails: the reservation is
  // retained (the unit still counts against the budget) with a recoverable
  // handle whose stop() frees it once a stop finally succeeds.
  const stuck = fakeSystemd({ failCapture: true, failStop: true });
  const stuckBudget = createLinuxBudget(ampleConfig);
  const stuckLauncher = createLinuxUnitLauncher({ budget: stuckBudget, runner: stuck.runner });
  const stuckError = await stuckLauncher
    .launch({ jobId: "job-stuck", weight: "standard", command })
    .then(
      () => null,
      (error) => error,
    );
  assert.ok(stuckError, "launch rejected");
  assert.match(stuckError.message, /failed to capture properties/);
  assert.match(stuckError.message, /reservation retained/);
  assert.equal(stuck.units.size, 1, "unit is still running");
  assert.equal(stuckBudget.residual().reservedUnits, 2, "reservation retained, not released");
  assert.equal(stuckBudget.get("job-stuck").units, 2, "retained CPU reservation intact");
  assert.equal(stuckLauncher.hasHandle("job-stuck"), true);
  const retained = stuckLauncher.getHandle("job-stuck");
  assert.equal(retained, stuckError.handle, "error and launcher expose the same handle");
  assert.equal(retained.unitName, "agent-deck-worker-job-stuck.service");

  stuck.flags.failStop = false;
  assert.equal(await retained.stop(), true, "retry stop succeeds");
  assert.equal(stuck.units.size, 0);
  assert.equal(stuckBudget.residual().reservedUnits, 0, "freed only after the stop");
  assert.equal(stuckLauncher.hasHandle("job-stuck"), false);

  // Indeterminate runner result on the cleanup stop ({code: null}) must
  // fail closed like a nonzero stop: the unit is still up, so the
  // reservation is retained with a recoverable handle — never released
  // while the unit holds budget. (Regression: missing/non-finite codes
  // were coerced to 0, releasing the reservation under a live unit.)
  const indeterminate = fakeSystemd({ failCapture: true, nullStopCode: true });
  const indBudget = createLinuxBudget(ampleConfig);
  const indLauncher = createLinuxUnitLauncher({ budget: indBudget, runner: indeterminate.runner });
  const indError = await indLauncher.launch({ jobId: "job-ind", weight: "light", command }).then(
    () => null,
    (error) => error,
  );
  assert.ok(indError, "launch rejected");
  assert.match(indError.message, /failed to capture properties/);
  assert.equal(indeterminate.units.size, 1, "unit still running after indeterminate stop");
  assert.equal(indBudget.residual().reservedUnits, 1, "reservation retained, not released");
  assert.equal(indLauncher.hasHandle("job-ind"), true, "recoverable handle retained");
  indeterminate.flags.nullStopCode = false;
  assert.equal(await indLauncher.getHandle("job-ind").stop(), true, "retry stop succeeds once code is determinate");
  assert.equal(indeterminate.units.size, 0);
  assert.equal(indBudget.residual().reservedUnits, 0, "freed only after a determinate successful stop");

  // Same fail-closed rule for every other indeterminate stop code shape:
  // missing (undefined) and NaN codes are invalid runner results, never a
  // successful stop, so the reservation and handle are retained until a
  // determinate stop succeeds.
  for (const badCode of [undefined, NaN]) {
    const variant = fakeSystemd({ failCapture: true, stopCode: badCode });
    const variantBudget = createLinuxBudget(ampleConfig);
    const variantLauncher = createLinuxUnitLauncher({ budget: variantBudget, runner: variant.runner });
    const variantError = await variantLauncher.launch({ jobId: "job-ind-var", weight: "light", command }).then(
      () => null,
      (error) => error,
    );
    assert.ok(variantError, `launch rejected for stop code ${String(badCode)}`);
    assert.match(variantError.message, /reservation retained/);
    assert.equal(variant.units.size, 1, "unit still running");
    assert.equal(variantBudget.residual().reservedUnits, 1, "reservation retained, not released");
    assert.equal(variantLauncher.hasHandle("job-ind-var"), true, "recoverable handle retained");
    variant.flags.stopCode = 0;
    assert.equal(await variantLauncher.getHandle("job-ind-var").stop(), true, "retry stop succeeds once code is 0");
    assert.equal(variant.units.size, 0);
    assert.equal(variantBudget.residual().reservedUnits, 0, "freed only after a determinate successful stop");
  }

  // Indeterminate code at preflight also fails closed: no unit, no bare
  // process, reservation rolled back.
  const indPreflight = fakeSystemd();
  const indPreRunner = async (argv) =>
    argv[0] === "systemctl" && argv[2] === "show" && argv[3] === WORKERS_SLICE
      ? { code: null, stdout: "", stderr: "" }
      : indPreflight.runner(argv);
  const indPreBudget = createLinuxBudget(ampleConfig);
  const indPreLauncher = createLinuxUnitLauncher({ budget: indPreBudget, runner: indPreRunner });
  await assert.rejects(
    indPreLauncher.launch({ jobId: "job-ind-pre", weight: "light", command }),
    /invalid runner result.*exit code must be a finite number/,
  );
  assert.ok(!indPreflight.calls.some((argv) => argv[0] === "systemd-run"), "no unit started");
  assert.equal(indPreBudget.residual().reservedUnits, 0, "reservation rolled back");

  // Indeterminate systemd-run outcome ({code: null}) after the unit was
  // created: the unit may be live, so the launcher must stop it before
  // releasing — never release the reservation under a potentially live unit.
  const indRun = fakeSystemd({ nullRunCode: true });
  const indRunBudget = createLinuxBudget(ampleConfig);
  const indRunLauncher = createLinuxUnitLauncher({ budget: indRunBudget, runner: indRun.runner });
  await assert.rejects(
    indRunLauncher.launch({ jobId: "job-ind-run", weight: "light", command }),
    /invalid runner result.*exit code must be a finite number/,
  );
  assert.ok(
    indRun.calls.some((argv) => argv[0] === "systemctl" && argv[2] === "stop"),
    "cleanup stopped the potentially started unit",
  );
  assert.equal(indRun.units.size, 0, "potentially started unit is down");
  assert.equal(indRunBudget.residual().reservedUnits, 0, "released only after the stop");
  assert.equal(indRunLauncher.hasHandle("job-ind-run"), false);

  // Same indeterminate start with a failing cleanup stop: reservation and
  // recoverable handle are retained until a stop succeeds.
  const indStuck = fakeSystemd({ nullRunCode: true, failStop: true });
  const indStuckBudget = createLinuxBudget(ampleConfig);
  const indStuckLauncher = createLinuxUnitLauncher({ budget: indStuckBudget, runner: indStuck.runner });
  const indStuckError = await indStuckLauncher.launch({ jobId: "job-ind-stuck", weight: "light", command }).then(
    () => null,
    (error) => error,
  );
  assert.ok(indStuckError, "launch rejected");
  assert.match(indStuckError.message, /reservation retained/);
  assert.equal(indStuck.units.size, 1, "unit still running");
  assert.equal(indStuckBudget.residual().reservedUnits, 1, "reservation retained, not released");
  assert.equal(indStuckLauncher.hasHandle("job-ind-stuck"), true, "recoverable handle retained");
  indStuck.flags.failStop = false;
  assert.equal(await indStuckLauncher.getHandle("job-ind-stuck").stop(), true, "retry stop succeeds");
  assert.equal(indStuck.units.size, 0);
  assert.equal(indStuckBudget.residual().reservedUnits, 0, "freed only after the stop");

  // Successful capture with unisolated properties (unbounded memory/swap,
  // OOM continue, wrong slice/quota) must be rejected like a capture
  // failure: stop the unit, then release — never return a live handle.
  const unisolated = fakeSystemd({
    captureProps: {
      Slice: "app.slice",
      MemoryMax: "infinity",
      MemorySwapMax: "infinity",
      OOMPolicy: "continue",
      CPUWeight: "100",
      CPUQuotaPerSecUSec: "infinity",
    },
  });
  const unisolatedBudget = createLinuxBudget(ampleConfig);
  const unisolatedLauncher = createLinuxUnitLauncher({ budget: unisolatedBudget, runner: unisolated.runner });
  await assert.rejects(
    unisolatedLauncher.launch({ jobId: "job-uniso", weight: "heavy", command }),
    /captured properties of .* do not match/,
  );
  assert.ok(
    unisolated.calls.some((argv) => argv[0] === "systemctl" && argv[2] === "stop"),
    "cleanup stopped the unisolated unit",
  );
  assert.equal(unisolated.units.size, 0, "unisolated unit is down");
  assert.equal(unisolatedBudget.residual().reservedUnits, 0, "released only after the stop");
  assert.equal(unisolatedLauncher.hasHandle("job-uniso"), false);

  // Unisolated capture whose cleanup stop is itself indeterminate: the
  // mismatch routes through the same retention path as a capture failure —
  // the unit is still up, so all four heavy units stay reserved behind a
  // recoverable handle until a determinate stop succeeds.
  const unisoStuck = fakeSystemd({
    captureProps: {
      Slice: "app.slice",
      MemoryMax: "infinity",
      MemorySwapMax: "infinity",
      OOMPolicy: "continue",
      CPUWeight: "100",
      CPUQuotaPerSecUSec: "infinity",
    },
    stopCode: null,
  });
  const unisoStuckBudget = createLinuxBudget(ampleConfig);
  const unisoStuckLauncher = createLinuxUnitLauncher({ budget: unisoStuckBudget, runner: unisoStuck.runner });
  const unisoStuckError = await unisoStuckLauncher.launch({ jobId: "job-uniso-stuck", weight: "heavy", command }).then(
    () => null,
    (error) => error,
  );
  assert.ok(unisoStuckError, "launch rejected");
  assert.match(unisoStuckError.message, /captured properties of .* do not match/);
  assert.match(unisoStuckError.message, /reservation retained/);
  assert.equal(unisoStuck.units.size, 1, "unisolated unit still running");
  assert.equal(unisoStuckBudget.residual().reservedUnits, 4, "all four units retained, not released");
  assert.equal(unisoStuckLauncher.hasHandle("job-uniso-stuck"), true, "recoverable handle retained");
  unisoStuck.flags.stopCode = 0;
  assert.equal(await unisoStuckLauncher.getHandle("job-uniso-stuck").stop(), true, "retry stop succeeds");
  assert.equal(unisoStuck.units.size, 0);
  assert.equal(unisoStuckBudget.residual().reservedUnits, 0, "freed only after the stop");

  // A captured per-job MemoryMax cap is likewise unisolated under the
  // shared-slice model: every other property matches, so only the cap
  // rejects — stop the unit, then release.
  const capped = fakeSystemd({
    captureProps: {
      Slice: "agent-deck-workers.slice",
      MemoryMax: "1G",
      MemorySwapMax: "0",
      OOMPolicy: "kill",
      CPUWeight: "10",
      CPUQuotaPerSecUSec: "4000000",
    },
  });
  const cappedBudget = createLinuxBudget(ampleConfig);
  const cappedLauncher = createLinuxUnitLauncher({ budget: cappedBudget, runner: capped.runner });
  await assert.rejects(
    cappedLauncher.launch({ jobId: "job-capped", weight: "heavy", command }),
    /captured properties of .* do not match.*MemoryMax is "1G", expected uncapped/,
  );
  assert.equal(capped.units.size, 0, "capped unit is down");
  assert.equal(cappedBudget.residual().reservedUnits, 0, "released only after the stop");

  // OOM frees only the affected reservation; siblings keep theirs.
  const good = fakeSystemd();
  const budget = createLinuxBudget(ampleConfig);
  const launcher = createLinuxUnitLauncher({ budget, runner: good.runner });
  await launcher.launch({ jobId: "job-oom", weight: "standard", command });
  await launcher.launch({ jobId: "job-keep", weight: "light", command });
  assert.equal(budget.residual().reservedUnits, 3);

  const freed = launcher.handleOom("job-oom");
  assert.equal(freed.jobId, "job-oom");
  assert.equal(freed.units, 2);
  assert.equal(freed.reason, "oom");
  assert.equal(budget.residual().reservedUnits, 1, "only the OOM job was freed");
  assert.equal(budget.get("job-keep").units, 1, "sibling reservation intact");
  assert.equal(launcher.hasHandle("job-keep"), true);
  assert.equal(launcher.hasHandle("job-oom"), false);
  assert.equal(launcher.handleOom("job-unknown"), null, "unknown OOM is a no-op");
  assert.equal(budget.residual().reservedUnits, 1);

  // The freed units fit a replacement immediately; memory stays unreserved.
  await launcher.launch({ jobId: "job-replacement", weight: "standard", command });
  assert.equal(budget.residual().reservedUnits, 3);
  assert.equal(budget.residual().reservedMemoryBytes, 0);
  assert.equal(budget.residual().availableMemoryBytes, 4 * GiB);
});
