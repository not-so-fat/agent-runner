// Shared-slice Linux worker budgets via transient systemd --user units
// under a low-CPU-weight slice.
//
// Model: jobs carry no per-job `MemoryMax` cap and no weight-based memory
// reservation — they share the workers slice, whose aggregate `MemoryMax`
// (4 GiB by default) is the ceiling that protects leaders and Deck. Named
// weights (light=1, standard=2, heavy=4 budget units; omitted weight means
// standard) still select the CPU quota/reservation: a claim is refused
// before anything starts when it does not fit the finite CPU-unit budget
// (`totalUnits`, 4 by default — the default even when no explicit
// `cpuBudgetMilliCores` is configured) or any host-configured
// `cpuBudgetMilliCores`, or when measured memory at claim time — the
// lesser of host `MemAvailable` and the remaining slice headroom — is
// below the configurable floor (`minAvailableMemoryBytes`, 2 GiB by
// default).
//
// Every worker runs as a transient unit (`systemd-run --user`) in
// `agent-deck-workers.slice` with NO `MemoryMax`, `MemorySwapMax=0` and
// `OOMPolicy=kill`. The slice itself carries the aggregate `MemoryMax`
// ceiling (and any operator-configured `MemoryHigh`, which this module
// never renders per-job) and a low `CPUWeight` (10, vs the systemd default
// 100) so workers yield CPU to control services outside the slice.
// Isolation is fail-closed:
// if preflight cannot prove the slice is loaded with the configured
// properties, or the transient unit fails to start, the reservation is
// rolled back and no bare process is ever started as a fallback.
//
// The launcher performs no I/O of its own. All process execution goes
// through an injected async `runner(argv, { onStdout, onStderr })`
// returning `{ code, stdout, stderr }`, so tests run on doubles with no
// live systemd. `createSpawnRunner` is the production runner: it spawns
// the argv (never a shell string) and, when stream callbacks are
// supplied, delivers stdout/stderr chunks incrementally as they arrive
// instead of buffering until exit.

import { spawn as defaultSpawn } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { constants as signalConstants } from "node:os";

export const WORKERS_SLICE = "agent-deck-workers.slice";
export const UNIT_MEMORY_BYTES = 1024 ** 3;
export const DEFAULT_TOTAL_UNITS = 4;
export const DEFAULT_AGGREGATE_MEMORY_BYTES = DEFAULT_TOTAL_UNITS * UNIT_MEMORY_BYTES;
export const WEIGHT_UNITS = Object.freeze({ light: 1, standard: 2, heavy: 4 });
export const DEFAULT_SLICE_CPU_WEIGHT = 10;
export const DEFAULT_CPU_WEIGHT = 100;
export const DEFAULT_CPU_MILLICORES_PER_UNIT = 1000;
export const OOM_POLICY = "kill";
export const MEMORY_SWAP_MAX = 0;
/** Default measured-memory floor (bytes): 2 GiB must remain available to admit a claim. */
export const DEFAULT_MIN_AVAILABLE_MEMORY_BYTES = 2 * UNIT_MEMORY_BYTES;
/** Weight used when a submission omits one (legacy jobs): standard CPU units. */
export const DEFAULT_WEIGHT = "standard";

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);
const isPositiveInt = (v) => Number.isInteger(v) && v >= 1;
const result = (errors) => (errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] });
const fail = (errors) => new TypeError(errors.join("; "));

/**
 * Map a weight to budget units: "light" -> 1, "standard" -> 2, "heavy" -> 4.
 * The unit counts 1, 2 and 4 are accepted as aliases. Throws TypeError for
 * anything else.
 */
export function unitsForWeight(weight) {
  if (typeof weight === "string" && Object.hasOwn(WEIGHT_UNITS, weight)) return WEIGHT_UNITS[weight];
  if (Number.isInteger(weight)) {
    for (const units of Object.values(WEIGHT_UNITS)) {
      if (units === weight) return weight;
    }
  }
  throw new TypeError(
    `unknown worker weight ${JSON.stringify(weight)}; expected light, standard, heavy or units 1, 2, 4`,
  );
}

/** Canonical { weight, units } for a weight input (numeric aliases normalize). Omitted/null weight is the legacy default: standard. */
function normalizeWeight(weight) {
  if (weight === undefined || weight === null) {
    return { weight: DEFAULT_WEIGHT, units: WEIGHT_UNITS[DEFAULT_WEIGHT] };
  }
  const units = unitsForWeight(weight);
  const name = Object.keys(WEIGHT_UNITS).find((key) => WEIGHT_UNITS[key] === units);
  return { weight: name, units };
}

/** Format a byte count the way systemd accepts it ("2G", or plain bytes). */
export function formatMemoryBytes(bytes) {
  if (!Number.isInteger(bytes) || bytes < 0) {
    throw new TypeError("bytes must be a non-negative integer");
  }
  return bytes % UNIT_MEMORY_BYTES === 0 ? `${bytes / UNIT_MEMORY_BYTES}G` : `${bytes}`;
}

/** Parse a systemd memory value ("4G", "512M", "1024", "infinity") to bytes. */
export function parseSystemdMemoryBytes(value) {
  if (typeof value !== "string") return NaN;
  const trimmed = value.trim();
  if (trimmed === "infinity") return Infinity;
  const match = /^(\d+(?:\.\d+)?)\s*([KMGT])?B?$/i.exec(trimmed);
  if (!match) return NaN;
  const power = { K: 1, M: 2, G: 3, T: 4 }[(match[2] ?? "").toUpperCase()] ?? 0;
  return Number(match[1]) * 1024 ** power;
}

/** Parse a `CPUQuotaPerSecUSec` value ("1000000", "1s", "infinity") to µs. */
function parseCpuQuotaUsec(value) {
  if (typeof value !== "string") return NaN;
  const trimmed = value.trim();
  if (trimmed === "infinity") return Infinity;
  const match = /^(\d+(?:\.\d+)?)(us|ms|s)?$/.exec(trimmed);
  if (!match) return NaN;
  const amount = Number(match[1]);
  return match[2] === "s" ? amount * 1_000_000 : match[2] === "ms" ? amount * 1_000 : amount;
}

/** Parse a `CPUQuota` percent value ("100%") to a number. */
function parseCpuQuotaPercent(value) {
  if (typeof value !== "string") return NaN;
  const match = /^(\d+(?:\.\d+)?)%$/.exec(value.trim());
  return match ? Number(match[1]) : NaN;
}

/** Parse `MemAvailable` (kB, i.e. KiB) from /proc/meminfo text to bytes, or null. */
export function parseMemInfoAvailableBytes(stdout) {
  const match = /^MemAvailable:\s*(\d+(?:\.\d+)?)\s*kB/m.exec(String(stdout ?? ""));
  if (!match) return null;
  const bytes = Number(match[1]) * 1024;
  return Number.isFinite(bytes) && bytes >= 0 ? Math.round(bytes) : null;
}

function validMemoryBytes(value) {
  return isFiniteNumber(value) && value >= 0 ? Math.round(value) : null;
}

/**
 * Normalize a measured-memory reading to
 * `{ hostAvailableBytes, sliceHeadroomBytes }` (null = unmeasured).
 * Accepts a bare byte count (host), meminfo text (host), or an object with
 * `hostAvailableBytes`/`memAvailableBytes` and
 * `sliceHeadroomBytes`/`sliceAvailableBytes` fields.
 */
function normalizeMemoryReading(raw) {
  const empty = { hostAvailableBytes: null, sliceHeadroomBytes: null };
  if (raw === null || raw === undefined) return empty;
  if (typeof raw === "number") return { ...empty, hostAvailableBytes: validMemoryBytes(raw) };
  if (typeof raw === "string") return { ...empty, hostAvailableBytes: parseMemInfoAvailableBytes(raw) };
  if (isObject(raw)) {
    return {
      hostAvailableBytes: validMemoryBytes(
        raw.hostAvailableBytes ?? raw.hostMemAvailableBytes ?? raw.memAvailableBytes ?? raw.MemAvailableBytes ?? raw.memAvailable,
      ),
      sliceHeadroomBytes: validMemoryBytes(
        raw.sliceHeadroomBytes ?? raw.sliceAvailableBytes ?? raw.sliceHeadroom,
      ),
    };
  }
  return empty;
}

/** Lesser of the measured readings present, or null when nothing measured. */
function effectiveAvailableMemoryBytes(reading) {
  const present = [reading.hostAvailableBytes, reading.sliceHeadroomBytes]
    .filter((value) => value !== null && value !== undefined);
  return present.length ? Math.min(...present) : null;
}

/** Find `memory.current` for the named slice under a cgroup-v2 root (bounded walk). */
function findSliceMemoryCurrentBytes(slice, cgroupRoot = "/sys/fs/cgroup") {
  const queue = [{ dir: cgroupRoot, depth: 0 }];
  while (queue.length > 0) {
    const { dir, depth } = queue.shift();
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return null;
    }
    for (const entry of entries) {
      if (!entry.isDirectory()) continue;
      const path = join(dir, entry.name);
      if (entry.name === slice) {
        try {
          const current = Number.parseInt(readFileSync(join(path, "memory.current"), "utf8").trim(), 10);
          return Number.isFinite(current) && current >= 0 ? current : null;
        } catch {
          return null;
        }
      }
      if (depth < 6) queue.push({ dir: path, depth: depth + 1 });
    }
  }
  return null;
}

/**
 * Production synchronous memory sampler: host `MemAvailable` from
 * /proc/meminfo and slice headroom as the aggregate ceiling minus the
 * slice's cgroup `memory.current` when that is measurable (else null —
 * unmeasured, so only the host reading gates). Tests inject their own
 * `memorySampler` returning the same shape; no live host is touched here
 * beyond those two small reads.
 */
export function createHostMemorySampler({
  meminfoPath = "/proc/meminfo",
  cgroupRoot = "/sys/fs/cgroup",
  aggregateMemoryBytes = null,
  slice = WORKERS_SLICE,
} = {}) {
  return function sampleHostMemory() {
    let hostAvailableBytes = null;
    try {
      hostAvailableBytes = parseMemInfoAvailableBytes(readFileSync(meminfoPath, "utf8"));
    } catch {
      hostAvailableBytes = null;
    }
    let sliceHeadroomBytes = null;
    if (isFiniteNumber(aggregateMemoryBytes) && aggregateMemoryBytes >= 0) {
      const current = findSliceMemoryCurrentBytes(slice, cgroupRoot);
      if (current !== null) sliceHeadroomBytes = Math.max(0, aggregateMemoryBytes - current);
    }
    return { hostAvailableBytes, sliceHeadroomBytes };
  };
}

/**
 * Errors where captured unit properties do not prove the requested worker
 * isolation: uncapped memory (no per-job MemoryMax — the slice ceiling is
 * the only cap), no swap, OOM kill, the workers slice at its low CPU
 * weight, and the per-weight CPU quota. Missing or unparsable values are
 * mismatches — unproven isolation is failed isolation. An absent
 * MemoryMax is uncapped by definition; a present one must be "infinity".
 */
function capturedPropertyErrors(captured, expected) {
  const errors = [];
  if (
    captured.MemoryMax !== undefined &&
    parseSystemdMemoryBytes(captured.MemoryMax) !== Infinity
  ) {
    errors.push(
      `MemoryMax is ${JSON.stringify(captured.MemoryMax ?? null)}, expected uncapped (infinity; the slice aggregate MemoryMax is the only memory ceiling)`,
    );
  }
  if (parseSystemdMemoryBytes(captured.MemorySwapMax) !== MEMORY_SWAP_MAX) {
    errors.push(
      `MemorySwapMax is ${JSON.stringify(captured.MemorySwapMax ?? null)}, expected ${MEMORY_SWAP_MAX}`,
    );
  }
  if (captured.OOMPolicy !== OOM_POLICY) {
    errors.push(`OOMPolicy is ${JSON.stringify(captured.OOMPolicy ?? null)}, expected ${JSON.stringify(OOM_POLICY)}`);
  }
  if (captured.Slice !== expected.Slice) {
    errors.push(`Slice is ${JSON.stringify(captured.Slice ?? null)}, expected ${JSON.stringify(expected.Slice)}`);
  }
  if (Number(captured.CPUWeight) !== expected.CPUWeight) {
    errors.push(
      `CPUWeight is ${JSON.stringify(captured.CPUWeight ?? null)}, expected ${expected.CPUWeight}`,
    );
  }
  if (captured.CPUQuotaPerSecUSec !== undefined) {
    if (parseCpuQuotaUsec(captured.CPUQuotaPerSecUSec) !== expected.cpuMilliCores * 1000) {
      errors.push(
        `CPUQuotaPerSecUSec is ${JSON.stringify(captured.CPUQuotaPerSecUSec)}, expected ${expected.cpuMilliCores * 1000} for ${expected.cpuMilliCores}m CPU`,
      );
    }
  } else if (captured.CPUQuota !== undefined) {
    if (parseCpuQuotaPercent(captured.CPUQuota) !== expected.CPUQuotaPercent) {
      errors.push(
        `CPUQuota is ${JSON.stringify(captured.CPUQuota)}, expected ${JSON.stringify(expected.CPUQuota)}`,
      );
    }
  } else {
    errors.push("CPU quota is missing, expected a captured CPUQuotaPerSecUSec or CPUQuota");
  }
  return errors;
}

/** Parse `systemctl show` output ("Key=value" lines) into a plain object. */
export function parseSystemdProperties(stdout) {
  const properties = {};
  for (const line of String(stdout ?? "").split(/\r?\n/)) {
    const eq = line.indexOf("=");
    if (eq > 0) properties[line.slice(0, eq)] = line.slice(eq + 1);
  }
  return properties;
}

const SIGNAL_NAME_BY_NUMBER = new Map(
  Object.entries(signalConstants.signals ?? {})
    .filter(([, num]) => Number.isInteger(num) && num > 0)
    .map(([name, num]) => [num, name]),
);

/**
 * The killing signal of a unit's main process from its captured
 * `ExecMainCode`/`ExecMainStatus` properties, or null when it did not
 * die by a (recognized) signal. `systemd-run --wait` propagates the
 * main process's exit status to its own numeric exit code, so a
 * signal-killed adapter arrives as a plain nonzero code with no close
 * signal on the systemd-run client; `ExecMainCode=signal` with
 * `ExecMainStatus` holding the signal number is how systemd reports
 * that death. Failed units are retained by systemd (no `--collect`
 * is passed), so the properties remain queryable after exit.
 */
export function systemdMainProcessSignal(properties) {
  if (!isObject(properties)) return null;
  if (properties.ExecMainCode !== "signal") return null;
  const status = Number(properties.ExecMainStatus);
  if (!Number.isInteger(status) || status <= 0) return null;
  return SIGNAL_NAME_BY_NUMBER.get(status) ?? null;
}

/** Transient unit name for a job: `agent-deck-worker-<jobId>.service`. */
export function unitNameForJobId(jobId) {
  if (!isNonEmptyString(jobId)) {
    throw new TypeError("jobId must be a non-empty string");
  }
  const sanitized = jobId
    .replace(/[^A-Za-z0-9_.-]+/g, "-")
    .replace(/^[-.]+|[-.]+$/g, "");
  if (sanitized.length === 0) {
    throw new TypeError(`jobId ${JSON.stringify(jobId)} cannot form a unit name`);
  }
  return `agent-deck-worker-${sanitized}.service`;
}

// -- config ------------------------------------------------------------------

/**
 * Resolve a host budget config into a frozen, fully-defaulted config.
 *
 * `cpuBudgetMilliCores` is taken from host config: an explicit value wins,
 * otherwise it is `hostCpus * 1000 - controlReserveMilliCores` (the reserve
 * is CPU kept free for control services, which the slice also yields to via
 * its low CPUWeight). With neither, there is no additional millicore cap
 * (`null`), but `totalUnits` (4 by default) remains the finite CPU-unit
 * admission budget: reservations are refused once their units would exceed
 * it, so the default ledger is bounded (and `availableUnits` never goes
 * negative) even with no host CPU config. The aggregate slice ceiling is
 * `totalUnits * unitMemoryBytes` (4 GiB by default) and is enforced by the
 * slice itself, never per-job.
 *
 * `minAvailableMemoryBytes` (alias `memoryFloorBytes`) is the measured
 * memory floor in bytes (default 2 GiB): a claim needs the lesser of host
 * MemAvailable and slice headroom at or above it. `memorySampler` is an
 * optional synchronous measured-memory provider returning
 * `{ hostAvailableBytes, sliceHeadroomBytes }`; omitted, the production
 * sampler reads /proc/meminfo and the slice cgroup at claim time.
 */
export function resolveLinuxBudgetConfig(config = {}) {
  if (!isObject(config)) throw new TypeError("linux budget config must be an object");
  const resolved = {
    totalUnits: config.totalUnits ?? DEFAULT_TOTAL_UNITS,
    unitMemoryBytes: config.unitMemoryBytes ?? UNIT_MEMORY_BYTES,
    slice: config.slice ?? WORKERS_SLICE,
    sliceCpuWeight: config.sliceCpuWeight ?? DEFAULT_SLICE_CPU_WEIGHT,
    cpuMilliCoresPerUnit:
      config.cpuMilliCoresPerUnit ?? DEFAULT_CPU_MILLICORES_PER_UNIT,
    hostCpus: config.hostCpus ?? null,
    controlReserveMilliCores: config.controlReserveMilliCores ?? 0,
    cpuBudgetMilliCores: config.cpuBudgetMilliCores ?? null,
    minAvailableMemoryBytes:
      config.minAvailableMemoryBytes ?? config.memoryFloorBytes ?? DEFAULT_MIN_AVAILABLE_MEMORY_BYTES,
    memorySampler: config.memorySampler ?? null,
  };
  if (resolved.cpuBudgetMilliCores === null && resolved.hostCpus !== null) {
    resolved.cpuBudgetMilliCores =
      resolved.hostCpus * 1000 - resolved.controlReserveMilliCores;
  }
  resolved.aggregateMemoryBytes = resolved.totalUnits * resolved.unitMemoryBytes;
  if (resolved.memorySampler === null) {
    resolved.memorySampler = createHostMemorySampler({
      aggregateMemoryBytes: resolved.aggregateMemoryBytes,
      slice: resolved.slice,
    });
  }
  const check = validateResolvedLinuxBudgetConfig(resolved);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid linux budget config: ${e}`));
  return Object.freeze(resolved);
}

function validateResolvedLinuxBudgetConfig(c) {
  const errors = [];
  if (!isPositiveInt(c.totalUnits)) errors.push("totalUnits must be a positive integer");
  if (!isPositiveInt(c.unitMemoryBytes)) {
    errors.push("unitMemoryBytes must be a positive integer");
  }
  if (!isNonEmptyString(c.slice) || !c.slice.endsWith(".slice")) {
    errors.push("slice must be a non-empty .slice unit name");
  }
  if (!Number.isInteger(c.sliceCpuWeight) || c.sliceCpuWeight < 1) {
    errors.push("sliceCpuWeight must be a positive integer");
  } else if (c.sliceCpuWeight >= DEFAULT_CPU_WEIGHT) {
    errors.push(
      `sliceCpuWeight must be below the default ${DEFAULT_CPU_WEIGHT} so workers yield CPU to control services`,
    );
  }
  if (!isFiniteNumber(c.cpuMilliCoresPerUnit) || c.cpuMilliCoresPerUnit <= 0) {
    errors.push("cpuMilliCoresPerUnit must be a positive finite number");
  }
  if (c.hostCpus !== null && (!isFiniteNumber(c.hostCpus) || c.hostCpus <= 0)) {
    errors.push("hostCpus must be a positive finite number when present");
  }
  if (!isFiniteNumber(c.controlReserveMilliCores) || c.controlReserveMilliCores < 0) {
    errors.push("controlReserveMilliCores must be a non-negative finite number");
  }
  if (c.cpuBudgetMilliCores !== null && (!isFiniteNumber(c.cpuBudgetMilliCores) || c.cpuBudgetMilliCores <= 0)) {
    errors.push(
      "cpuBudgetMilliCores must be a positive finite number when present (hostCpus minus controlReserveMilliCores must leave a positive budget)",
    );
  }
  if (!Number.isInteger(c.minAvailableMemoryBytes) || c.minAvailableMemoryBytes < 0) {
    errors.push("minAvailableMemoryBytes must be a non-negative integer number of bytes");
  }
  if (c.memorySampler !== null && typeof c.memorySampler !== "function") {
    errors.push("memorySampler must be a synchronous function when present");
  }
  return result(errors);
}

/** Validate a raw host budget config without constructing a budget. */
export function validateLinuxBudgetConfig(config = {}) {
  if (!isObject(config)) return result(["linux budget config must be an object"]);
  try {
    resolveLinuxBudgetConfig(config);
    return result([]);
  } catch (error) {
    return result([error.message]);
  }
}

function configOf(budgetOrConfig) {
  const candidate = budgetOrConfig?.config ?? budgetOrConfig ?? {};
  return candidate.aggregateMemoryBytes !== undefined && candidate.totalUnits !== undefined
    ? candidate
    : resolveLinuxBudgetConfig(candidate);
}

/**
 * Properties of the workers slice: aggregate `MemoryMax` ceiling (4 GiB by
 * default), no swap, OOM kills the affected unit, and a low `CPUWeight` so
 * the slice yields CPU to control services at the default weight.
 */
export function sliceUnitProperties(budgetOrConfig = {}) {
  const c = configOf(budgetOrConfig);
  return Object.freeze({
    Name: c.slice,
    Slice: c.slice,
    MemoryMax: formatMemoryBytes(c.aggregateMemoryBytes),
    MemoryMaxBytes: c.aggregateMemoryBytes,
    MemorySwapMax: MEMORY_SWAP_MAX,
    OOMPolicy: OOM_POLICY,
    CPUWeight: c.sliceCpuWeight,
  });
}

/**
 * Properties for one transient worker unit: NO `MemoryMax` (jobs share the
 * slice aggregate ceiling; an omitted weight is standard), swap disabled,
 * OOM kills only this unit, and `CPUQuota` caps the unit at its reserved
 * CPU share. Weight selects CPU units only — never a memory cap.
 */
export function workerUnitProperties({ budget, config, jobId, weight } = {}) {
  const c = configOf(budget ?? config ?? {});
  const { weight: name, units } = normalizeWeight(weight);
  const cpuMilliCores = units * c.cpuMilliCoresPerUnit;
  const cpuQuotaPercent = cpuMilliCores / 10;
  return Object.freeze({
    Unit: unitNameForJobId(jobId),
    Slice: c.slice,
    Weight: name,
    Units: units,
    MemorySwapMax: MEMORY_SWAP_MAX,
    OOMPolicy: OOM_POLICY,
    CPUQuota: `${cpuQuotaPercent}%`,
    CPUQuotaPercent: cpuQuotaPercent,
    cpuMilliCores,
    CPUWeight: c.sliceCpuWeight,
  });
}

/**
 * Build the `systemd-run --user` argv for a transient worker unit. The
 * command is an argv array (never a shell string) and there is no mode that
 * runs it bare.
 */
export function systemdRunArgv({ unitName, properties, command, wait = false, pipe = false, env = null, workingDirectory = null } = {}) {
  if (!isNonEmptyString(unitName)) throw new TypeError("unitName must be a non-empty string");
  if (
    !Array.isArray(command) ||
    command.length === 0 ||
    command.some((part) => !isNonEmptyString(part))
  ) {
    throw new TypeError("command must be a non-empty array of non-empty strings");
  }
  if (!isObject(properties)) throw new TypeError("properties must be an object");
  const argv = ["systemd-run", "--user", `--unit=${unitName}`];
  // Contained-execution mode (used by the pull worker): `--wait --pipe`
  // keeps systemd-run attached until the unit exits and pipes its
  // stdout/stderr back to the runner, so events, result collection and
  // cancellation all apply to the process inside the unit — the one and
  // only launch. `env`/`workingDirectory` become the unit's environment
  // and WorkingDirectory instead of the caller's process state.
  if (wait) argv.push("--wait");
  if (pipe) argv.push("--pipe");
  if (env !== null && env !== undefined) {
    if (!isObject(env)) throw new TypeError("env must be an object of string values");
    for (const [key, value] of Object.entries(env)) {
      if (!isNonEmptyString(key) || typeof value !== "string") {
        throw new TypeError("env must map non-empty names to string values");
      }
      argv.push(`--setenv=${key}=${value}`);
    }
  }
  if (workingDirectory !== null && workingDirectory !== undefined) {
    if (!isNonEmptyString(workingDirectory)) throw new TypeError("workingDirectory must be a non-empty string");
    argv.push("-p", `WorkingDirectory=${workingDirectory}`);
  }
  if (isNonEmptyString(properties.Slice)) argv.push(`--slice=${properties.Slice}`);
  for (const key of ["MemoryMax", "MemorySwapMax", "OOMPolicy", "CPUQuota", "CPUWeight"]) {
    if (properties[key] !== undefined) argv.push("-p", `${key}=${properties[key]}`);
  }
  argv.push("--", ...command);
  return argv;
}

// -- budget ledger -----------------------------------------------------------

/**
 * Reservation ledger for one host. Reservations track CPU units only
 * (weight × `cpuMilliCoresPerUnit`) — memory is never reserved per job.
 * A claim is refused, without mutating state, when it exceeds the finite
 * `totalUnits` CPU-unit budget, any host-configured `cpuBudgetMilliCores`,
 * or when measured memory at claim time (the lesser of host MemAvailable
 * and remaining slice headroom) is below `minAvailableMemoryBytes`.
 * `residual()` and `capacitySnapshot()`
 * advertise the remaining fit (the latter in the protocol capacity
 * shape, so enrol/heartbeat can carry it directly).
 */
export class LinuxBudget {
  #reservations = new Map();
  #seq = 0;

  constructor(config = {}) {
    this.config = resolveLinuxBudgetConfig(config);
  }

  /** Measured memory reading now (per-call override wins over the sampler). */
  #memoryReading(override) {
    let raw = override;
    if (raw === undefined) {
      try {
        raw = this.config.memorySampler?.();
      } catch {
        raw = null;
      }
    }
    return normalizeMemoryReading(raw);
  }

  #residualFor(reading) {
    let reservedUnits = 0;
    let reservedCpuMilliCores = 0;
    for (const r of this.#reservations.values()) {
      reservedUnits += r.units;
      reservedCpuMilliCores += r.cpuMilliCores;
    }
    return Object.freeze({
      totalUnits: this.config.totalUnits,
      reservedUnits,
      availableUnits: this.config.totalUnits - reservedUnits,
      totalMemoryBytes: this.config.aggregateMemoryBytes,
      // No weight-based memory reservation: jobs share the slice ceiling.
      reservedMemoryBytes: 0,
      availableMemoryBytes: effectiveAvailableMemoryBytes(reading),
      hostAvailableMemoryBytes: reading.hostAvailableBytes,
      sliceHeadroomBytes: reading.sliceHeadroomBytes,
      minAvailableMemoryBytes: this.config.minAvailableMemoryBytes,
      cpuBudgetMilliCores: this.config.cpuBudgetMilliCores,
      reservedCpuMilliCores,
      availableCpuMilliCores:
        this.config.cpuBudgetMilliCores === null
          ? null
          : this.config.cpuBudgetMilliCores - reservedCpuMilliCores,
      reservations: Object.freeze([...this.#reservations.values()]),
    });
  }

  #evaluate(weight, reading) {
    const residual = this.#residualFor(reading);
    const empty = {
      units: null,
      memoryBytes: null,
      cpuMilliCores: null,
      availableUnits: residual.availableUnits,
      availableMemoryBytes: residual.availableMemoryBytes,
      hostAvailableMemoryBytes: reading.hostAvailableBytes,
      sliceHeadroomBytes: reading.sliceHeadroomBytes,
      minAvailableMemoryBytes: this.config.minAvailableMemoryBytes,
      availableCpuMilliCores: residual.availableCpuMilliCores,
    };
    let normalized;
    try {
      normalized = normalizeWeight(weight);
    } catch (error) {
      return Object.freeze({ ok: false, errors: [error.message], weight: null, ...empty });
    }
    const { weight: name, units } = normalized;
    const cpuMilliCores = units * this.config.cpuMilliCoresPerUnit;
    const errors = [];
    const floor = this.config.minAvailableMemoryBytes;
    const effective = effectiveAvailableMemoryBytes(reading);
    if (effective === null) {
      errors.push(
        `insufficient memory: no measured memory at claim time (host MemAvailable and slice headroom both unmeasured; need at least ${floor} bytes available)`,
      );
    } else if (effective < floor) {
      const below = [];
      if (reading.hostAvailableBytes !== null && reading.hostAvailableBytes < floor) {
        below.push(`host MemAvailable ${reading.hostAvailableBytes} bytes`);
      }
      if (reading.sliceHeadroomBytes !== null && reading.sliceHeadroomBytes < floor) {
        below.push(`slice headroom ${reading.sliceHeadroomBytes} bytes`);
      }
      errors.push(
        `insufficient memory: ${below.join(", ")} below the ${floor}-byte floor (lesser measured reading ${effective} bytes; need at least ${floor} bytes available)`,
      );
    }
    // Finite CPU-unit budget: totalUnits bounds claims even when no
    // explicit cpuBudgetMilliCores is configured (the production default),
    // so the default ledger can never overcommit (e.g. three heavies
    // against totalUnits=4) or drive availableUnits negative. This is a
    // CPU gate only — units carry no memory reservation.
    if (units > residual.availableUnits) {
      errors.push(
        `insufficient units: ${name} claim needs ${units} unit(s), only ${residual.availableUnits} remain (reserved ${residual.reservedUnits} of ${residual.totalUnits})`,
      );
    }
    if (
      residual.availableCpuMilliCores !== null &&
      cpuMilliCores > residual.availableCpuMilliCores
    ) {
      errors.push(
        `insufficient CPU budget: ${name} claim needs ${cpuMilliCores}m CPU, only ${residual.availableCpuMilliCores}m remains of the ${residual.cpuBudgetMilliCores}m host-configured budget`,
      );
    }
    return Object.freeze({
      ok: errors.length === 0,
      errors: Object.freeze(errors),
      weight: name,
      units,
      memoryBytes: null,
      cpuMilliCores,
      availableUnits: residual.availableUnits,
      availableMemoryBytes: residual.availableMemoryBytes,
      hostAvailableMemoryBytes: reading.hostAvailableBytes,
      sliceHeadroomBytes: reading.sliceHeadroomBytes,
      minAvailableMemoryBytes: floor,
      availableCpuMilliCores: residual.availableCpuMilliCores,
    });
  }

  /**
   * Check a weight against the CPU budget and measured memory floor
   * without reserving. An optional per-call reading —
   * `check(weight, { memory })` (or a bare reading object) — overrides
   * the configured sampler for this call; otherwise memory is measured
   * at claim time through the sampler.
   */
  check(weight, options = {}) {
    const override =
      isObject(options) && "memory" in options
        ? options.memory
        : isObject(options) &&
            ("hostAvailableBytes" in options ||
              "sliceHeadroomBytes" in options ||
              "memAvailableBytes" in options ||
              "sliceAvailableBytes" in options)
          ? options
          : undefined;
    return this.#evaluate(weight, this.#memoryReading(override));
  }

  /** Whether `weight` fits the CPU budget and measured memory floor now. */
  canFit(weight, options) {
    return this.check(weight, options).ok;
  }

  /**
   * Reserve CPU units for `weight`/`jobId` (no memory reservation).
   * Throws TypeError — refusing the claim — when the job already holds a
   * reservation or the claim does not fit the CPU budget / measured
   * memory floor. A refused claim never mutates the ledger. An optional
   * per-call `memory` reading overrides the sampler (see `check`).
   */
  reserve({ jobId, weight, memory } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (this.#reservations.has(jobId)) {
      throw new TypeError(`refused claim: job ${jobId} already holds a reservation`);
    }
    const fitting = memory === undefined ? this.check(weight) : this.check(weight, { memory });
    if (!fitting.ok) {
      const error = new TypeError(
        `refused claim for job ${jobId} (${fitting.weight ?? JSON.stringify(weight)}): ${fitting.errors.join("; ")}`,
      );
      // A refusal solely for the measured-memory floor is a wait, not a
      // failure: tag it so callers (the worker) can requeue the job
      // instead of failing it. The message is unchanged.
      if (fitting.errors.length > 0 && fitting.errors.every((e) => e.startsWith("insufficient memory:"))) {
        error.code = "insufficient_memory";
      }
      throw error;
    }
    this.#seq += 1;
    const reservation = Object.freeze({
      jobId,
      weight: fitting.weight,
      units: fitting.units,
      memoryBytes: null,
      cpuMilliCores: fitting.cpuMilliCores,
      availableMemoryBytes: fitting.availableMemoryBytes,
      unitName: unitNameForJobId(jobId),
      seq: this.#seq,
    });
    this.#reservations.set(jobId, reservation);
    return reservation;
  }

  /** Free a reservation (normal completion/stop). Returns it, or null. */
  release(jobId) {
    return this.#remove(jobId, "released");
  }

  /**
   * Free only the OOM-affected job's reservation. Sibling reservations are
   * untouched, so the freed units can be re-claimed immediately. Returns the
   * freed reservation (with `reason: "oom"`), or null for an unknown job.
   */
  freeForOom(jobId) {
    return this.#remove(jobId, "oom");
  }

  #remove(jobId, reason) {
    const reservation = this.#reservations.get(jobId);
    if (!reservation) return null;
    this.#reservations.delete(jobId);
    return Object.freeze({ ...reservation, reason });
  }

  has(jobId) {
    return this.#reservations.has(jobId);
  }

  get(jobId) {
    return this.#reservations.get(jobId) ?? null;
  }

  runningJobIds() {
    return [...this.#reservations.keys()];
  }

  /**
   * Residual fit snapshot: CPU totals/reserved/available, the aggregate
   * slice ceiling, and measured memory now (host MemAvailable, slice
   * headroom, and their lesser as `availableMemoryBytes`). Memory is
   * never reserved, so `reservedMemoryBytes` is always 0.
   */
  residual() {
    return this.#residualFor(this.#memoryReading());
  }

  /**
   * Protocol capacity plus residual fit: `totalWeight`/`availableWeight`
   * satisfy validateCapacity, and `fits` says which named weights could be
   * claimed right now (CPU- and measured-memory-aware). `availableWeight`
   * is the effective residual weight — 0 while measured memory is below
   * the floor, otherwise bounded by both remaining CPU units
   * (`availableUnits`) and any configured millicore budget (clamped to
   * `totalWeight` for the frozen v1 shape) — so a consumer validating
   * claims against `availableWeight` alone never accepts a claim this
   * worker would refuse on memory or CPU.
   */
  capacitySnapshot() {
    const reading = this.#memoryReading();
    const residual = this.#residualFor(reading);
    const effective = effectiveAvailableMemoryBytes(reading);
    const memoryOk = effective !== null && effective >= this.config.minAvailableMemoryBytes;
    const byCpu =
      residual.availableCpuMilliCores === null
        ? residual.availableUnits
        : Math.floor(residual.availableCpuMilliCores / this.config.cpuMilliCoresPerUnit);
    const effectiveAvailableWeight = memoryOk
      ? Math.max(0, Math.min(residual.availableUnits, byCpu))
      : 0;
    return Object.freeze({
      totalWeight: residual.totalUnits,
      availableWeight: effectiveAvailableWeight,
      totalMemoryBytes: residual.totalMemoryBytes,
      availableMemoryBytes: residual.availableMemoryBytes,
      hostAvailableMemoryBytes: residual.hostAvailableMemoryBytes,
      sliceHeadroomBytes: residual.sliceHeadroomBytes,
      minAvailableMemoryBytes: residual.minAvailableMemoryBytes,
      cpuBudgetMilliCores: residual.cpuBudgetMilliCores,
      availableCpuMilliCores: residual.availableCpuMilliCores,
      fits: Object.freeze({
        light: this.#evaluate("light", reading).ok,
        standard: this.#evaluate("standard", reading).ok,
        heavy: this.#evaluate("heavy", reading).ok,
      }),
    });
  }
}

export function createLinuxBudget(config) {
  return new LinuxBudget(config);
}

// -- transient unit launcher -------------------------------------------------

async function runOnce(runner, argv, callbacks) {
  const outcome = await runner([...argv], callbacks);
  if (!isObject(outcome)) {
    throw new TypeError("runner must return an object like { code, stdout, stderr }");
  }
  if (!Number.isFinite(outcome.code)) {
    throw new TypeError(
      `invalid runner result for ${JSON.stringify(argv)}: exit code must be a finite number, got ${JSON.stringify(outcome.code ?? null)}`,
    );
  }
  return {
    code: outcome.code,
    stdout: String(outcome.stdout ?? ""),
    stderr: String(outcome.stderr ?? ""),
    ...(typeof outcome.signal === "string" && outcome.signal
      ? { signal: outcome.signal }
      : typeof outcome.closeSignal === "string" && outcome.closeSignal
        ? { signal: outcome.closeSignal }
        : {}),
  };
}

/**
 * Production runner for the launcher: spawn the argv (never a shell
 * string) and resolve with `{ code, stdout, stderr }` when the child
 * closes, like the doubles in tests. With `onStdout`/`onStderr`
 * callbacks, each chunk is delivered incrementally as it arrives — a
 * long contained run streams its events while it runs instead of
 * buffering until `systemd-run --wait` exits (and there is no fixed
 * output-buffer ceiling to overflow) — and that stream is not retained
 * in the settled result. Without a callback for a stream, its output
 * is accumulated into the result as before. A spawn failure (missing
 * binary, …) resolves as a nonzero code with the error text, so
 * preflight fails closed rather than throwing past the launcher's
 * fail-closed handling. The `spawn` option is the injectable seam
 * (tests can substitute a double spawner); it defaults to the real
 * child-process spawn.
 */
export function createSpawnRunner({ spawn = defaultSpawn } = {}) {
  if (typeof spawn !== "function") {
    throw new TypeError("createSpawnRunner requires a spawn function");
  }
  return function spawnRunner(argv, callbacks = {}) {
    const { onStdout = null, onStderr = null } = callbacks ?? {};
    return new Promise((resolvePromise) => {
      let child;
      try {
        child = spawn(argv[0], argv.slice(1), { stdio: ["ignore", "pipe", "pipe"] });
      } catch (error) {
        resolvePromise({ code: 1, stdout: "", stderr: String(error?.message ?? error) });
        return;
      }
      let stdout = "";
      let stderr = "";
      let settled = false;
      const settle = (value) => {
        if (settled) return;
        settled = true;
        resolvePromise(value);
      };
      child.stdout?.on("data", (chunk) => {
        const text = String(chunk);
        if (typeof onStdout === "function") onStdout(text);
        else stdout += text;
      });
      child.stderr?.on("data", (chunk) => {
        const text = String(chunk);
        if (typeof onStderr === "function") onStderr(text);
        else stderr += text;
      });
      child.on("error", (error) => {
        const text = String(error?.message ?? error);
        if (typeof onStderr === "function") onStderr(text);
        else stderr += text;
        settle({
          code: Number.isInteger(error?.code) ? error.code : 1,
          stdout,
          stderr: typeof onStderr === "function" ? "" : stderr,
        });
      });
      child.on("close", (code, closeSignal) => {
        settle({
          code: Number.isInteger(code) ? code : 1,
          stdout,
          stderr,
          ...(typeof closeSignal === "string" && closeSignal ? { signal: closeSignal } : {}),
        });
      });
    });
  };
}

/**
 * Launches worker jobs as transient systemd --user units through an injected
 * runner. Launch order is fail-closed:
 *
 *   1. reserve against the budget (a refused claim starts nothing),
 *   2. preflight `systemctl --user show <slice>` and require the slice to be
 *      loaded with the configured low CPUWeight and aggregate MemoryMax,
 *   3. `systemd-run` the command in the slice, then capture the unit's
 *      properties with `systemctl show`.
 *
 * A pre-start failure (refused claim, failed preflight, failed
 * `systemd-run`) releases the reservation and throws. A post-start failure
 * (the unit started — or an indeterminate `systemd-run` outcome means it
 * may have — but capturing its properties failed, or the captured
 * properties do not match the requested isolation) first stops the
 * unit and only then releases the reservation; if the stop also fails, the
 * reservation is retained together with a recoverable handle (see
 * `getHandle`) so the unit keeps accounting against the budget until a
 * later `stop()` succeeds. There is deliberately no bare-process fallback:
 * the command is only ever invoked as the payload of `systemd-run`.
 */
export class LinuxUnitLauncher {
  #budget;
  #runner;
  #handles = new Map();
  // Jobs launched with `wait: true` whose unit has already exited: their
  // `stop()` only frees the reservation, no `systemctl stop` is due.
  #finished = new Set();

  constructor({ budget, runner } = {}) {
    if (!(budget instanceof LinuxBudget)) {
      throw new TypeError("launcher requires a LinuxBudget from createLinuxBudget");
    }
    if (typeof runner !== "function") {
      throw new TypeError("launcher requires an async runner(argv) function");
    }
    this.#budget = budget;
    this.#runner = runner;
  }

  get budget() {
    return this.#budget;
  }

  hasHandle(jobId) {
    return this.#handles.has(jobId);
  }

  /**
   * The live handle for `jobId`, or null. After a post-start launch failure
   * whose cleanup stop also failed, this returns the retained recoverable
   * handle: its `stop()` retries stopping the unit and frees the
   * reservation only once the stop succeeds.
   */
  getHandle(jobId) {
    return this.#handles.get(jobId) ?? null;
  }

  /** Prove the slice is loaded with the configured ceiling and CPU weight. */
  async preflight() {
    const { slice, sliceCpuWeight, aggregateMemoryBytes } = this.#budget.config;
    const argv = [
      "systemctl",
      "--user",
      "show",
      slice,
      "--property=LoadState,CPUWeight,MemoryMax",
    ];
    const outcome = await runOnce(this.#runner, argv);
    const properties = parseSystemdProperties(outcome.stdout);
    const errors = [];
    if (outcome.code !== 0) {
      errors.push(
        `systemctl show ${slice} exited ${outcome.code}${outcome.stderr ? `: ${outcome.stderr.trim()}` : ""}`,
      );
    }
    if (properties.LoadState !== "loaded") {
      errors.push(`slice ${slice} LoadState is ${JSON.stringify(properties.LoadState ?? null)}, expected "loaded"`);
    }
    if (Number(properties.CPUWeight) !== sliceCpuWeight) {
      errors.push(
        `slice CPUWeight is ${JSON.stringify(properties.CPUWeight ?? null)}, expected ${sliceCpuWeight} (workers must yield CPU to control services)`,
      );
    }
    if (parseSystemdMemoryBytes(properties.MemoryMax) !== aggregateMemoryBytes) {
      errors.push(
        `slice MemoryMax is ${JSON.stringify(properties.MemoryMax ?? null)}, expected ${formatMemoryBytes(aggregateMemoryBytes)} aggregate ceiling`,
      );
    }
    if (errors.length > 0) {
      throw new TypeError(`isolation preflight failed: ${errors.join("; ")}`);
    }
    return Object.freeze(properties);
  }

  /**
   * Reserve, preflight and start `command` as a transient unit for `jobId`.
   * Resolves to a frozen handle carrying the captured unit properties; the
   * handle's `stop()` stops the unit and frees its reservation.
   *
   * With `wait: true` the launch is the contained execution itself:
   * `systemd-run --wait --pipe` (with `env`/`workingDirectory` applied to
   * the unit) runs `command` to completion inside the unit, and the
   * handle's `done` promise resolves with `{ exitCode, stdout, stderr }`
   * once the unit has exited. The runner's exit code is then the
   * command's own exit code, not a start failure. Property capture is
   * skipped (the transient unit is already gone by then); `stop()` on an
   * already-finished unit just frees the reservation, while `stop()`
   * during the run stops the unit and `done` settles as it exits.
   * `cwd` is accepted as an alias for `workingDirectory` (the adapter
   * plan's spawn cwd) so a contained launch can never silently drop the
   * working directory by naming it differently; `workingDirectory`
   * wins when both are given. Optional `onStdout`/`onStderr` callbacks
   * are forwarded to the runner, so a streaming runner delivers the
   * unit's output incrementally during the run instead of only in the
   * settled `done` result.
   */
  async launch({ jobId, weight, command, wait = false, env = null, workingDirectory = null, cwd = null, onStdout = null, onStderr = null } = {}) {
    const properties = workerUnitProperties({ budget: this.#budget, jobId, weight });
    const argv = systemdRunArgv({
      unitName: properties.Unit, properties, command,
      wait: Boolean(wait), pipe: Boolean(wait), env,
      workingDirectory: workingDirectory ?? cwd,
    });
    const reservation = this.#budget.reserve({ jobId, weight });
    // True only once `systemd-run` has succeeded and the unit is running.
    // From that point the reservation must not be released while the unit
    // is still up: a replacement claim could then spend the same units and
    // CPU a second time.
    let started = false;
    let sliceProperties = null;
    try {
      sliceProperties = await this.preflight();
      if (wait) {
        // Contained execution: start `systemd-run --wait --pipe` and hand
        // back the handle immediately, with `done` settling when the unit
        // exits. The caller can therefore `stop()` the unit mid-run (the
        // cancel path) while still awaiting `done` to settlement — the
        // same stop-then-release discipline as the detached path. An
        // indeterminate runner outcome may still have created the unit:
        // stop it first, and only release once it is down (else retain
        // the handle and reject `done` with it attached).
        let handle;
        // `systemd-run --wait` reports the unit main process's status
        // as its own NUMERIC exit code; its close signal (if any)
        // describes the systemd-run client, not the adapter inside
        // the unit. So when the contained run exits nonzero without
        // a runner signal, recover the adapter's killing signal from
        // the transient unit's ExecMainCode/ExecMainStatus instead.
        const done = runOnce(this.#runner, argv, { onStdout, onStderr }).then(
          async (outcome) => {
            let signal = outcome.signal ?? null;
            if (!signal && outcome.code !== 0) {
              signal = await this.#mainProcessSignal(properties.Unit);
            }
            if (this.#handles.has(jobId)) this.#finished.add(jobId);
            return Object.freeze({
              exitCode: outcome.code, stdout: outcome.stdout, stderr: outcome.stderr,
              ...(signal ? { signal } : {}),
            });
          },
          async (error) => {
            const stopFailure = await this.#tryStopUnit(properties.Unit);
            if (stopFailure === null) {
              if (this.#handles.has(jobId)) {
                this.#handles.delete(jobId);
                this.#finished.delete(jobId);
              }
              this.#budget.release(jobId);
              throw error;
            }
            const retained = new TypeError(
              `${error.message}; additionally failed to stop ${properties.Unit} (${stopFailure}); reservation retained and recoverable via getHandle(${JSON.stringify(jobId)}).stop()`,
              { cause: error },
            );
            retained.handle = handle;
            throw retained;
          },
        );
        done.catch(() => {}); // awaited by the caller; avoid unhandled rejection if never awaited
        handle = Object.freeze({
          jobId,
          unitName: properties.Unit,
          weight: properties.Weight,
          units: properties.Units,
          memoryBytes: null,
          cpuMilliCores: properties.cpuMilliCores,
          reservation,
          properties,
          sliceProperties,
          done,
          wait: () => done,
          stop: () => this.#stop(jobId),
        });
        this.#handles.set(jobId, handle);
        return handle;
      }
      let outcome;
      try {
        outcome = await runOnce(this.#runner, argv);
      } catch (error) {
        // An indeterminate systemd-run outcome (no finite exit code, or a
        // throwing runner) may still have created the unit. Treat it as
        // potentially started so the cleanup below stops it — or retains
        // the reservation — instead of releasing under a live unit.
        started = true;
        throw error;
      }
      if (outcome.code !== 0) {
        throw new TypeError(
          `failed to start transient unit ${properties.Unit}: systemd-run exited ${outcome.code}${outcome.stderr ? `: ${outcome.stderr.trim()}` : ""}`,
        );
      }
      started = true;
      const captured = await this.#captureUnit(properties);
      const handle = Object.freeze({
        jobId,
        unitName: properties.Unit,
        weight: properties.Weight,
        units: properties.Units,
        memoryBytes: null,
        cpuMilliCores: properties.cpuMilliCores,
        reservation,
        properties: captured,
        sliceProperties,
        stop: () => this.#stop(jobId),
      });
      this.#handles.set(jobId, handle);
      return handle;
    } catch (error) {
      if (!started) {
        // Nothing is running: roll back only this claim. Never retry bare.
        this.#budget.release(jobId);
        throw error;
      }
      // Post-start failure: the unit is running but the launch did not
      // complete. Stop the unit first; release only once it is down.
      const stopFailure = await this.#tryStopUnit(properties.Unit);
      if (stopFailure === null) {
        this.#budget.release(jobId);
        throw error;
      }
      // The unit is still up, so its reservation stays on the books. Retain
      // a recoverable handle whose stop() retries the stop and frees the
      // reservation only on success. The thrown error carries the handle.
      const handle = Object.freeze({
        jobId,
        unitName: properties.Unit,
        weight: properties.Weight,
        units: properties.Units,
        memoryBytes: null,
        cpuMilliCores: properties.cpuMilliCores,
        reservation,
        properties: Object.freeze({ ...properties }),
        sliceProperties,
        stop: () => this.#stop(jobId),
      });
      this.#handles.set(jobId, handle);
      const retained = new TypeError(
        `${error.message}; additionally failed to stop ${properties.Unit} (${stopFailure}); reservation retained and recoverable via getHandle(${JSON.stringify(jobId)}).stop()`,
        { cause: error },
      );
      retained.handle = handle;
      throw retained;
    }
  }

  /**
   * Free only the OOM-affected job's reservation and drop its handle.
   * Sibling units and reservations are untouched. Returns the freed
   * reservation, or null when the job holds none.
   */
  handleOom(jobId) {
    const freed = this.#budget.freeForOom(jobId);
    if (freed) {
      this.#handles.delete(jobId);
      this.#finished.delete(jobId);
    }
    return freed;
  }

  /**
   * Best-effort recovery of the contained main process's killing
   * signal from the exited transient unit's ExecMainCode/
   * ExecMainStatus (see systemdMainProcessSignal). Any failure —
   * throwing runner, nonzero systemctl, unparsable properties, a
   * unit systemd already unloaded — resolves to null and the
   * runner's numeric outcome stands unchanged.
   */
  async #mainProcessSignal(unitName) {
    try {
      const outcome = await runOnce(this.#runner, [
        "systemctl",
        "--user",
        "show",
        unitName,
        "--property=ExecMainCode,ExecMainStatus",
      ]);
      if (outcome.code !== 0) return null;
      return systemdMainProcessSignal(parseSystemdProperties(outcome.stdout));
    } catch {
      return null;
    }
  }

  /**
   * Best-effort stop used to clean up a started unit whose launch then
   * failed. Returns null when the unit stopped, otherwise a failure
   * description (nonzero exit or a throwing runner).
   */
  async #tryStopUnit(unitName) {
    try {
      const outcome = await runOnce(this.#runner, [
        "systemctl",
        "--user",
        "stop",
        unitName,
      ]);
      if (outcome.code === 0) return null;
      return `systemctl stop exited ${outcome.code}${outcome.stderr ? `: ${outcome.stderr.trim()}` : ""}`;
    } catch (stopError) {
      return `systemctl stop threw: ${stopError?.message ?? String(stopError)}`;
    }
  }

  async #captureUnit(expected) {
    const unitName = expected.Unit;
    const argv = [
      "systemctl",
      "--user",
      "show",
      unitName,
      "--property=MemoryMax,MemorySwapMax,OOMPolicy,CPUWeight,CPUQuotaPerSecUSec,Slice",
    ];
    const outcome = await runOnce(this.#runner, argv);
    if (outcome.code !== 0) {
      throw new TypeError(
        `failed to capture properties of ${unitName}: systemctl exited ${outcome.code}${outcome.stderr ? `: ${outcome.stderr.trim()}` : ""}`,
      );
    }
    const captured = parseSystemdProperties(outcome.stdout);
    const errors = capturedPropertyErrors(captured, expected);
    if (errors.length > 0) {
      throw new TypeError(
        `captured properties of ${unitName} do not match the requested worker properties: ${errors.join("; ")}`,
      );
    }
    return Object.freeze(captured);
  }

  async #stop(jobId) {
    const handle = this.#handles.get(jobId);
    if (!handle) return false;
    if (this.#finished.has(jobId)) {
      // Wait-mode unit already exited: no `systemctl stop` is due (the
      // transient unit is gone), just free the reservation. Idempotent.
      this.#handles.delete(jobId);
      this.#finished.delete(jobId);
      this.#budget.release(jobId);
      return true;
    }
    const outcome = await runOnce(this.#runner, [
      "systemctl",
      "--user",
      "stop",
      handle.unitName,
    ]);
    if (outcome.code !== 0) {
      throw new TypeError(
        `failed to stop ${handle.unitName}: systemctl exited ${outcome.code}${outcome.stderr ? `: ${outcome.stderr.trim()}` : ""} (reservation kept)`,
      );
    }
    this.#handles.delete(jobId);
    this.#budget.release(jobId);
    return true;
  }
}

export function createLinuxUnitLauncher(options) {
  return new LinuxUnitLauncher(options);
}
