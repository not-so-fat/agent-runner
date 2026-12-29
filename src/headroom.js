// Fleet headroom contract `runner.fleet.headroom.v1` (NOT-1728).
//
// Every 15s a node reports one headroom sample with its heartbeat: the
// 1-minute load average, the logical CPU count, available memory, swap
// used, the running job ids/count and the account/client attribution
// for the logins it can serve. The dispatcher persists the sample and
// Runner alone admits work against it: a fresh sample is checked
// before a claim and again locally before launch, and a node is
// refused (the job stays queued, no attempt is burned) when available
// memory is below the configured minimum, load per core is above the
// configured maximum, or swap used is above the configured maximum.
// Equality with a boundary admits. Placement among eligible nodes
// prefers the lowest load per core, then more available memory, then
// fewer running jobs, then the stable node id — never the host and
// never the job's queue age.
//
// Units are part of the contract and travel with every sample:
//   load1                1-minute load average (dimensionless)
//   cpuCount             logical cores (count)
//   loadPerCore          load1 / cpuCount (dimensionless, derived)
//   availableMemoryMiB   mebibytes available to start work
//   swapUsedMiB          mebibytes of swap in use
//
// Available memory is the OS's own "available" figure, never raw free:
// Linux reads `MemAvailable` from /proc/meminfo; macOS sums the free,
// inactive and speculative pages from `vm_stat` (the documented
// equivalent: pages the kernel can hand to a new process without
// swapping). Swap used is SwapTotal-SwapFree on Linux and the `used`
// figure of `sysctl vm.swapusage` on macOS.
//
// This module is pure: OS text and clocks are injected, so tests run
// on doubles with fixture samples. `createOsHeadroomSampler` wires the
// real readers (fs + child_process defaults) for the node service.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { cpus as osCpus, loadavg as osLoadavg } from "node:os";

/** The versioned headroom contract identifier. */
export const HEADROOM_CONTRACT = "runner.fleet.headroom.v1";
/** Contract major embedded in samples. */
export const HEADROOM_CONTRACT_MAJOR = 1;
/**
 * A sample older than this no longer proves spare capacity. Nodes
 * heartbeat every 15s, so 30s tolerates one missed beat; beyond it the
 * reading is stale and admission refuses until a fresh sample lands.
 */
export const HEADROOM_FRESH_AFTER_MS = 30_000;

/** Unit labels published with every sample and fleet projection. */
export const HEADROOM_UNITS = Object.freeze({
  load1: "loadavg-1min",
  cpuCount: "logical-cores",
  loadPerCore: "loadavg-1min per logical core",
  availableMemoryMiB: "MiB",
  swapUsedMiB: "MiB",
  runningJobCount: "jobs",
});

/**
 * Light default admission limits: refuse only egregious pressure. A
 * saturated 4-vCPU VPS at load 17.7 (4.4/core) is refused even here.
 */
export const DEFAULT_HEADROOM_LIMITS = Object.freeze({
  minAvailableMemoryMiB: 512,
  maxLoadPerCore: 4,
  maxSwapUsedMiB: 8192,
});

/** Stricter profile for small/shared VPS hosts. */
export const VPS_HEADROOM_LIMITS = Object.freeze({
  minAvailableMemoryMiB: 1024,
  maxLoadPerCore: 1.5,
  maxSwapUsedMiB: 1024,
});

/** Named limit profiles. */
export const HEADROOM_PROFILES = Object.freeze({
  light: DEFAULT_HEADROOM_LIMITS,
  vps: VPS_HEADROOM_LIMITS,
});

const LIMIT_FIELDS = ["minAvailableMemoryMiB", "maxLoadPerCore", "maxSwapUsedMiB"];

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);

/**
 * Validate and resolve admission limits. `profile` names a built-in
 * profile ("light" default, "vps"); individual fields override it and
 * may be `null` to disable that dimension. Every present limit must
 * be a finite number >= 0 (maxLoadPerCore must be > 0). Throws
 * TypeError on any invalid value so misconfiguration fails at start,
 * never silently at admission time.
 */
export function resolveHeadroomLimits({ profile, limits } = {}) {
  const profileName = profile ?? "light";
  if (!Object.hasOwn(HEADROOM_PROFILES, profileName)) {
    throw new TypeError(
      `headroom profile must be one of ${Object.keys(HEADROOM_PROFILES).join(", ")} when present`,
    );
  }
  const resolved = { ...HEADROOM_PROFILES[profileName] };
  if (limits !== undefined && limits !== null) {
    if (!isObject(limits)) throw new TypeError("headroom limits must be an object when present");
    for (const field of LIMIT_FIELDS) {
      if (limits[field] !== undefined) resolved[field] = limits[field];
    }
  }
  for (const field of LIMIT_FIELDS) {
    const value = resolved[field];
    if (value === null) continue;
    if (!isFiniteNumber(value) || value < 0 || (field === "maxLoadPerCore" && value === 0)) {
      throw new TypeError(
        `headroom limit ${field} must be a non-negative finite number, null (disabled), or > 0 for maxLoadPerCore`,
      );
    }
  }
  return Object.freeze(resolved);
}

/**
 * Resolve headroom config from node-service options and environment:
 * `AGENT_RUNNER_HEADROOM_PROFILE` (`light`|`vps`) plus the numeric
 * overrides `AGENT_RUNNER_HEADROOM_MIN_AVAILABLE_MIB`,
 * `AGENT_RUNNER_HEADROOM_MAX_LOAD_PER_CORE` and
 * `AGENT_RUNNER_HEADROOM_MAX_SWAP_MIB`. Invalid values throw TypeError
 * at startup. Explicit options outrank the environment.
 */
export function resolveHeadroomConfig({ env = {}, profile, limits, freshAfterMs } = {}) {
  const envProfile = isNonEmptyString(env?.AGENT_RUNNER_HEADROOM_PROFILE)
    ? env.AGENT_RUNNER_HEADROOM_PROFILE
    : undefined;
  const fromEnv = {};
  const numeric = (name, field) => {
    const raw = env?.[name];
    if (raw === undefined || raw === null || raw === "") return;
    const parsed = typeof raw === "number" ? raw : Number(raw);
    if (!Number.isFinite(parsed)) throw new TypeError(`${name} must be a finite number`);
    fromEnv[field] = parsed;
  };
  numeric("AGENT_RUNNER_HEADROOM_MIN_AVAILABLE_MIB", "minAvailableMemoryMiB");
  numeric("AGENT_RUNNER_HEADROOM_MAX_LOAD_PER_CORE", "maxLoadPerCore");
  numeric("AGENT_RUNNER_HEADROOM_MAX_SWAP_MIB", "maxSwapUsedMiB");
  const resolvedLimits = resolveHeadroomLimits({
    profile: profile ?? envProfile,
    limits: { ...fromEnv, ...(isObject(limits) ? limits : {}) },
  });
  const fresh = freshAfterMs ?? HEADROOM_FRESH_AFTER_MS;
  if (!isFiniteNumber(fresh) || fresh <= 0) {
    throw new TypeError("headroomFreshAfterMs must be a positive finite number");
  }
  return Object.freeze({ limits: resolvedLimits, freshAfterMs: fresh });
}

function projectAccounts(raw) {
  if (!Array.isArray(raw)) return [];
  const accounts = [];
  for (const entry of raw) {
    if (!isObject(entry)) continue;
    const clientId = isNonEmptyString(entry.clientId) ? entry.clientId : null;
    const accountId = isNonEmptyString(entry.accountId) ? entry.accountId : null;
    if (!clientId && !accountId) continue;
    const status = ["active", "capped", "unknown"].includes(entry.status) ? entry.status : "unknown";
    accounts.push({
      clientId,
      accountId,
      status,
      resetAt: isFiniteNumber(entry.resetAt) && entry.resetAt >= 0 ? entry.resetAt : null,
    });
  }
  return accounts;
}

/**
 * Validate one untrusted headroom sample and project it onto the
 * contract allowlist. Returns `{ ok, errors, sample }`; `sample` is
 * null unless ok. Unknown credential-shaped extras are dropped by
 * projection, never stored. `runningJobCount` must agree with
 * `runningJobIds` when both are present — jobs in the fleet read must
 * match the ids the heartbeat reported.
 */
export function validateHeadroomSample(raw) {
  const errors = [];
  if (!isObject(raw)) return { ok: false, errors: ["headroom sample must be an object"], sample: null };
  if (raw.contract !== undefined && raw.contract !== HEADROOM_CONTRACT) {
    errors.push(`headroom contract must be "${HEADROOM_CONTRACT}" when present`);
  }
  if (!isFiniteNumber(raw.observedAt) || raw.observedAt < 0) {
    errors.push("headroom observedAt must be a non-negative finite number");
  }
  if (!isFiniteNumber(raw.load1) || raw.load1 < 0) {
    errors.push("headroom load1 must be a non-negative finite number");
  }
  if (!Number.isInteger(raw.cpuCount) || raw.cpuCount < 1) {
    errors.push("headroom cpuCount must be a positive integer");
  }
  if (!isFiniteNumber(raw.availableMemoryMiB) || raw.availableMemoryMiB < 0) {
    errors.push("headroom availableMemoryMiB must be a non-negative finite number");
  }
  if (!isFiniteNumber(raw.swapUsedMiB) || raw.swapUsedMiB < 0) {
    errors.push("headroom swapUsedMiB must be a non-negative finite number");
  }
  const runningJobIds = raw.runningJobIds ?? [];
  if (!Array.isArray(runningJobIds) || runningJobIds.some((id) => !isNonEmptyString(id))) {
    errors.push("headroom runningJobIds must be an array of non-empty strings");
  }
  if (raw.runningJobCount !== undefined
    && (!Number.isInteger(raw.runningJobCount) || raw.runningJobCount < 0)) {
    errors.push("headroom runningJobCount must be a non-negative integer when present");
  } else if (raw.runningJobCount !== undefined && Array.isArray(runningJobIds)
    && raw.runningJobCount !== runningJobIds.length) {
    errors.push("headroom runningJobCount must equal runningJobIds length");
  }
  let limits = null;
  if (raw.limits !== undefined && raw.limits !== null) {
    try {
      limits = resolveHeadroomLimits({ limits: raw.limits });
    } catch (error) {
      errors.push(error.message);
    }
  }
  if (errors.length > 0) return { ok: false, errors, sample: null };
  const sample = {
    contract: HEADROOM_CONTRACT,
    observedAt: raw.observedAt,
    load1: raw.load1,
    cpuCount: raw.cpuCount,
    loadPerCore: raw.load1 / raw.cpuCount,
    availableMemoryMiB: raw.availableMemoryMiB,
    swapUsedMiB: raw.swapUsedMiB,
    runningJobIds: [...new Set(runningJobIds)],
    runningJobCount: new Set(runningJobIds).size,
    accounts: projectAccounts(raw.accounts),
    limits,
  };
  return { ok: true, errors: [], sample };
}

/** Project a validated sample (or null) for storage/transport. */
export function projectHeadroomSample(raw) {
  if (raw === null || raw === undefined) return null;
  const verdict = validateHeadroomSample(raw);
  return verdict.ok ? verdict.sample : null;
}

/**
 * Evaluate one sample against admission limits at `now`.
 * Returns `{ ok, fresh, stale, refusalReason, loadPerCore, limits }`.
 * An absent or invalid sample never proves capacity: `ok` is false
 * with an explicit reason. Boundary equality admits (refuse is
 * strictly below the memory minimum / strictly above a maximum).
 * The sample's own reported limits win when present (per-node
 * configuration); otherwise the supplied limits (dispatcher default)
 * apply. `null` limit fields disable that dimension.
 */
export function evaluateHeadroom(rawSample, {
  now = Date.now,
  limits,
  freshAfterMs = HEADROOM_FRESH_AFTER_MS,
} = {}) {
  const at = typeof now === "function" ? now() : now;
  const verdict = validateHeadroomSample(rawSample);
  const effectiveLimits = verdict.ok && verdict.sample.limits
    ? verdict.sample.limits
    : resolveHeadroomLimits({ limits });
  if (!verdict.ok) {
    return {
      ok: false,
      fresh: false,
      stale: false,
      refusalReason: `headroom unknown: ${verdict.errors.join("; ")}`,
      loadPerCore: null,
      limits: effectiveLimits,
      sample: null,
    };
  }
  const sample = verdict.sample;
  const ageMs = isFiniteNumber(at) ? at - sample.observedAt : null;
  const fresh = ageMs !== null && ageMs <= freshAfterMs && ageMs >= -freshAfterMs;
  if (!fresh) {
    return {
      ok: false,
      fresh: false,
      stale: true,
      refusalReason: `headroom stale: sample observed ${ageMs === null ? "at an unknown time" : `${Math.max(0, ageMs)}ms ago`} (freshness window ${freshAfterMs}ms)`,
      loadPerCore: sample.loadPerCore,
      limits: effectiveLimits,
      sample,
    };
  }
  const refusals = [];
  if (effectiveLimits.minAvailableMemoryMiB !== null
    && sample.availableMemoryMiB < effectiveLimits.minAvailableMemoryMiB) {
    refusals.push(
      `available memory ${sample.availableMemoryMiB} MiB below minimum ${effectiveLimits.minAvailableMemoryMiB} MiB`,
    );
  }
  if (effectiveLimits.maxLoadPerCore !== null
    && sample.loadPerCore > effectiveLimits.maxLoadPerCore) {
    refusals.push(
      `load per core ${sample.loadPerCore} above maximum ${effectiveLimits.maxLoadPerCore} (load1 ${sample.load1} on ${sample.cpuCount} cores)`,
    );
  }
  if (effectiveLimits.maxSwapUsedMiB !== null
    && sample.swapUsedMiB > effectiveLimits.maxSwapUsedMiB) {
    refusals.push(
      `swap used ${sample.swapUsedMiB} MiB above maximum ${effectiveLimits.maxSwapUsedMiB} MiB`,
    );
  }
  return {
    ok: refusals.length === 0,
    fresh: true,
    stale: false,
    refusalReason: refusals.length > 0 ? `headroom refused: ${refusals.join("; ")}` : null,
    loadPerCore: sample.loadPerCore,
    limits: effectiveLimits,
    sample,
  };
}

/**
 * Ranking keys for one node: the evaluated sample fields the claim
 * ordering consumes. A node with no sample ranks behind every sampled
 * node (loadPerCore +Infinity, memory -Infinity) so an unmeasured
 * legacy node never implies spare capacity over a measured peer;
 * among unmeasured nodes the remaining keys decide as before.
 */
export function headroomRankKeys(nodeRecord, { runningJobCount } = {}) {
  const sample = projectHeadroomSample(nodeRecord?.headroom ?? null);
  return {
    nodeId: String(nodeRecord?.nodeId ?? nodeRecord?.id ?? ""),
    loadPerCore: sample ? sample.loadPerCore : Number.POSITIVE_INFINITY,
    availableMemoryMiB: sample ? sample.availableMemoryMiB : Number.NEGATIVE_INFINITY,
    runningJobCount: Number.isInteger(runningJobCount)
      ? runningJobCount
      : (sample ? sample.runningJobCount : 0),
    hasSample: sample !== null,
  };
}

/**
 * The placement ordering (negative when `a` wins): lowest load per
 * core, then more available memory, then fewer running jobs, then
 * the stable node id. No host, no queue age.
 */
export function compareHeadroomRank(a, b) {
  if (a.loadPerCore !== b.loadPerCore) return a.loadPerCore < b.loadPerCore ? -1 : 1;
  if (a.availableMemoryMiB !== b.availableMemoryMiB) {
    return a.availableMemoryMiB > b.availableMemoryMiB ? -1 : 1;
  }
  if (a.runningJobCount !== b.runningJobCount) return a.runningJobCount < b.runningJobCount ? -1 : 1;
  if (a.nodeId !== b.nodeId) return a.nodeId < b.nodeId ? -1 : 1;
  return 0;
}

// -- OS sample parsers ---------------------------------------------------------

function meminfoField(text, name) {
  const match = new RegExp(`^${name}:\\s+(\\d+)\\s*(kB)?$`, "m").exec(String(text ?? ""));
  return match ? Number(match[1]) : null;
}

/**
 * Parse a Linux headroom sample from `/proc/meminfo` text (kB values
 * convert to MiB), the 1-minute load and the logical CPU count.
 * `MemAvailable` is the kernel's own available-memory estimate;
 * swap used is SwapTotal - SwapFree. Returns null when any required
 * figure is absent — an unmeasured node must not invent capacity.
 */
export function parseLinuxHeadroomSample({
  meminfoText, load1, cpuCount, observedAt, runningJobIds = [], accounts = [], limits,
} = {}) {
  const availableKb = meminfoField(meminfoText, "MemAvailable");
  const swapTotalKb = meminfoField(meminfoText, "SwapTotal");
  const swapFreeKb = meminfoField(meminfoText, "SwapFree");
  if (availableKb === null || swapTotalKb === null || swapFreeKb === null
    || !isFiniteNumber(load1) || !Number.isInteger(cpuCount)) {
    return null;
  }
  const verdict = validateHeadroomSample({
    contract: HEADROOM_CONTRACT,
    observedAt,
    load1,
    cpuCount,
    availableMemoryMiB: availableKb / 1024,
    swapUsedMiB: Math.max(0, swapTotalKb - swapFreeKb) / 1024,
    runningJobIds,
    accounts,
    ...(limits ? { limits } : {}),
  });
  return verdict.ok ? verdict.sample : null;
}

function vmStatPages(text, name) {
  const match = new RegExp(`^${name}:\\s+(\\d+)\\.?\\s*$`, "m").exec(String(text ?? ""));
  return match ? Number(match[1]) : null;
}

/** Parse `sysctl vm.swapusage` output (`used = 123.45M`) into MiB. */
export function parseMacosSwapUsedMiB(text) {
  const match = /used\s*=\s*([0-9]*\.?[0-9]+)\s*([KMGT])?/i.exec(String(text ?? ""));
  if (!match) return null;
  const value = Number(match[1]);
  const unit = (match[2] ?? "M").toUpperCase();
  const factor = { K: 1 / 1024, M: 1, G: 1024, T: 1024 * 1024 }[unit];
  return value * factor;
}

/**
 * Parse a macOS headroom sample from `vm_stat` output plus swapusage:
 * available memory is (free + inactive + speculative) pages — the
 * documented macOS equivalent of MemAvailable (pages reusable
 * without swapping) — at the page size `vm_stat` reports. Returns
 * null when any figure is missing.
 */
export function parseMacosHeadroomSample({
  vmStatText, swapUsageText, swapUsedMiB, load1, cpuCount, observedAt,
  runningJobIds = [], accounts = [], limits,
} = {}) {
  const pageMatch = /page size of (\d+) bytes/.exec(String(vmStatText ?? ""));
  const pageSize = pageMatch ? Number(pageMatch[1]) : null;
  const free = vmStatPages(vmStatText, "Pages free");
  const inactive = vmStatPages(vmStatText, "Pages inactive");
  const speculative = vmStatPages(vmStatText, "Pages speculative");
  const swap = isFiniteNumber(swapUsedMiB) ? swapUsedMiB : parseMacosSwapUsedMiB(swapUsageText);
  if (pageSize === null || free === null || inactive === null || speculative === null
    || swap === null || !isFiniteNumber(load1) || !Number.isInteger(cpuCount)) {
    return null;
  }
  const availableMemoryMiB = ((free + inactive + speculative) * pageSize) / (1024 * 1024);
  const verdict = validateHeadroomSample({
    contract: HEADROOM_CONTRACT,
    observedAt,
    load1,
    cpuCount,
    availableMemoryMiB,
    swapUsedMiB: swap,
    runningJobIds,
    accounts,
    ...(limits ? { limits } : {}),
  });
  return verdict.ok ? verdict.sample : null;
}

/**
 * Build a live OS sampler for the node service. The returned function
 * reads the platform figures on each call (cached for `cacheMs` so
 * claim polls do not re-exec readers) and stamps `observedAt` from
 * the injected clock; callers pass the current running job ids and
 * account attribution. A cached reading is served unchanged — its
 * `observedAt` is the moment it was actually measured, never
 * restamped — so freshness checks age it honestly. Admission gates
 * that must see current pressure (pre-claim, pre-launch) pass
 * `{ fresh: true }` to bypass the cache and re-read the OS figures.
 * Returns null when the platform figures cannot be read — admission
 * then has no local sample and refuses rather than inventing
 * capacity (when a gate consumes the sampler). Readers are injectable
 * for tests.
 */
export function createOsHeadroomSampler({
  platform = process.platform,
  now = Date.now,
  limits,
  cacheMs = 5_000,
  readFile = (path) => readFileSync(path, "utf8"),
  execFile = (file, args) => execFileSync(file, args, { encoding: "utf8", timeout: 5_000 }),
  load1Of = () => osLoadavg()[0],
  cpuCountOf = () => osCpus().length,
} = {}) {
  let cached = null;
  let cachedAt = null;
  const sample = ({ runningJobIds = [], accounts = [], fresh = false } = {}) => {
    const at = now();
    if (!fresh && cached !== null && cachedAt !== null && at - cachedAt < cacheMs
      && JSON.stringify(cached.runningJobIds) === JSON.stringify([...runningJobIds])) {
      return { ...cached };
    }
    let parsed = null;
    try {
      const load1 = load1Of();
      const cpuCount = cpuCountOf();
      if (platform === "darwin") {
        // Absolute paths: a node service PATH may omit /usr/sbin
        // (where sysctl lives), and a sampler that cannot read its
        // swap figure would refuse every claim on a healthy node.
        parsed = parseMacosHeadroomSample({
          vmStatText: execFile("/usr/bin/vm_stat"),
          swapUsageText: execFile("/usr/sbin/sysctl", ["vm.swapusage"]),
          load1, cpuCount, observedAt: at, runningJobIds, accounts, limits,
        });
      } else if (platform === "linux") {
        parsed = parseLinuxHeadroomSample({
          meminfoText: readFile("/proc/meminfo"),
          load1, cpuCount, observedAt: at, runningJobIds, accounts, limits,
        });
      }
    } catch {
      parsed = null;
    }
    cached = parsed;
    cachedAt = at;
    return parsed;
  };
  return sample;
}

/**
 * A promise-chain gate serializing local admissions: check + reserve
 * run exclusively, so concurrent workers on one node cannot both
 * admit against the same pre-reserve sample and overcommit it. Share
 * one gate across every worker a node spawns.
 */
export function createLocalAdmissionGate() {
  let chain = Promise.resolve();
  return {
    runExclusive(fn) {
      const run = chain.then(fn, fn);
      chain = run.catch(() => {});
      return run;
    },
  };
}
