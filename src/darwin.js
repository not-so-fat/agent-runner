// Darwin (macOS) worker node: no local throttle, plus a refcounted
// keep-awake (caffeinate) lease.
//
// Model (2026-12-22, same as Linux): model runs are cloud-side, so the
// node never refuses or pauses a claim for a local unit budget, a memory
// budget or memory pressure, and never kills a running job for its RSS.
// Memory pressure is still sampled and reported (capacity snapshot,
// `pressure()`), but it only informs; it never gates. Named weights
// (light=1, standard=2, heavy=4 units; omitted means standard) are
// recorded per job for reporting only. The default unit total is the
// dispatcher's "no limit" weight, so placement never queues work for
// local room.
//
// `DarwinWatchdog` (a process-tree RSS sampler that terminates a tree
// over a soft cap) remains as an explicit opt-in building block, but the
// launcher tracks a job only when its reservation carries a finite soft
// cap, and the budget issues none: by default no job is ever killed for
// memory.
//
// While any job is live the host is kept awake through one shared
// `caffeinate` process, reference-counted by per-job leases: the fake or
// real handle exists only while leases are live and is released when the
// last lease ends — by normal completion, by a crash (the child exit
// settles `done`), or by cancel/stop. Lease release is idempotent, so
// the done-settle and stop paths cannot double-release.
//
// Everything external is injected: the pressure sampler, the process
// sampler (`ps` in production), the tree killer, the child spawner and
// the caffeinate spawner are all doubles in tests, which run on virtual
// time with no live service calls. The budget/launcher shapes mirror
// the Linux backend (`reserve`/`release`/`has`, `capacitySnapshot()`,
// `runningJobIds()`, a launch handle with `done`/`wait()`/`stop()`), so
// `Node` heartbeats and `LocalWorker` containment cleanup work unchanged.

import { spawn as defaultSpawn } from "node:child_process";

import {
  UNBOUNDED_WEIGHT,
  UNIT_MEMORY_BYTES,
  WEIGHT_UNITS,
  createSpawnRunner,
  unitsForWeight,
} from "./linux-budget.js";

export { WEIGHT_UNITS, unitsForWeight };

/** Default Darwin unit total: the dispatcher's "no limit" weight (no local budget). */
export const DARWIN_DEFAULT_TOTAL_UNITS = UNBOUNDED_WEIGHT;
export const DARWIN_UNIT_MEMORY_BYTES = UNIT_MEMORY_BYTES;
export const DEFAULT_WATCHDOG_INTERVAL_MS = 2_000;
/** Grace after SIGTERM (and again after SIGKILL) before `stop()` escalates/gives up. */
export const DEFAULT_TERMINATE_GRACE_MS = 5_000;
export const PRESSURE_LEVELS = Object.freeze(["normal", "warn", "critical"]);
export const DEFAULT_WARN_BELOW_FREE_PERCENT = 25;
export const DEFAULT_CRITICAL_BELOW_FREE_PERCENT = 10;
export const CAFFEINATE_ARGV = Object.freeze(["caffeinate", "-dimsu"]);
export const PS_ARGV = Object.freeze(["ps", "-axo", "pid=,ppid=,rss="]);
export const MEMORY_PRESSURE_ARGV = Object.freeze(["memory_pressure"]);

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);
const isPositiveInt = (v) => Number.isInteger(v) && v >= 1;
const isThenable = (v) => v !== null && (typeof v === "object" || typeof v === "function") && typeof v.then === "function";
const result = (errors) => (errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] });
const fail = (errors) => new TypeError(errors.join("; "));

function normalizeWeight(weight) {
  const units = unitsForWeight(weight);
  const name = Object.keys(WEIGHT_UNITS).find((key) => WEIGHT_UNITS[key] === units);
  return { weight: name, units };
}

// -- memory pressure ---------------------------------------------------------

function levelForFreePercent(freePercent, thresholds = {}) {
  const warnBelow = thresholds.warnBelowFreePercent ?? DEFAULT_WARN_BELOW_FREE_PERCENT;
  const criticalBelow = thresholds.criticalBelowFreePercent ?? DEFAULT_CRITICAL_BELOW_FREE_PERCENT;
  if (freePercent < criticalBelow) return "critical";
  if (freePercent < warnBelow) return "warn";
  return "normal";
}

/**
 * Parse `memory_pressure` output into a frozen `{ level, freePercent }`
 * sample. The free percentage is preferred (`System-wide memory free
 * percentage: 42%`); a textual level (`memory pressure: critical`) is
 * accepted when no percentage is present. Unknown output throws.
 */
export function parseMemoryPressureOutput(stdout, thresholds = {}) {
  const text = String(stdout ?? "");
  const percent = /free percentage:\s*(\d+(?:\.\d+)?)\s*%/i.exec(text)
    ?? /memory free:\s*(\d+(?:\.\d+)?)\s*%/i.exec(text);
  if (percent) {
    const freePercent = Number(percent[1]);
    return Object.freeze({ level: levelForFreePercent(freePercent, thresholds), freePercent });
  }
  const named = /memory pressure[^a-z0-9]+(normal|warning|warn|critical|urgent)/i.exec(text);
  if (named) {
    const word = named[1].toLowerCase();
    const level = word === "normal" ? "normal" : word === "critical" || word === "urgent" ? "critical" : "warn";
    return Object.freeze({ level, freePercent: null });
  }
  throw new TypeError("unrecognized memory pressure sample: expected a free percentage or a named level");
}

/**
 * Normalize any pressure sample shape — a level name, a free percentage
 * (number, `{ freePercent }`), a `{ level }`/`{ pressure }` object, or
 * raw `memory_pressure` output — into `{ level, freePercent }`.
 */
export function parseMemoryPressureSample(input, thresholds = {}) {
  if (input === null || input === undefined) return Object.freeze({ level: "normal", freePercent: null });
  if (typeof input === "string") {
    const trimmed = input.trim();
    const word = trimmed.toLowerCase();
    if (word === "normal" || word === "warn" || word === "warning" || word === "critical" || word === "urgent") {
      return Object.freeze({
        level: word === "normal" ? "normal" : word === "critical" || word === "urgent" ? "critical" : "warn",
        freePercent: null,
      });
    }
    return parseMemoryPressureOutput(trimmed, thresholds);
  }
  if (typeof input === "number") {
    if (!Number.isFinite(input)) throw new TypeError("memory pressure free percentage must be a finite number");
    return Object.freeze({ level: levelForFreePercent(input, thresholds), freePercent: input });
  }
  if (isObject(input)) {
    if (input.level !== undefined || input.pressure !== undefined) {
      const named = parseMemoryPressureSample(String(input.level ?? input.pressure), thresholds);
      const free = input.freePercent ?? input.freePercentage ?? null;
      return Object.freeze({
        level: named.level,
        freePercent: isFiniteNumber(free) ? free : named.freePercent,
      });
    }
    const free = input.freePercent ?? input.freePercentage;
    if (isFiniteNumber(free)) {
      return Object.freeze({ level: levelForFreePercent(free, thresholds), freePercent: free });
    }
  }
  throw new TypeError(`unrecognized memory pressure sample: ${JSON.stringify(input)}`);
}

/** The level (`normal` | `warn` | `critical`) of any pressure sample. */
export function normalizePressureLevel(input, thresholds = {}) {
  return parseMemoryPressureSample(input, thresholds).level;
}

/** Production pressure sampler: `memory_pressure` through an injected runner. */
export function createMemoryPressureSampler({ runner = createSpawnRunner(), thresholds = {} } = {}) {
  if (typeof runner !== "function") throw new TypeError("createMemoryPressureSampler requires a runner function");
  return async function sampleMemoryPressure() {
    const outcome = await runner([...MEMORY_PRESSURE_ARGV]);
    if (!isObject(outcome) || outcome.code !== 0) {
      throw new TypeError(`memory_pressure exited ${outcome?.code ?? "with no result"}`);
    }
    return parseMemoryPressureOutput(outcome.stdout, thresholds);
  };
}

// -- config ------------------------------------------------------------------

/**
 * Resolve a Darwin host budget config into a frozen, fully-defaulted
 * config. `pressureSampler` (sync for `check()`, or async for the
 * launcher refresh loop) feeds the reported pressure level; pressure
 * never pauses admission.
 */
export function resolveDarwinBudgetConfig(config = {}) {
  if (!isObject(config)) throw new TypeError("darwin budget config must be an object");
  const resolved = {
    totalUnits: config.totalUnits ?? DARWIN_DEFAULT_TOTAL_UNITS,
    unitMemoryBytes: config.unitMemoryBytes ?? UNIT_MEMORY_BYTES,
    watchdogIntervalMs: config.watchdogIntervalMs ?? DEFAULT_WATCHDOG_INTERVAL_MS,
    warnBelowFreePercent: config.warnBelowFreePercent ?? DEFAULT_WARN_BELOW_FREE_PERCENT,
    criticalBelowFreePercent: config.criticalBelowFreePercent ?? DEFAULT_CRITICAL_BELOW_FREE_PERCENT,
    pressureSampler: config.pressureSampler ?? null,
  };
  const check = validateResolvedDarwinBudgetConfig(resolved);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid darwin budget config: ${e}`));
  return Object.freeze(resolved);
}

function validateResolvedDarwinBudgetConfig(c) {
  const errors = [];
  if (!isPositiveInt(c.totalUnits)) errors.push("totalUnits must be a positive integer");
  if (!isPositiveInt(c.unitMemoryBytes)) errors.push("unitMemoryBytes must be a positive integer");
  if (!isFiniteNumber(c.watchdogIntervalMs) || c.watchdogIntervalMs <= 0) {
    errors.push("watchdogIntervalMs must be a positive finite number");
  }
  if (!isFiniteNumber(c.warnBelowFreePercent) || c.warnBelowFreePercent <= 0 || c.warnBelowFreePercent > 100) {
    errors.push("warnBelowFreePercent must be a finite number in (0, 100]");
  }
  if (
    !isFiniteNumber(c.criticalBelowFreePercent) ||
    c.criticalBelowFreePercent < 0 ||
    c.criticalBelowFreePercent > 100
  ) {
    errors.push("criticalBelowFreePercent must be a finite number in [0, 100]");
  } else if (isFiniteNumber(c.warnBelowFreePercent) && c.criticalBelowFreePercent >= c.warnBelowFreePercent) {
    errors.push("criticalBelowFreePercent must be below warnBelowFreePercent");
  }
  if (c.pressureSampler !== null && typeof c.pressureSampler !== "function") {
    errors.push("pressureSampler must be a function when present");
  }
  return result(errors);
}

/** Validate a raw Darwin budget config without constructing a budget. */
export function validateDarwinBudgetConfig(config = {}) {
  if (!isObject(config)) return result(["darwin budget config must be an object"]);
  try {
    resolveDarwinBudgetConfig(config);
    return result([]);
  } catch (error) {
    return result([error.message]);
  }
}

function thresholdsOf(config) {
  return {
    warnBelowFreePercent: config.warnBelowFreePercent,
    criticalBelowFreePercent: config.criticalBelowFreePercent,
  };
}

// -- budget ledger -----------------------------------------------------------

/**
 * Reservation ledger for one Darwin host, mirroring the Linux ledger's
 * shape. Admission is by weight (light/standard/heavy = 1/2/4 units)
 * and is additionally paused while memory pressure is not `normal`:
 * `check()` refuses and `reserve()` throws, with no state mutation, so
 * pressure stops claims until it returns to normal. Running jobs are
 * never disturbed by pressure — enforcement on live trees is the
 * watchdog's soft job, not the ledger's.
 */
export class DarwinBudget {
  #reservations = new Map();
  #seq = 0;
  #sampler;
  #samplerAsync = false;
  #pressure = Object.freeze({ level: "normal", freePercent: null });

  constructor(config = {}, options = {}) {
    if (!isObject(config)) throw new TypeError("darwin budget config must be an object");
    this.config = resolveDarwinBudgetConfig(config);
    const sampler = options.pressureSampler ?? this.config.pressureSampler;
    if (sampler !== null && sampler !== undefined && typeof sampler !== "function") {
      throw new TypeError("pressureSampler must be a function when present");
    }
    this.#sampler = sampler ?? null;
  }

  #parse(sample) {
    return parseMemoryPressureSample(sample, thresholdsOf(this.config));
  }

  /**
   * Current cached pressure sample, consulting a sync sampler if set.
   * An async sampler (the production `memory_pressure` sampler) cannot
   * drive the sync admission checks: the launcher/watchdog refresh
   * loop feeds those via `refreshPressure()`. The first sync read
   * probes it once and observes the promise — a dropped rejection
   * would surface as an unhandled rejection, and re-invoking it on
   * every sync read would spawn a sampler process per heartbeat
   * snapshot. Once known-async, sync reads use the cache only.
   */
  pressureSample() {
    if (this.#sampler && !this.#samplerAsync) {
      try {
        const sampled = this.#sampler();
        if (isThenable(sampled)) {
          this.#samplerAsync = true;
          Promise.resolve(sampled).then(
            (value) => {
              try {
                this.#pressure = this.#parse(value);
              } catch {
                this.#pressure = Object.freeze({ level: "warn", freePercent: null });
              }
            },
            () => {
              // Unreadable pressure fails closed for admission (claims
              // pause) while leaving running jobs untouched.
              this.#pressure = Object.freeze({ level: "warn", freePercent: null });
            },
          );
        } else {
          this.#pressure = this.#parse(sampled);
        }
      } catch {
        // Unreadable pressure fails closed for admission (claims pause)
        // while leaving running jobs untouched.
        this.#pressure = Object.freeze({ level: "warn", freePercent: null });
      }
    }
    return this.#pressure;
  }

  /** Current pressure level: `normal`, `warn`, or `critical`. */
  pressure() {
    return this.pressureSample().level;
  }

  /** Memory pressure never pauses admission (reported only). */
  claimsPaused() {
    return false;
  }

  /** Record a pressure sample (launcher/watchdog feeds). Throws on junk. */
  setPressure(sample) {
    this.#pressure = this.#parse(sample);
    return this.#pressure;
  }

  /** Await the sampler (sync or async) and cache its sample. Never throws. */
  async refreshPressure() {
    if (!this.#sampler) return this.#pressure;
    try {
      this.#pressure = this.#parse(await this.#sampler());
    } catch {
      this.#pressure = Object.freeze({ level: "warn", freePercent: null });
    }
    return this.#pressure;
  }

  /** Check a weight (and today's pressure) without reserving. */
  check(weight) {
    const sample = this.pressureSample();
    // Pressure is reported, never a gate (2026-12-22: no memory floor).
    const paused = false;
    const residual = this.residual();
    const empty = {
      units: null,
      memoryBytes: null,
      softCapBytes: null,
      availableUnits: paused ? 0 : residual.availableUnits,
      availableMemoryBytes: paused ? 0 : residual.availableMemoryBytes,
      pressure: sample.level,
      freePercent: sample.freePercent,
      claimsPaused: paused,
    };
    let normalized;
    try {
      normalized = normalizeWeight(weight);
    } catch (error) {
      return Object.freeze({ ok: false, errors: [error.message], weight: null, ...empty });
    }
    const { weight: name, units } = normalized;
    const memoryBytes = units * this.config.unitMemoryBytes;
    const errors = [];
    if (paused) {
      errors.push(
        `memory pressure is ${sample.level}: claims paused until pressure returns to normal`,
      );
    }
    if (units > residual.availableUnits) {
      errors.push(
        `insufficient units: ${name} claim needs ${units} unit(s), only ${residual.availableUnits} remain (reserved ${residual.reservedUnits} of ${residual.totalUnits})`,
      );
    }
    if (memoryBytes > residual.availableMemoryBytes) {
      errors.push(
        `insufficient memory: ${name} claim needs ${memoryBytes} bytes, only ${residual.availableMemoryBytes} remain under the ${residual.totalMemoryBytes}-byte aggregate soft budget`,
      );
    }
    return Object.freeze({
      ok: errors.length === 0,
      errors: Object.freeze(errors),
      weight: name,
      units,
      memoryBytes,
      // No per-job memory cap: the launcher tracks no soft cap.
      softCapBytes: null,
      availableUnits: paused ? 0 : residual.availableUnits,
      availableMemoryBytes: paused ? 0 : residual.availableMemoryBytes,
      pressure: sample.level,
      freePercent: sample.freePercent,
      claimsPaused: paused,
    });
  }

  /** Whether `weight` could be claimed right now (fit and pressure). */
  canFit(weight) {
    return this.check(weight).ok;
  }

  /**
   * Reserve `weight` for `jobId`. Throws TypeError — refusing the claim,
   * without mutating state — when the job already holds a reservation,
   * the claim does not fit, or memory pressure pauses claims.
   */
  reserve({ jobId, weight } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (this.#reservations.has(jobId)) {
      throw new TypeError(`refused claim: job ${jobId} already holds a reservation`);
    }
    const fitting = this.check(weight);
    if (!fitting.ok) {
      const error = new TypeError(
        `refused claim for job ${jobId} (${fitting.weight ?? JSON.stringify(weight)}): ${fitting.errors.join("; ")}`,
      );
      // Memory-pressure / soft-memory refusals are waits, not failures:
      // tag a memory-only refusal so callers can requeue the job.
      const isMemoryError = (e) => e.startsWith("insufficient memory:") || e.startsWith("memory pressure is");
      if (fitting.errors.length > 0 && fitting.errors.every(isMemoryError)) {
        error.code = "insufficient_memory";
      }
      throw error;
    }
    this.#seq += 1;
    const reservation = Object.freeze({
      jobId,
      weight: fitting.weight,
      units: fitting.units,
      memoryBytes: fitting.memoryBytes,
      softCapBytes: fitting.softCapBytes,
      enforcement: "soft",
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
   * Free only the over-budget job's reservation. Sibling reservations
   * are untouched. Returns the freed reservation (reason
   * `"over_budget"`), or null for an unknown job.
   */
  freeForOverBudget(jobId) {
    return this.#remove(jobId, "over_budget");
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

  /** Residual fit snapshot: totals, reserved and available, plus pressure. */
  residual() {
    let reservedUnits = 0;
    for (const r of this.#reservations.values()) reservedUnits += r.units;
    const reservedMemoryBytes = reservedUnits * this.config.unitMemoryBytes;
    const sample = this.pressureSample();
    return Object.freeze({
      totalUnits: this.config.totalUnits,
      reservedUnits,
      availableUnits: this.config.totalUnits - reservedUnits,
      totalMemoryBytes: this.config.totalUnits * this.config.unitMemoryBytes,
      reservedMemoryBytes,
      availableMemoryBytes: this.config.totalUnits * this.config.unitMemoryBytes - reservedMemoryBytes,
      pressure: sample.level,
      freePercent: sample.freePercent,
      claimsPaused: false,
      reservations: Object.freeze([...this.#reservations.values()]),
    });
  }

  /**
   * Protocol capacity plus residual fit. Under memory pressure the
   * advertised fit is zero across the board, so a consumer validating
   * claims against `availableWeight` alone never sends a claim this
   * host would refuse while paused.
   */
  capacitySnapshot() {
    const residual = this.residual();
    return Object.freeze({
      totalWeight: residual.totalUnits,
      availableWeight: residual.claimsPaused ? 0 : residual.availableUnits,
      totalMemoryBytes: residual.totalMemoryBytes,
      availableMemoryBytes: residual.claimsPaused ? 0 : residual.availableMemoryBytes,
      fits: Object.freeze({
        light: this.canFit("light"),
        standard: this.canFit("standard"),
        heavy: this.canFit("heavy"),
      }),
      pressure: residual.pressure,
      freePercent: residual.freePercent,
      claimsPaused: residual.claimsPaused,
    });
  }
}

export function createDarwinBudget(config, options) {
  return new DarwinBudget(config, options);
}

// -- process-tree sampling ---------------------------------------------------

function normalizeProcessEntry(entry) {
  if (!isObject(entry)) throw new TypeError("process sample entries must be objects with pid/ppid/rssBytes");
  const pid = entry.pid;
  const ppid = entry.ppid ?? 0;
  const rssBytes = entry.rssBytes ?? entry.rss ?? 0;
  if (!Number.isInteger(pid) || pid < 1) throw new TypeError(`process pid must be a positive integer, got ${JSON.stringify(pid)}`);
  if (!Number.isInteger(ppid) || ppid < 0) throw new TypeError(`process ppid must be a non-negative integer, got ${JSON.stringify(ppid)}`);
  if (!isFiniteNumber(rssBytes) || rssBytes < 0) throw new TypeError(`process rssBytes must be a non-negative finite number, got ${JSON.stringify(rssBytes)}`);
  return Object.freeze({ pid, ppid, rssBytes });
}

/**
 * Parse `ps -axo pid=,ppid=,rss=` output (rss in KiB) into process
 * entries with byte RSS. Malformed lines throw — a silently dropped
 * process could hide the very child that blows a job's soft cap.
 */
export function parsePsOutput(stdout) {
  const entries = [];
  for (const line of String(stdout ?? "").split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
    if (parts.length !== 3) throw new TypeError(`unrecognized ps line: ${JSON.stringify(line)}`);
    const [pid, ppid, rssKiB] = parts.map(Number);
    if (!Number.isInteger(pid) || !Number.isInteger(ppid) || !Number.isFinite(rssKiB)) {
      throw new TypeError(`unrecognized ps line: ${JSON.stringify(line)}`);
    }
    entries.push(normalizeProcessEntry({ pid, ppid, rssBytes: rssKiB * 1024 }));
  }
  return Object.freeze(entries);
}

/**
 * Aggregate the process tree rooted at `rootPid` from one injected
 * sample list: breadth-first over the ppid map with a visited set, so
 * cyclic or duplicated entries cannot loop or double-count. Returns
 * the tree's processes in BFS order, its size, its child (descendant)
 * count — `processCount - 1` when the root is present — and the summed
 * RSS the watchdog compares against the job's soft cap.
 */
export function aggregateProcessTree(processes, rootPid) {
  if (!Array.isArray(processes)) throw new TypeError("process samples must be an array");
  if (!Number.isInteger(rootPid) || rootPid < 1) {
    throw new TypeError(`rootPid must be a positive integer, got ${JSON.stringify(rootPid)}`);
  }
  const byPid = new Map();
  const childrenByPpid = new Map();
  for (const raw of processes) {
    const entry = normalizeProcessEntry(raw);
    if (byPid.has(entry.pid)) continue;
    byPid.set(entry.pid, entry);
    const siblings = childrenByPpid.get(entry.ppid) ?? [];
    siblings.push(entry);
    childrenByPpid.set(entry.ppid, siblings);
  }
  const found = byPid.has(rootPid);
  const visited = new Set();
  const tree = [];
  let totalRssBytes = 0;
  if (found) {
    const queue = [byPid.get(rootPid)];
    while (queue.length > 0) {
      const current = queue.shift();
      if (visited.has(current.pid)) continue;
      visited.add(current.pid);
      tree.push(current);
      totalRssBytes += current.rssBytes;
      for (const child of childrenByPpid.get(current.pid) ?? []) queue.push(child);
    }
  }
  return Object.freeze({
    rootPid,
    found,
    processes: Object.freeze(tree),
    pids: Object.freeze(tree.map((entry) => entry.pid)),
    processCount: tree.length,
    childCount: found ? tree.length - 1 : 0,
    totalRssBytes,
  });
}

/**
 * Default tree termination: signal the root's process group (the
 * production spawner puts each job in its own group), falling back to
 * the root pid alone. Returns true when a signal was delivered.
 */
export function defaultKillTree(rootPid, signal = "SIGTERM") {
  if (!Number.isInteger(rootPid) || rootPid < 1) throw new TypeError("rootPid must be a positive integer");
  try {
    process.kill(-rootPid, signal);
    return true;
  } catch {
    try {
      process.kill(rootPid, signal);
      return true;
    } catch {
      return false;
    }
  }
}

/** Production process sampler: `ps` through an injected runner. */
export function createPsProcessSampler({ runner = createSpawnRunner() } = {}) {
  if (typeof runner !== "function") throw new TypeError("createPsProcessSampler requires a runner function");
  return async function sampleProcesses() {
    const outcome = await runner([...PS_ARGV]);
    if (!isObject(outcome) || outcome.code !== 0) {
      throw new TypeError(`ps exited ${outcome?.code ?? "with no result"}`);
    }
    return parsePsOutput(outcome.stdout);
  };
}

// -- process-tree watchdog ---------------------------------------------------

/**
 * Soft watchdog over tracked job trees. Every `intervalMs` (2s by
 * default, on an injectable scheduler so tests use virtual time) it
 * takes one process sample, aggregates each tracked job's tree, and
 * terminates — through the injected `killTree` — only a tree whose
 * aggregate RSS strictly exceeds its soft cap. A sampling failure
 * kills nobody (soft enforcement fails open for live trees; admission
 * pressure is the budget's separate fail-closed gate). A job whose
 * tree could not be signalled (`killTree` returned false or threw)
 * stays tracked with the failure recorded on the sample, so the next
 * tick retries it. A delivered SIGTERM likewise does NOT untrack the
 * job: acceptance by `process.kill` proves nothing about exit, so the
 * tree stays tracked until its exit/disappearance is observed in a
 * sample (or the launcher untracks it when the child's `done`
 * settles). A tree still present on the next tick escalates to
 * SIGKILL, and keeps receiving SIGKILL while it persists.
 */
export class DarwinWatchdog {
  #tracked = new Map();
  #termination = new Map();
  #timer = null;
  #intervalMs;
  #sampleProcesses;
  #killTree;
  #setIntervalFn;
  #clearIntervalFn;
  #now;
  #onOverBudget;
  #overBudgetListeners = [];
  #onSample;
  #killSignal;
  #budget;
  lastSample = null;
  lastError = null;

  constructor({
    intervalMs = DEFAULT_WATCHDOG_INTERVAL_MS,
    sampleProcesses = null,
    killTree = defaultKillTree,
    setIntervalFn = setInterval,
    clearIntervalFn = clearInterval,
    now = Date.now,
    onOverBudget = null,
    onSample = null,
    killSignal = "SIGTERM",
    budget = null,
  } = {}) {
    if (!isFiniteNumber(intervalMs) || intervalMs <= 0) {
      throw new TypeError("watchdog intervalMs must be a positive finite number");
    }
    if (sampleProcesses !== null && typeof sampleProcesses !== "function") {
      throw new TypeError("sampleProcesses must be a function when present");
    }
    if (typeof killTree !== "function") throw new TypeError("killTree must be a function");
    if (typeof setIntervalFn !== "function" || typeof clearIntervalFn !== "function") {
      throw new TypeError("watchdog requires setIntervalFn/clearIntervalFn functions");
    }
    if (typeof now !== "function") throw new TypeError("watchdog now must be a function");
    this.#intervalMs = intervalMs;
    this.#sampleProcesses = sampleProcesses ?? createPsProcessSampler();
    this.#killTree = killTree;
    this.#setIntervalFn = setIntervalFn;
    this.#clearIntervalFn = clearIntervalFn;
    this.#now = now;
    this.#onOverBudget = typeof onOverBudget === "function" ? onOverBudget : null;
    if (this.#onOverBudget) this.#overBudgetListeners.push(this.#onOverBudget);
    this.#onSample = typeof onSample === "function" ? onSample : null;
    this.#killSignal = killSignal;
    this.#budget = budget;
  }

  get intervalMs() {
    return this.#intervalMs;
  }

  get running() {
    return this.#timer !== null;
  }

  /** Track one job tree against its soft cap. Returns the entry. */
  track({ jobId, rootPid, softCapBytes } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (!Number.isInteger(rootPid) || rootPid < 1) {
      throw new TypeError(`rootPid must be a positive integer, got ${JSON.stringify(rootPid)}`);
    }
    if (!isFiniteNumber(softCapBytes) || softCapBytes < 0) {
      throw new TypeError("softCapBytes must be a non-negative finite number");
    }
    const entry = Object.freeze({ jobId, rootPid, softCapBytes });
    this.#tracked.set(jobId, entry);
    this.#termination.set(jobId, { stage: 0, notified: false });
    return entry;
  }

  #forget(jobId) {
    this.#termination.delete(jobId);
    return this.#tracked.delete(jobId);
  }

  /** Stop tracking a job. Returns true when it was tracked. */
  untrack(jobId) {
    return this.#forget(jobId);
  }

  has(jobId) {
    return this.#tracked.has(jobId);
  }

  get(jobId) {
    return this.#tracked.get(jobId) ?? null;
  }

  trackedJobIds() {
    return [...this.#tracked.keys()];
  }

  /**
   * Register an additional over-budget listener (the launcher uses
   * this when handed a pre-built watchdog). Returns an unsubscribe
   * function.
   */
  addOverBudgetListener(listener) {
    if (typeof listener !== "function") throw new TypeError("over-budget listener must be a function");
    this.#overBudgetListeners.push(listener);
    return () => {
      const index = this.#overBudgetListeners.indexOf(listener);
      if (index >= 0) this.#overBudgetListeners.splice(index, 1);
    };
  }

  /**
   * Take one sample tick now: refresh budget pressure when attached,
   * aggregate every tracked tree from a single process sample, and
   * kill only the trees strictly over their soft caps.
   */
  async sampleOnce() {
    const ts = this.#now();
    let processes;
    try {
      if (this.#budget && typeof this.#budget.refreshPressure === "function") {
        await this.#budget.refreshPressure();
      }
      processes = await this.#sampleProcesses();
    } catch (error) {
      this.lastError = error;
      const record = Object.freeze({
        ts,
        pressure: this.#budget?.pressureSample?.() ?? null,
        samples: Object.freeze([]),
        killedJobIds: Object.freeze([]),
        error: String(error?.message ?? error),
      });
      this.lastSample = record;
      try { this.#onSample?.(record); } catch { /* observer errors never fail the tick */ }
      return record;
    }
    this.lastError = null;
    const samples = [];
    const killedJobIds = [];
    for (const entry of [...this.#tracked.values()]) {
      const aggregate = aggregateProcessTree(processes, entry.rootPid);
      const overBudget = aggregate.found && aggregate.totalRssBytes > entry.softCapBytes;
      const terms = this.#termination.get(entry.jobId) ?? { stage: 0, notified: false };
      this.#termination.set(entry.jobId, terms);
      let killed = false;
      let killError = null;
      if (!aggregate.found) {
        // Exit/disappearance observed: only now is the tree confirmed
        // gone, so only now does tracking end (the launcher also
        // untracks when the child's `done` settles, whichever first).
        this.#forget(entry.jobId);
      } else if (terms.stage > 0) {
        // Termination was already initiated but the tree is still
        // here — the earlier signal was delivered yet ignored.
        // Escalate to (and stay on) SIGKILL while it persists.
        try {
          const delivered = await this.#killTree(entry.rootPid, "SIGKILL", aggregate);
          if (delivered === false) {
            killError = "killTree could not signal the process tree";
          } else {
            killed = true;
            terms.stage = 2;
          }
        } catch (error) {
          killError = String(error?.message ?? error);
        }
      } else if (overBudget) {
        try {
          const delivered = await this.#killTree(entry.rootPid, this.#killSignal, aggregate);
          // `defaultKillTree` returns false when neither the process
          // group nor the root could be signalled. That is a failed
          // kill, not a successful one: keep the job tracked so the
          // next sample retries instead of letting the tree run on.
          // A delivered signal is not proof of exit either: stay
          // tracked (stage 1) until disappearance/done is observed.
          if (delivered === false) {
            killError = "killTree could not signal the process tree";
          } else {
            killed = true;
            terms.stage = 1;
          }
        } catch (error) {
          killError = String(error?.message ?? error);
        }
        if (killed) {
          killedJobIds.push(entry.jobId);
          if (!terms.notified) {
            terms.notified = true;
            try {
              const info = Object.freeze({
                jobId: entry.jobId,
                rootPid: entry.rootPid,
                softCapBytes: entry.softCapBytes,
                totalRssBytes: aggregate.totalRssBytes,
                processCount: aggregate.processCount,
                childCount: aggregate.childCount,
                pids: aggregate.pids,
                sample: aggregate,
              });
              for (const listener of this.#overBudgetListeners) {
                try { listener(info); } catch { /* observer errors never fail the tick */ }
              }
            } catch { /* observer errors never fail the tick */ }
          }
        }
      }
      samples.push(Object.freeze({
        jobId: entry.jobId,
        rootPid: entry.rootPid,
        found: aggregate.found,
        processCount: aggregate.processCount,
        childCount: aggregate.childCount,
        pids: aggregate.pids,
        totalRssBytes: aggregate.totalRssBytes,
        softCapBytes: entry.softCapBytes,
        overBudget,
        killed,
        terminating: terms.stage > 0,
        ...(killError ? { killError } : {}),
      }));
    }
    const record = Object.freeze({
      ts,
      pressure: this.#budget?.pressureSample?.() ?? null,
      samples: Object.freeze(samples),
      killedJobIds: Object.freeze(killedJobIds),
    });
    this.lastSample = record;
    try { this.#onSample?.(record); } catch { /* observer errors never fail the tick */ }
    return record;
  }

  /** Start the sampling loop (unref'd by default scheduler). */
  start() {
    if (this.running) return this;
    this.#timer = this.#setIntervalFn(() => {
      this.sampleOnce().catch((error) => { this.lastError = error; });
    }, this.#intervalMs);
    this.#timer?.unref?.();
    return this;
  }

  stop() {
    if (this.#timer !== null) {
      this.#clearIntervalFn(this.#timer);
      this.#timer = null;
    }
    return this;
  }
}

export function createDarwinWatchdog(options) {
  return new DarwinWatchdog(options);
}

// -- keep-awake (caffeinate) leases ------------------------------------------

function validateArgv(argv, label) {
  if (
    !Array.isArray(argv) ||
    argv.length === 0 ||
    argv.some((part) => !isNonEmptyString(part))
  ) {
    throw new TypeError(`${label} must be a non-empty array of non-empty strings`);
  }
  return Object.freeze([...argv]);
}

/** The argv of the shared keep-awake process. */
export function caffeinateArgv(command = CAFFEINATE_ARGV) {
  return validateArgv(command, "caffeinate command");
}

function terminateHandle(raw, signal = "SIGTERM") {
  if (!raw) return;
  if (typeof raw.kill === "function") raw.kill(signal);
  else if (typeof raw.stop === "function") raw.stop(signal);
  else if (typeof raw.terminate === "function") raw.terminate(signal);
}

function defaultSpawnCaffeinate(command) {
  const child = defaultSpawn(command[0], command.slice(1), { stdio: "ignore" });
  // A missing/failing caffeinate must not crash the host process with an
  // unhandled spawn error; `close` still fires so the manager can
  // respawn while leases remain.
  child.on("error", () => {});
  return {
    pid: child.pid ?? null,
    child,
    kill: (signal) => { try { child.kill(signal); } catch { /* already gone */ } },
    onClose: (listener) => child.once("close", listener),
  };
}

/**
 * Reference-counted keep-awake lease manager. One shared caffeinate
 * handle exists only while at least one lease is live: the first
 * `acquire()` spawns it, the last lease `release()` terminates it.
 * Release is idempotent per lease, so completion, crash and cancel
 * paths racing each other release exactly once. If the caffeinate
 * process itself exits early while leases are live, it is respawned
 * so live jobs keep their keep-awake cover; the deliberate
 * termination on last-lease release (which clears the handle before
 * signalling it) never respawns.
 */
export class KeepAwakeLeaseManager {
  #spawnCaffeinate;
  #command;
  #handle = null;
  #leases = new Set();
  #seq = 0;

  constructor({ spawnCaffeinate = null, command = CAFFEINATE_ARGV } = {}) {
    if (spawnCaffeinate !== null && typeof spawnCaffeinate !== "function") {
      throw new TypeError("spawnCaffeinate must be a function when present");
    }
    this.#spawnCaffeinate = spawnCaffeinate ?? defaultSpawnCaffeinate;
    this.#command = caffeinateArgv(command);
  }

  get command() {
    return this.#command;
  }

  /** The live caffeinate handle, or null when no lease is live. */
  get handle() {
    return this.#handle;
  }

  hasHandle() {
    return this.#handle !== null;
  }

  get leaseCount() {
    return this.#leases.size;
  }

  /** Live leases as frozen `{ id, jobId }` records. */
  leases() {
    return Object.freeze([...this.#leases].map((lease) => Object.freeze({ id: lease.id, jobId: lease.jobId })));
  }

  #ensureHandle() {
    if (this.#handle) return this.#handle;
    const raw = this.#spawnCaffeinate([...this.#command]);
    if (!isObject(raw)) throw new TypeError("spawnCaffeinate must return a handle object");
    const handle = {
      pid: Number.isInteger(raw.pid) ? raw.pid : null,
      raw,
      kill: (signal = "SIGTERM") => terminateHandle(raw, signal),
      stop: (signal = "SIGTERM") => terminateHandle(raw, signal),
    };
    this.#handle = Object.freeze(handle);
    const onClose = () => {
      // Identity check distinguishes an unexpected exit (this handle
      // is still the live one) from the deliberate last-lease
      // termination in #release, which clears #handle before
      // signalling — a late close for that handle must not respawn.
      if (this.#handle !== handle) return;
      this.#handle = null;
      if (this.#leases.size === 0) return;
      try {
        this.#ensureHandle();
      } catch {
        // Respawn failed: the handle stays dropped and the next
        // acquire retries; live leases are unaffected either way.
      }
    };
    if (typeof raw.onClose === "function") raw.onClose(onClose);
    else if (typeof raw.once === "function") raw.once("close", onClose);
    else if (typeof raw.on === "function") raw.on("close", onClose);
    return this.#handle;
  }

  /**
   * Acquire a lease for `jobId` (spawning the shared caffeinate handle
   * on the first live lease). The returned lease's `release()` is
   * idempotent and terminates the handle when the last lease ends.
   */
  acquire(jobId = null) {
    this.#ensureHandle();
    this.#seq += 1;
    const lease = {
      id: this.#seq,
      jobId,
      released: false,
      release: () => this.#release(lease),
    };
    this.#leases.add(lease);
    return lease;
  }

  #release(lease) {
    if (lease.released) return false;
    lease.released = true;
    this.#leases.delete(lease);
    if (this.#leases.size === 0 && this.#handle) {
      const handle = this.#handle;
      this.#handle = null;
      try { handle.kill("SIGTERM"); } catch { /* handle is gone either way */ }
    }
    return true;
  }

  /** Release every live lease (terminating the handle). Returns the count. */
  releaseAll() {
    const live = [...this.#leases];
    for (const lease of live) lease.release();
    return live.length;
  }
}

export function createKeepAwakeLeaseManager(options) {
  return new KeepAwakeLeaseManager(options);
}

// -- child spawner -----------------------------------------------------------

/**
 * Production child spawner for the Darwin launcher: spawn the command
 * argv directly (never a shell string) in its own process group, stream
 * stdout/stderr through the callbacks when given, and settle `done`
 * with `{ exitCode, stdout, stderr }` on close. `kill(signal)` signals
 * the whole group so a job's children die with it.
 */
export function createDarwinSpawnChild({ spawn = defaultSpawn } = {}) {
  if (typeof spawn !== "function") throw new TypeError("createDarwinSpawnChild requires a spawn function");
  return function spawnChild(command, { env = null, cwd = null, onStdout = null, onStderr = null } = {}) {
    validateArgv(command, "command");
    const child = spawn(command[0], command.slice(1), {
      ...(cwd ? { cwd } : {}),
      ...(env ? { env } : {}),
      stdio: ["ignore", "pipe", "pipe"],
      detached: true,
    });
    let stdout = "";
    let stderr = "";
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
    const done = new Promise((resolvePromise, rejectPromise) => {
      child.on("error", rejectPromise);
      child.on("close", (code, closeSignal) => {
        resolvePromise(Object.freeze({
          exitCode: Number.isInteger(code) ? code : 1,
          stdout,
          stderr,
          ...(typeof closeSignal === "string" && closeSignal ? { signal: closeSignal } : {}),
        }));
      });
    });
    done.catch(() => {});
    return {
      pid: Number.isInteger(child.pid) ? child.pid : null,
      child,
      done,
      kill: (signal = "SIGTERM") => {
        try {
          if (Number.isInteger(child.pid)) process.kill(-child.pid, signal);
          else child.kill?.(signal);
          return true;
        } catch {
          try { child.kill?.(signal); return true; } catch { return false; }
        }
      },
    };
  };
}

// -- Darwin launcher ---------------------------------------------------------

/**
 * Launches worker jobs directly (no unit exists on macOS) under the
 * Darwin budget, watchdog and keep-awake lease. Launch order:
 *
 *   1. refresh memory pressure, then reserve against the budget — a
 *      paused or over-weight claim starts nothing and takes no lease,
 *   2. acquire a keep-awake lease (the shared caffeinate handle),
 *   3. spawn the command through the injected `spawnChild` (or an
 *      async `runner(argv, callbacks)` fallback, whose children have
 *      no pid to watch), track its tree with the watchdog, and return
 *      a handle whose `done` settles with the child's exit.
 *
 * The handle mirrors the Linux launcher's wait-mode handle
 * (`done`/`wait()`/`stop()`/`reservation`), so `LocalWorker`'s
 * contained-execution path drives it unchanged: abort calls `stop()`,
 * and cleanup calls `stop()` again. `done` settling — completion or
 * crash — releases the lease and untracks the tree immediately; the
 * budget reservation is freed by `stop()` after SIGTERM, escalating
 * to SIGKILL within bounded grace waits (`terminateGraceMs` each,
 * on injectable timers) so a process that ignores SIGTERM can never
 * leave cancellation pending forever. If the tree still has not
 * settled after SIGKILL's grace, `stop()` rejects and retains the
 * handle, reservation, watchdog tracking and lease for
 * reconciliation rather than reporting successful cleanup over a
 * live tree.
 * There is no
 * bare-process fallback path distinct from this spawn: the command
 * only ever runs as a tracked, leased child.
 */
export class DarwinLauncher {
  #budget;
  #spawnChild;
  #watchdog;
  #keepAwake;
  #killTree;
  #handles = new Map();
  #children = new Map();
  #leases = new Map();
  #finished = new Set();
  #overBudget = new Set();
  #stops = new Map();
  #ownsWatchdogStart;
  #terminateGraceMs;
  #setTimeoutFn;
  #clearTimeoutFn;

  constructor({
    budget,
    spawnChild = null,
    runner = null,
    sampleProcesses = null,
    killTree = defaultKillTree,
    watchdog = null,
    keepAwake = null,
    autoStartWatchdog = true,
    terminateGraceMs = DEFAULT_TERMINATE_GRACE_MS,
    setTimeoutFn = setTimeout,
    clearTimeoutFn = clearTimeout,
  } = {}) {
    if (!(budget instanceof DarwinBudget)) {
      throw new TypeError("launcher requires a DarwinBudget from createDarwinBudget");
    }
    if (spawnChild !== null && typeof spawnChild !== "function") {
      throw new TypeError("spawnChild must be a function when present");
    }
    if (runner !== null && typeof runner !== "function") {
      throw new TypeError("runner must be a function when present");
    }
    if (typeof killTree !== "function") throw new TypeError("killTree must be a function");
    if (watchdog !== null && (typeof watchdog.track !== "function" || typeof watchdog.sampleOnce !== "function")) {
      throw new TypeError("watchdog must provide track() and sampleOnce()");
    }
    if (keepAwake !== null && typeof keepAwake.acquire !== "function") {
      throw new TypeError("keepAwake must provide acquire(jobId)");
    }
    if (!isFiniteNumber(terminateGraceMs) || terminateGraceMs <= 0) {
      throw new TypeError("terminateGraceMs must be a positive finite number");
    }
    if (typeof setTimeoutFn !== "function" || typeof clearTimeoutFn !== "function") {
      throw new TypeError("launcher requires setTimeoutFn/clearTimeoutFn functions");
    }
    this.#budget = budget;
    this.#killTree = killTree;
    if (spawnChild) {
      this.#spawnChild = spawnChild;
    } else if (runner) {
      this.#spawnChild = (command, options = {}) => {
        const done = Promise.resolve()
          .then(() => runner([...command], options))
          .then((outcome) => Object.freeze({
            exitCode: Number.isInteger(outcome?.exitCode) ? outcome.exitCode
              : Number.isInteger(outcome?.code) ? outcome.code : 1,
            stdout: String(outcome?.stdout ?? ""),
            stderr: String(outcome?.stderr ?? ""),
            ...(typeof outcome?.signal === "string" && outcome.signal
              ? { signal: outcome.signal }
              : typeof outcome?.closeSignal === "string" && outcome.closeSignal
                ? { signal: outcome.closeSignal }
                : {}),
          }));
        done.catch(() => {});
        return { pid: null, done };
      };
    } else {
      this.#spawnChild = createDarwinSpawnChild();
    }
    this.#watchdog = watchdog ?? new DarwinWatchdog({
      intervalMs: budget.config.watchdogIntervalMs,
      sampleProcesses,
      killTree,
      budget,
      onOverBudget: (info) => { this.#overBudget.add(info.jobId); },
    });
    if (watchdog) {
      // A caller-supplied watchdog keeps its own listeners; subscribe
      // the launcher's so isOverBudget() reflects kills either way.
      watchdog.addOverBudgetListener?.((info) => { this.#overBudget.add(info.jobId); });
    }
    this.#keepAwake = keepAwake ?? new KeepAwakeLeaseManager();
    this.#ownsWatchdogStart = Boolean(autoStartWatchdog);
    this.#terminateGraceMs = terminateGraceMs;
    this.#setTimeoutFn = setTimeoutFn;
    this.#clearTimeoutFn = clearTimeoutFn;
  }

  get budget() {
    return this.#budget;
  }

  get watchdog() {
    return this.#watchdog;
  }

  get keepAwake() {
    return this.#keepAwake;
  }

  /** Alias matching the lease manager's role name. */
  get keepAwakeLeaseManager() {
    return this.#keepAwake;
  }

  hasHandle(jobId) {
    return this.#handles.has(jobId);
  }

  getHandle(jobId) {
    return this.#handles.get(jobId) ?? null;
  }

  /** Whether the watchdog terminated this job's tree as over-budget. */
  isOverBudget(jobId) {
    return this.#overBudget.has(jobId);
  }

  startWatchdog() {
    this.#watchdog.start();
    return this;
  }

  stopWatchdog() {
    this.#watchdog.stop();
    return this;
  }

  /** Take one watchdog sample tick now (delegates to the watchdog). */
  sampleOnce() {
    return this.#watchdog.sampleOnce();
  }

  /**
   * Free only the over-budget job's reservation and drop its handle,
   * for a reconciler that has confirmed the tree is down. Returns the
   * freed reservation, or null when the job holds none.
   */
  handleOverBudget(jobId) {
    const freed = this.#budget.freeForOverBudget(jobId);
    if (freed) {
      this.#handles.delete(jobId);
      this.#finished.delete(jobId);
      this.#children.delete(jobId);
      this.#leases.get(jobId)?.release();
      this.#leases.delete(jobId);
      this.#watchdog.untrack(jobId);
    }
    return freed;
  }

  async launch({
    jobId, weight, command, wait = true, env = null, workingDirectory = null, cwd = null,
    onStdout = null, onStderr = null, signal = null,
  } = {}) {
    validateArgv(command, "command");
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    await this.#budget.refreshPressure();
    const reservation = this.#budget.reserve({ jobId, weight });
    let lease = null;
    try {
      lease = this.#keepAwake.acquire(jobId);
      const child = await this.#spawnChild([...command], {
        env,
        cwd: workingDirectory ?? cwd,
        onStdout,
        onStderr,
        signal,
      });
      if (!isObject(child)) throw new TypeError("spawnChild must return a child handle object");
      const doneSource = child.done ?? child.promise
        ?? (typeof child.wait === "function" ? child.wait() : null);
      if (!doneSource || typeof doneSource.then !== "function") {
        throw new TypeError("spawnChild must provide a done promise (or wait()) for the child");
      }
      const pid = Number.isInteger(child.pid) ? child.pid
        : Number.isInteger(child.rootPid) ? child.rootPid : null;
      const settleCleanup = () => {
        this.#finished.add(jobId);
        try { this.#watchdog.untrack(jobId); } catch { /* already untracked by a kill */ }
        lease.release();
        this.#maybeStopWatchdog();
      };
      const done = Promise.resolve(doneSource).then(
        (res) => {
          settleCleanup();
          return Object.freeze({
            exitCode: Number.isInteger(res?.exitCode) ? res.exitCode
              : Number.isInteger(res?.code) ? res.code : 1,
            stdout: String(res?.stdout ?? ""),
            stderr: String(res?.stderr ?? ""),
            ...(typeof res?.signal === "string" && res.signal
              ? { signal: res.signal }
              : typeof res?.closeSignal === "string" && res.closeSignal
                ? { signal: res.closeSignal }
                : {}),
          });
        },
        (error) => {
          settleCleanup();
          throw error;
        },
      );
      done.catch(() => {});
      const handle = Object.freeze({
        jobId,
        weight: reservation.weight,
        units: reservation.units,
        memoryBytes: reservation.memoryBytes,
        softCapBytes: reservation.softCapBytes,
        reservation,
        pid,
        rootPid: pid,
        done,
        wait: () => done,
        stop: () => this.#stop(jobId),
        lease,
      });
      this.#handles.set(jobId, handle);
      this.#children.set(jobId, child);
      this.#leases.set(jobId, lease);
      if (pid !== null && isFiniteNumber(reservation.softCapBytes) && typeof this.#watchdog.track === "function") {
        this.#watchdog.track({ jobId, rootPid: pid, softCapBytes: reservation.softCapBytes });
      }
      if (this.#ownsWatchdogStart && typeof this.#watchdog.start === "function") {
        this.#watchdog.start();
      }
      if (signal) {
        const onAbort = () => { Promise.resolve(this.#stop(jobId)).catch(() => {}); };
        if (signal.aborted) queueMicrotask(onAbort);
        else signal.addEventListener?.("abort", onAbort, { once: true });
        const removeAbort = () => signal.removeEventListener?.("abort", onAbort);
        done.then(removeAbort, removeAbort);
      }
      return handle;
    } catch (error) {
      lease?.release();
      this.#budget.release(jobId);
      this.#maybeStopWatchdog();
      throw error;
    }
  }

  #maybeStopWatchdog() {
    if (this.#ownsWatchdogStart && this.#handles.size === 0 && typeof this.#watchdog.stop === "function") {
      // Handles stay registered until stop() frees the reservation, so
      // this only fires once the last handle is fully stopped/dropped.
      this.#watchdog.stop();
    }
  }

  async #signalTree(handle, signal) {
    const child = this.#children.get(handle.jobId);
    const pid = handle.rootPid ?? handle.pid;
    try {
      if (Number.isInteger(pid)) await this.#killTree(pid, signal, null);
      else if (child && typeof child.kill === "function") await child.kill(signal);
    } catch {
      // A failed signal (e.g. the tree is already gone) must not abort
      // escalation: the bounded waits in #terminate verify exit either way.
    }
  }

  /** Race `done` against the terminate grace. True when `done` settled first. */
  async #waitSettled(handle) {
    let timer = null;
    const timedOut = new Promise((resolvePromise) => {
      timer = this.#setTimeoutFn(() => resolvePromise(false), this.#terminateGraceMs);
    });
    const settled = Promise.resolve(handle.done).then(() => true, () => true);
    const result = await Promise.race([settled, timedOut]);
    this.#clearTimeoutFn(timer);
    return result;
  }

  /**
   * Terminate with escalation, never an unbounded wait: SIGTERM, one
   * grace period for exit, then SIGKILL and a second grace. Returns
   * true only when the child's `done` was actually observed settled.
   * False after both bounded graces means a live tree remains: the
   * caller must surface a failed stop and retain containment for
   * reconciliation instead of reporting successful cleanup over a
   * running process.
   */
  async #terminate(handle) {
    await this.#signalTree(handle, "SIGTERM");
    if (await this.#waitSettled(handle)) return true;
    await this.#signalTree(handle, "SIGKILL");
    return this.#waitSettled(handle);
  }

  #stop(jobId) {
    const inflight = this.#stops.get(jobId);
    if (inflight) return inflight;
    const handle = this.#handles.get(jobId);
    if (!handle) return Promise.resolve(false);
    const stopping = (async () => {
      let terminated;
      if (!this.#finished.has(jobId)) {
        // Bounded escalation only: #terminate returns once the tree
        // settles or both graces expire. Never await `done` unbounded
        // here — a SIGKILL-resistant process would hang stop() forever.
        terminated = await this.#terminate(handle);
      } else {
        await handle.done.catch(() => {});
        terminated = true;
      }
      if (!terminated) {
        // Still alive after SIGKILL's grace: fail the stop and retain
        // the handle, reservation, watchdog tracking and keep-awake
        // lease so LocalWorker withholds completion and a reconciler
        // (or a retried stop) can finish the job. Clearing only the
        // inflight-stop slot keeps a later stop() retryable.
        this.#stops.delete(jobId);
        throw new TypeError(
          `failed to stop job ${jobId}: process tree still running after SIGTERM/SIGKILL grace; containment retained for reconciliation`,
        );
      }
      this.#handles.delete(jobId);
      this.#finished.delete(jobId);
      this.#children.delete(jobId);
      this.#leases.get(jobId)?.release();
      this.#leases.delete(jobId);
      try { this.#watchdog.untrack(jobId); } catch { /* already untracked */ }
      this.#budget.release(jobId);
      this.#stops.delete(jobId);
      this.#maybeStopWatchdog();
      return true;
    })();
    this.#stops.set(jobId, stopping);
    stopping.catch(() => {});
    return stopping;
  }
}

export function createDarwinLauncher(options) {
  return new DarwinLauncher(options);
}
