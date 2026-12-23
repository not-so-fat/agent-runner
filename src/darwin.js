// Darwin worker lifecycle, memory pressure telemetry and keep-awake leases.
import { spawn as defaultSpawn } from "node:child_process";

import {
  createSpawnRunner,
} from "./linux-budget.js";

export const DEFAULT_PRESSURE_INTERVAL_MS = 2_000;
/** Grace after SIGTERM (and again after SIGKILL) before `stop()` escalates/gives up. */
export const DEFAULT_TERMINATE_GRACE_MS = 5_000;
export const PRESSURE_LEVELS = Object.freeze(["normal", "warn", "critical"]);
export const DEFAULT_WARN_BELOW_FREE_PERCENT = 25;
export const DEFAULT_CRITICAL_BELOW_FREE_PERCENT = 10;
export const CAFFEINATE_ARGV = Object.freeze(["caffeinate", "-dimsu"]);
export const MEMORY_PRESSURE_ARGV = Object.freeze(["memory_pressure"]);

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);
const isThenable = (v) => v !== null && (typeof v === "object" || typeof v === "function") && typeof v.then === "function";
const result = (errors) => (errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] });
const fail = (errors) => new TypeError(errors.join("; "));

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

export function resolveDarwinBudgetConfig(config = {}) {
  if (!isObject(config)) throw new TypeError("darwin budget config must be an object");
  const resolved = {
    pressureIntervalMs: config.pressureIntervalMs ?? DEFAULT_PRESSURE_INTERVAL_MS,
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
  if (!isFiniteNumber(c.pressureIntervalMs) || c.pressureIntervalMs <= 0) {
    errors.push("pressureIntervalMs must be a positive finite number");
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
   * drive the sync admission checks: the launcher refresh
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

  /** Record a pressure sample (launcher feeds). Throws on junk. */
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

  reserve({ jobId } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (this.#reservations.has(jobId)) {
      throw new TypeError(`refused claim: job ${jobId} already holds a reservation`);
    }
    this.#seq += 1;
    const reservation = Object.freeze({
      jobId,
      seq: this.#seq,
    });
    this.#reservations.set(jobId, reservation);
    return reservation;
  }

  /** Free a reservation (normal completion/stop). Returns it, or null. */
  release(jobId) {
    const reservation = this.#reservations.get(jobId);
    if (!reservation) return null;
    this.#reservations.delete(jobId);
    return Object.freeze({ ...reservation, reason: "released" });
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

}

export function createDarwinBudget(config, options) {
  return new DarwinBudget(config, options);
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

export class DarwinLauncher {
  #budget;
  #spawnChild;
  #keepAwake;
  #killTree;
  #handles = new Map();
  #children = new Map();
  #leases = new Map();
  #finished = new Set();
  #stops = new Map();
  #terminateGraceMs;
  #setTimeoutFn;
  #clearTimeoutFn;

  constructor({
    budget,
    spawnChild = null,
    runner = null,
    killTree = defaultKillTree,
    keepAwake = null,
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
    this.#keepAwake = keepAwake ?? new KeepAwakeLeaseManager();
    this.#terminateGraceMs = terminateGraceMs;
    this.#setTimeoutFn = setTimeoutFn;
    this.#clearTimeoutFn = clearTimeoutFn;
  }

  get budget() {
    return this.#budget;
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

  async launch({
    jobId, command, wait = true, env = null, workingDirectory = null, cwd = null,
    onStdout = null, onStderr = null, signal = null,
  } = {}) {
    validateArgv(command, "command");
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    await this.#budget.refreshPressure();
    const reservation = this.#budget.reserve({ jobId });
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
        lease.release();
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
      throw error;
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
        // the handle, reservation, and keep-awake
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
      this.#budget.release(jobId);
      this.#stops.delete(jobId);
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
