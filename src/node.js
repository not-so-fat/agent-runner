// Worker node descriptor and lifecycle.
//
// Creating a node starts nothing. `start()` opts into an optional
// unref'd heartbeat timer: with an `onHeartbeat` callback and no explicit
// `intervalMs` it beats every 15s (HEARTBEAT_INTERVAL_MS); an explicit
// `intervalMs: 0` disables the timer, and `stop()` clears it. The
// heartbeat payload carries the pull-node snapshot (OS, labels, free
// CPU/RAM/slots, load, CLI login/account, capacity, running jobs) for
// whichever fields were configured; unset fields are omitted.

import { existsSync, mkdirSync, mkdtempSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, sep } from "node:path";

import {
  createHeartbeatMessage,
  createMessage,
  createNodeHeartbeat,
  MESSAGE_TYPES,
  PROTOCOL_ID,
  TERMINAL_JOB_STATUSES,
} from "./protocol.js";
import { WEIGHT_UNITS, unitNameForJobId, unitsForWeight } from "./linux-budget.js";

/** Default heartbeat cadence for worker nodes (15s). */
export const HEARTBEAT_INTERVAL_MS = 15_000;

export class Node {
  #now;
  #idGenerator;
  #budget = null;
  #timer = null;

  constructor({
    id = "node-1", capabilities = [], now = Date.now, idGenerator,
    os, labels, capacity, freeCpu, freeRamMb, freeSlots, load,
    cliLogin, cliAccount, runningJobIds = [], budget,
  } = {}) {
    if (typeof id !== "string" || id.length === 0) {
      throw new TypeError("node id must be a non-empty string");
    }
    if (
      budget !== undefined &&
      (budget === null ||
        typeof budget.capacitySnapshot !== "function" ||
        typeof budget.runningJobIds !== "function")
    ) {
      throw new TypeError("budget must be a LinuxBudget (capacitySnapshot/runningJobIds)");
    }
    this.id = id;
    this.capabilities = [...capabilities];
    this.running = false;
    this.os = os;
    this.labels = labels === undefined ? undefined : { ...labels };
    this.capacity = capacity === undefined ? undefined : { ...capacity };
    this.freeCpu = freeCpu;
    this.freeRamMb = freeRamMb;
    this.freeSlots = freeSlots;
    this.load = load;
    this.cliLogin = cliLogin;
    this.cliAccount = cliAccount;
    this.runningJobIds = [...runningJobIds];
    this.#now = now;
    this.#idGenerator = idGenerator;
    this.#budget = budget ?? null;
  }

  describe() {
    const described = {
      id: this.id,
      capabilities: [...this.capabilities],
      protocol: PROTOCOL_ID,
      running: this.running,
    };
    if (this.os !== undefined) described.os = this.os;
    if (this.labels !== undefined) described.labels = { ...this.labels };
    return described;
  }

  hello() {
    return createMessage(MESSAGE_TYPES.NODE_HELLO, this.describe(), {
      now: this.#now,
      idGenerator: this.#idGenerator,
    });
  }

  /** Heartbeat payload: nodeId/ts plus every configured snapshot field. */
  heartbeatPayload() {
    const payload = { nodeId: this.id, ts: this.#now() };
    if (this.capacity !== undefined) payload.capacity = { ...this.capacity };
    payload.runningJobIds = [...this.runningJobIds];
    if (this.os !== undefined) payload.os = this.os;
    if (this.labels !== undefined) payload.labels = { ...this.labels };
    if (this.freeCpu !== undefined) payload.freeCpu = this.freeCpu;
    if (this.freeRamMb !== undefined) payload.freeRamMb = this.freeRamMb;
    if (this.freeSlots !== undefined) payload.freeSlots = this.freeSlots;
    if (this.load !== undefined) payload.load = this.load;
    if (this.cliLogin !== undefined) payload.cliLogin = this.cliLogin;
    if (this.cliAccount !== undefined) payload.cliAccount = this.cliAccount;
    return payload;
  }

  setRunningJobIds(jobIds) {
    this.runningJobIds = [...(jobIds ?? [])];
    return this;
  }

  heartbeat() {
    // With a Linux budget attached, advertise the residual fit (protocol
    // capacity plus which weights still fit) and the reserved jobs. The
    // payload is built through the frozen v1 heartbeat contract, so it
    // carries `contractVersion` and every required field a v1 consumer
    // validates — a bare generic payload would be rejected there.
    if (this.#budget) {
      const ts = this.#now();
      const payload = createNodeHeartbeat(
        {
          nodeId: this.id,
          ts,
          capacity: this.#budget.capacitySnapshot(),
          runningJobIds: this.#budget.runningJobIds(),
        },
        { now: () => ts },
      );
      return createHeartbeatMessage(payload, {
        now: () => ts,
        idGenerator: this.#idGenerator,
      });
    }
    return createMessage(
      MESSAGE_TYPES.NODE_HEARTBEAT,
      this.heartbeatPayload(),
      { now: this.#now, idGenerator: this.#idGenerator },
    );
  }

  start({ intervalMs, onHeartbeat } = {}) {
    if (this.running) return this;
    this.running = true;
    const every = intervalMs ?? (typeof onHeartbeat === "function" ? HEARTBEAT_INTERVAL_MS : 0);
    if (every > 0 && typeof onHeartbeat === "function") {
      this.#timer = setInterval(() => onHeartbeat(this.heartbeat()), every);
      this.#timer.unref?.();
    }
    return this;
  }

  stop() {
    this.running = false;
    if (this.#timer !== null) {
      clearInterval(this.#timer);
      this.#timer = null;
    }
    return this;
  }
}

export function createNode(options) {
  return new Node(options);
}

// ---------------------------------------------------------------------------
// LocalWorker: one local pull worker from claim through cleanup.
//
// A run claims outbound work through a PullNode (identity-bound heartbeat
// and claim), resolves the job workspace (an authorized local root, else an
// isolated per-run scratch directory), writes a per-run grant file beside
// the scratch dir, reserves containment (LinuxBudget ledger, or a unit
// launcher that reserves), and launches through a launch adapter with a
// per-run LEXICON_ACTOR env identity. Parsed adapter events stream to the
// dispatcher as sequenced log events under the claim fence; a dispatcher
// cancel (polled readback) or a local `cancel()` aborts the adapter run,
// which terminates the child process tree. Events flush before cleanup,
// cleanup (unit stop/release, grant-file and scratch removal) always lands
// before the single fenced completion, and the adapter session id is
// preserved as resume data on the outcome. `drain()` rejects new claims
// locally and at the dispatcher while the current run finishes normally.

export const LEXICON_ACTOR_ENV = "LEXICON_ACTOR";

export class WorkerError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "WorkerError";
    this.code = code;
  }
}

/** Per-run lexicon actor identity for a claimed job. */
export function actorForJob(job, claim = {}) {
  const owner = job?.owner?.id ?? job?.accountId ?? "unknown";
  return `${owner}:${claim.jobId ?? job?.id ?? "unknown"}`;
}

/** Map a job weight (named, unit count, or arbitrary number) to a budget weight. */
export function budgetWeightFor(weight) {
  try {
    const units = unitsForWeight(weight);
    return Object.keys(WEIGHT_UNITS).find((name) => WEIGHT_UNITS[name] === units);
  } catch {
    if (typeof weight === "number" && Number.isFinite(weight) && weight > 0) {
      return weight <= 1 ? "light" : weight <= 2 ? "standard" : "heavy";
    }
    return "standard";
  }
}

const TERMINAL_STATUSES = new Set(TERMINAL_JOB_STATUSES);
const STALE_CODES = new Set(["already_terminal", "stale_fence"]);

function isAuthorizedWorkspace(candidate, roots) {
  if (typeof candidate !== "string" || candidate.length === 0) return false;
  const target = resolve(candidate);
  return roots.some((root) => target === root || target.startsWith(root + sep));
}

export class LocalWorker {
  #pull;
  #adapter;
  #dispatcher;
  #budget;
  #launcher;
  #workspaces;
  #scratchRoot;
  #deck;
  #skillServers;
  #grantReferences;
  #grantRefOption;
  #actorForJob;
  #setIntervalFn;
  #clearIntervalFn;
  #cancelPollMs;
  #resultFileName;
  #active = new Map();
  lastHeartbeatError = null;

  constructor({
    pullNode, adapter, dispatcher = null, budget = null, launcher = null,
    workspaces = [], scratchRoot = tmpdir(), deck, skillServers = [],
    grantReferences = {}, grantRef, actorForJob: actorFn,
    setIntervalFn = setInterval, clearIntervalFn = clearInterval,
    cancelPollMs = 1_000, resultFileName = "result.json",
  } = {}) {
    for (const method of ["claimNext", "heartbeatNow", "complete", "appendLog", "appendArtifact"]) {
      if (typeof pullNode?.[method] !== "function") {
        throw new TypeError(`LocalWorker requires a pullNode with ${method}() (see createPullNode)`);
      }
    }
    if (typeof adapter?.run !== "function") {
      throw new TypeError("LocalWorker requires an adapter with run(spec, options)");
    }
    if (budget !== null && (typeof budget.reserve !== "function" || typeof budget.release !== "function")) {
      throw new TypeError("budget must be a LinuxBudget (reserve/release)");
    }
    if (launcher !== null && typeof launcher.launch !== "function") {
      throw new TypeError("launcher must provide launch({ jobId, weight, command })");
    }
    this.#pull = pullNode;
    this.#adapter = adapter;
    this.#dispatcher = dispatcher;
    this.#budget = budget;
    this.#launcher = launcher;
    this.#workspaces = workspaces.map((root) => resolve(root));
    this.#scratchRoot = scratchRoot;
    this.#deck = deck;
    this.#skillServers = [...skillServers];
    this.#grantReferences = { ...grantReferences };
    this.#grantRefOption = grantRef;
    this.#actorForJob = typeof actorFn === "function" ? actorFn : actorForJob;
    this.#setIntervalFn = setIntervalFn;
    this.#clearIntervalFn = clearIntervalFn;
    this.#cancelPollMs = cancelPollMs;
    this.#resultFileName = resultFileName;
    this.draining = false;
  }

  get nodeId() { return this.#pull.nodeId; }
  get runningJobIds() {
    return typeof this.#pull.runningJobIds === "function"
      ? this.#pull.runningJobIds
      : this.#pull.runningJobIds ?? [];
  }

  start() {
    this.#pull.start();
    return this;
  }

  stop() {
    this.#pull.stop();
    return this;
  }

  async heartbeatNow() {
    try {
      const record = await this.#pull.heartbeatNow();
      this.lastHeartbeatError = null;
      return record;
    } catch (error) {
      this.lastHeartbeatError = error;
      throw error;
    }
  }

  /** Drain locally and at the dispatcher; the current run still finishes. */
  async drain() {
    this.draining = true;
    if (typeof this.#pull.drain === "function") return this.#pull.drain();
    return { nodeId: this.nodeId, draining: true };
  }

  async undrain() {
    this.draining = false;
    if (typeof this.#pull.undrain === "function") return this.#pull.undrain();
    return { nodeId: this.nodeId, draining: false };
  }

  /** Local cancel for an active run: aborts its adapter launch. */
  cancel(jobId) {
    const controller = this.#active.get(jobId);
    if (!controller) return false;
    controller.abort();
    return true;
  }

  claimNext() {
    if (this.draining) {
      throw new WorkerError("node_unavailable", `node ${this.nodeId} is draining; it accepts no new claims`);
    }
    return this.#pull.claimNext();
  }

  /** Claim and run one job; null when no work is claimable right now. */
  async runNext(options = {}) {
    let claim;
    try {
      claim = await this.claimNext();
    } catch (error) {
      if (error?.code === "node_unavailable") return null;
      throw error;
    }
    if (!claim) return null;
    return this.runClaimed(claim, options);
  }

  #grantRefFor(job) {
    if (job?.grantId && this.#grantReferences[job.grantId]) return this.#grantReferences[job.grantId];
    return typeof this.#grantRefOption === "function"
      ? this.#grantRefOption(job)
      : this.#grantRefOption;
  }

  async #readbackStatus(job, claim) {
    if (!this.#dispatcher || typeof this.#dispatcher.status !== "function") return null;
    const ownerId = job?.owner?.id ?? claim?.ownerId ?? null;
    if (!ownerId) return null;
    try {
      const record = await this.#dispatcher.status({ principal: { ownerId }, jobId: claim.jobId });
      return record?.status ?? record?.snapshot?.status ?? null;
    } catch {
      return null;
    }
  }

  /**
   * Run one claimed job from launch through cleanup and its single fenced
   * completion. Resolves with the outcome (never rejects for adapter,
   * cancel, or stale-fence failures — those are outcome data).
   */
  async runClaimed(claim, { signal, onEvent } = {}) {
    const jobId = claim.jobId;
    const job = claim.job ?? {};
    const fence = {
      jobId,
      attemptId: claim.attemptId ?? null,
      fencingToken: claim.fencingToken ?? null,
    };
    const controller = new AbortController();
    this.#active.set(jobId, controller);
    const onCallerAbort = () => controller.abort();
    signal?.addEventListener?.("abort", onCallerAbort, { once: true });

    mkdirSync(this.#scratchRoot, { recursive: true });
    const runDir = mkdtempSync(join(this.#scratchRoot, "agent-runner-run-"));
    const grantFile = join(runDir, "grant.json");
    const authorized = isAuthorizedWorkspace(job.workspace?.path, this.#workspaces);
    const workspaceRoot = authorized ? resolve(job.workspace.path) : runDir;
    const actor = this.#actorForJob(job, claim);
    const grantRef = this.#grantRefFor(job);
    const weight = budgetWeightFor(job.weight);
    const outcome = {
      jobId,
      status: "failed",
      intendedStatus: "failed",
      reason: null,
      exitCode: null,
      actor,
      workspaceRoot,
      isolatedWorkspace: !authorized,
      scratchDir: runDir,
      grantFile,
      grantFileRemoved: false,
      unitName: unitNameForJobId(jobId),
      weight,
      sessionId: null,
      resumeId: null,
      eventsAppended: 0,
      artifactRefs: [],
      unitReleased: false,
      completedAfterCleanup: false,
      aborted: false,
      appendErrors: [],
      cleanupErrors: [],
      completionError: null,
      heartbeatError: null,
    };

    let handle = null;
    let reservation = null;
    let status = "failed";
    let reason = null;
    let exitCode = 1;
    let runResult = null;
    let sessionId = null;

    try {
      if (authorized) mkdirSync(workspaceRoot, { recursive: true });
      writeFileSync(grantFile, `${JSON.stringify({
        jobId, grantId: job.grantId ?? null, grantRef: grantRef ?? null,
        actor, deckId: job.deckId ?? null, workspaceRoot, scratchDir: runDir,
      })}\n`);
    } catch (error) {
      reason = `run setup failed: ${error?.message ?? String(error)}`;
    }

    if (reason === null) {
      try {
        await this.heartbeatNow();
      } catch (error) {
        outcome.heartbeatError = error?.message ?? String(error);
      }
    }

    let spec = null;
    if (reason === null) {
      try {
        spec = {
          runtime: this.#adapter.runtime,
          prompt: job.prompt,
          mode: job.mode ?? "readonly",
          model: job.model,
          resumeId: job.resumeAffinity ?? undefined,
          workspaceRoot,
          scratchDir: runDir,
          deckId: job.deckId,
          grantRef,
          deck: this.#deck
            ? { ...this.#deck, deckId: this.#deck.deckId ?? job.deckId }
            : undefined,
          extraMcpServers: this.#skillServers.length ? [...this.#skillServers] : undefined,
          env: { [LEXICON_ACTOR_ENV]: actor },
        };
        const plan = typeof this.#adapter.buildLaunch === "function"
          ? this.#adapter.buildLaunch(spec)
          : null;
        if (this.#launcher) {
          handle = await this.#launcher.launch({
            jobId, weight, command: plan?.argv ?? [this.#adapter.binary ?? this.#adapter.runtime],
          });
          reservation = handle?.reservation ?? null;
        } else if (this.#budget) {
          reservation = this.#budget.reserve({ jobId, weight });
        }
      } catch (error) {
        reason = `run setup failed: ${error?.message ?? String(error)}`;
      }
    }
    outcome.reservation = reservation;

    if (reason === null) {
      let eventChain = Promise.resolve();
      let seen = 0;
      const queueEvent = (event) => {
        seen += 1;
        if (!sessionId && event?.sessionId) sessionId = event.sessionId;
        try { onEvent?.(event); } catch { /* observer errors never fail the run */ }
        eventChain = eventChain.then(async () => {
          try {
            await this.#pull.appendLog({
              ...fence,
              stream: event?.kind === "error" ? "stderr" : "stdout",
              text: JSON.stringify(event),
            });
            outcome.eventsAppended += 1;
          } catch (error) {
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
        });
        return eventChain;
      };

      // Dispatcher-cancel propagation: poll the fenced job's status and
      // abort the launch once the dispatcher commits a terminal state.
      let pollTimer = null;
      if (this.#dispatcher && this.#cancelPollMs > 0) {
        pollTimer = this.#setIntervalFn(async () => {
          const current = await this.#readbackStatus(job, claim);
          if (current && TERMINAL_STATUSES.has(current)) controller.abort();
        }, this.#cancelPollMs);
        pollTimer?.unref?.();
      }

      let runError = null;
      try {
        runResult = await this.#adapter.run(spec, { signal: controller.signal, onEvent: queueEvent });
      } catch (error) {
        runError = error;
      } finally {
        if (pollTimer !== null) this.#clearIntervalFn(pollTimer);
      }

      // Flush: append any events the adapter returned without streaming,
      // then settle every queued sequenced append before cleanup.
      if (Array.isArray(runResult?.events)) {
        for (const event of runResult.events.slice(seen)) queueEvent(event);
      }
      await eventChain;

      const aborted = controller.signal.aborted || Boolean(runResult?.aborted);
      outcome.aborted = aborted;
      if (!sessionId && runResult?.sessionId) sessionId = runResult.sessionId;
      if (aborted) {
        status = "canceled";
        reason = "canceled";
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 130;
      } else if (runError) {
        status = "failed";
        reason = (runError?.message ?? String(runError)).slice(0, 500);
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 1;
      } else if (runResult?.exitCode === 0) {
        status = "completed";
        reason = null;
        exitCode = 0;
      } else {
        status = "failed";
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 1;
        reason = `adapter exited ${exitCode}`;
      }

      if (status === "completed") {
        const resultPath = join(workspaceRoot, this.#resultFileName);
        if (existsSync(resultPath)) {
          try {
            const info = statSync(resultPath);
            await this.#pull.appendArtifact({
              ...fence, artifactRef: resultPath, mediaType: "application/json", sizeBytes: info.size,
            });
            outcome.artifactRefs = [resultPath];
          } catch (error) {
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
        }
      }
    }

    outcome.sessionId = sessionId;
    outcome.resumeId = sessionId;
    outcome.intendedStatus = status;
    outcome.reason = reason;
    outcome.exitCode = exitCode;

    // Cleanup, always before completion: stop/release the containment
    // unit, then remove the grant file and the per-run scratch directory.
    try {
      if (handle && typeof handle.stop === "function") await handle.stop();
      else if (this.#budget && reservation) this.#budget.release(jobId);
    } catch (error) {
      outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
    }
    outcome.unitReleased = this.#budget
      ? !this.#budget.has(jobId)
      : Boolean(handle && outcome.cleanupErrors.length === 0);
    try { rmSync(grantFile, { force: true }); } catch (error) {
      outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
    }
    outcome.grantFileRemoved = !existsSync(grantFile);
    try { rmSync(runDir, { recursive: true, force: true }); } catch (error) {
      outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
    }

    // The single fenced completion lands only after cleanup. A dispatcher
    // cancel that already committed wins: the stale completion is absorbed
    // and the committed terminal status is read back, never duplicated.
    outcome.completedAfterCleanup = true;
    try {
      const record = await this.#pull.complete({ ...fence, status, reason, exitCode, artifactRefs: outcome.artifactRefs });
      outcome.status = record?.status ?? status;
      outcome.seq = record?.seq ?? record?.lastSeq ?? null;
      outcome.cursor = record?.snapshot?.cursor ?? null;
    } catch (error) {
      outcome.completionError = { code: error?.code ?? "error", message: error?.message ?? String(error) };
      if (STALE_CODES.has(error?.code)) {
        outcome.terminalDeduplicated = true;
        outcome.status = (await this.#readbackStatus(job, claim)) ?? status;
      }
    } finally {
      this.#pull.forgetRunning?.(jobId);
      signal?.removeEventListener?.("abort", onCallerAbort);
      this.#active.delete(jobId);
    }
    return outcome;
  }
}

export function createLocalWorker(options) {
  return new LocalWorker(options);
}
