// Worker node descriptor and lifecycle.
//
// Creating a node starts nothing. `start()` opts into an optional
// unref'd heartbeat timer: with an `onHeartbeat` callback and no explicit
// `intervalMs` it beats every 15s (HEARTBEAT_INTERVAL_MS); an explicit
// `intervalMs: 0` disables the timer, and `stop()` clears it. The
// heartbeat payload carries the pull-node snapshot (OS, labels, free
// CPU/RAM/slots, load, CLI login/account, running jobs) for
// whichever fields were configured; unset fields are omitted.

import { createHash } from "node:crypto";
import { appendFileSync, closeSync, existsSync, lstatSync, mkdirSync, mkdtempSync, openSync, readFileSync, readlinkSync, realpathSync, rmSync, statSync, writeFileSync, writeSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve, sep } from "node:path";

import {
  createHeartbeatMessage,
  createMessage,
  createNodeHeartbeat,
  MESSAGE_TYPES,
  PROTOCOL_ID,
  TERMINAL_JOB_STATUSES,
} from "./protocol.js";
import { unitNameForJobId } from "./linux-budget.js";
import { extractAgentResultBlock, finalAssistantTextFromEvents, sanitizeRuntimeCapabilities } from "./adapters.js";
import { RESULT_KIND, TRANSCRIPT_KIND } from "./private-features.js";
import { USAGE_LIMIT_DEFAULT_BACKOFF_MS, USAGE_LIMIT_FAILURE_CODE, buildFailure, lastFailureLine, lastStructuredErrorText, parseUsageLimitReset, runtimeAuthFailureLine, usageLimitFromStructuredText, usageLimitFromText } from "./failure.js";
import { WorkspaceError } from "./workspace.js";
import { claimRepositoryCredential } from "./repository-credentials.js";
import { claimDeckKey } from "./private-features.js";
import { shortLoginFingerprint } from "./usage-caps.js";
import {
  createLocalAdmissionGate,
  evaluateHeadroom,
  projectHeadroomSample,
  resolveHeadroomLimits,
} from "./headroom.js";

/** Default heartbeat cadence for worker nodes (15s). */
export const HEARTBEAT_INTERVAL_MS = 15_000;

export class Node {
  #now;
  #idGenerator;
  #budget = null;
  #timer = null;

  constructor({
    id = "node-1", capabilities = [], now = Date.now, idGenerator,
    os, labels, freeCpu, freeRamMb, freeSlots, load,
    cliLogin, cliAccount, runningJobIds = [], budget, runtimeCapabilities,
  } = {}) {
    if (typeof id !== "string" || id.length === 0) {
      throw new TypeError("node id must be a non-empty string");
    }
    if (
      budget !== undefined &&
      (budget === null ||
        typeof budget.runningJobIds !== "function")
    ) {
      throw new TypeError("budget must provide runningJobIds() (see LinuxBudget/DarwinBudget)");
    }
    this.id = id;
    this.capabilities = [...capabilities];
    this.running = false;
    this.os = os;
    this.labels = labels === undefined ? undefined : { ...labels };
    this.freeCpu = freeCpu;
    this.freeRamMb = freeRamMb;
    this.freeSlots = freeSlots;
    this.load = load;
    this.cliLogin = cliLogin;
    this.cliAccount = cliAccount;
    this.runtimeCapabilities = sanitizeRuntimeCapabilities(runtimeCapabilities);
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
    if (this.runtimeCapabilities !== null) described.runtimeCapabilities = this.runtimeCapabilities;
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
    payload.runningJobIds = [...this.runningJobIds];
    if (this.os !== undefined) payload.os = this.os;
    if (this.labels !== undefined) payload.labels = { ...this.labels };
    if (this.freeCpu !== undefined) payload.freeCpu = this.freeCpu;
    if (this.freeRamMb !== undefined) payload.freeRamMb = this.freeRamMb;
    if (this.freeSlots !== undefined) payload.freeSlots = this.freeSlots;
    if (this.load !== undefined) payload.load = this.load;
    if (this.cliLogin !== undefined) payload.cliLogin = this.cliLogin;
    if (this.cliAccount !== undefined) payload.cliAccount = this.cliAccount;
    if (this.runtimeCapabilities !== null) payload.runtimeCapabilities = this.runtimeCapabilities;
    return payload;
  }

  setRunningJobIds(jobIds) {
    this.runningJobIds = [...(jobIds ?? [])];
    return this;
  }

  heartbeat() {
    if (this.#budget) {
      const ts = this.#now();
      const payload = createNodeHeartbeat(
        {
          nodeId: this.id,
          ts,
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
// and claim), resolves the job workspace (an authorized local root —
// canonicalized so symlinks cannot escape it — else an isolated per-run
// scratch directory) — or, with a `workspacePreparer`, a disposable
// GitHub checkout prepared with a per-run repository credential (see
// src/workspace.js; preparation failure completes the job with the
// named workspace error and never falls back to a local workspace or
// an owner credential) — writes a per-run grant file beside the scratch dir,
// reserves containment, and launches through a launch adapter with a
// per-run LEXICON_ACTOR env identity. With a unit launcher the adapter's
// single spawn runs inside the transient unit (the launcher's `done`
// settles with the unit's exit); without one, a budget reservation stands
// in for containment. Parsed adapter events stream to the
// dispatcher as sequenced log events under the claim fence; a dispatcher
// cancel (polled readback) or a local `cancel()` aborts the adapter run,
// which terminates the child process tree. Events flush before cleanup,
// cleanup (unit stop/release, grant-file and scratch removal) always lands
// before the single fenced completion — and if the unit stop persistently
// fails, completion is withheld (running claim and reservation retained
// for reconciliation) rather than completing over a live unit. The
// adapter session id is
// preserved as resume data on the outcome. `drain()` rejects new claims
// locally and at the dispatcher while the current run finishes normally.
//
// With an opt-in fenced outbox (`outbox`, private/outbox.js) the submitted
// result path — `join(workspaceRoot, resultFileName)`, exactly as
// resolved without an outbox and byte-for-byte, brief wording untouched —
// plus a separate sequenced transcript of the streamed adapter events
// are staged into the isolated outbox under the claim fence (and
// announced as sequenced artifact events) before cleanup removes the
// scratch dir. The dispatcher then publishes the staged bundle through
// its pre-terminal hook: the bundle is prepared before the terminal
// commit, its callback row starts held beside the recovery descriptor,
// and publication + activation complete before the callback can ever
// dispatch (`createOutboxPreTerminalHook`). A
// completed run whose required result is missing, unreadable, a
// symlink, or otherwise unstagenable surfaces as a failed completion
// instead of a silent success; staged partials remain inspectable in
// the outbox. Without an outbox the legacy artifact behaviour below is
// byte-for-byte unchanged.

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
  const owner = claim?.ownerId ?? "unknown";
  return `${owner}:${claim.jobId ?? job?.id ?? "unknown"}`;
}

// Worker result outcomes (contract/agent-result.md): the `outcome`
// field of the fenced `agent-result` JSON block (schema
// `agent-result/1`) the worker writes at the job's `result.path`.
// Completion for a job carrying `result` is decided by this outcome
// read on the node that ran it — never by the CLI exit code alone.
export const AGENT_RESULT_OUTCOMES = Object.freeze(["done", "partial", "blocked", "failed"]);
const AGENT_RESULT_OUTCOME_SET = new Set(AGENT_RESULT_OUTCOMES);

/**
 * Parse the outcome/summary pair from result-file text. Runner reads
 * `outcome` and `summary` and nothing else from the file. Returns
 * `{ outcome, summary }` when a fenced ```agent-result block carries a
 * readable outcome (`done|partial|blocked|failed`), else null.
 */
export function parseAgentResult(text) {
  if (typeof text !== "string") return null;
  const match = /```agent-result[^\S\r\n]*\r?\n([\s\S]*?)```/.exec(text);
  if (!match) return null;
  let parsed;
  try { parsed = JSON.parse(match[1].trim()); } catch { return null; }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  if (!AGENT_RESULT_OUTCOME_SET.has(parsed.outcome)) return null;
  return {
    outcome: parsed.outcome,
    summary: typeof parsed.summary === "string" && parsed.summary.length > 0 ? parsed.summary : null,
  };
}

/**
 * Read the worker result at `join(workspaceRoot, resultPath)`:
 * `{ state: "missing" }` when no file is there, `{ state: "invalid" }`
 * when it exists but carries no readable outcome (or escapes the
 * workspace), else `{ state: "ok", outcome, summary, bytes, isSymlink }`.
 * `bytes` are the exact deciding bytes read here and `isSymlink`
 * records whether the final component was a symlink (which staging
 * refuses to follow); the blocked/failed publication path stages a
 * snapshot of `bytes` so a later rewrite of the file cannot change
 * what publishes (NOT-1753 repair).
 */
export function readWorkerResult(workspaceRoot, resultPath) {
  const candidate = join(workspaceRoot, resultPath);
  const canonicalWorkspace = canonicalPath(workspaceRoot);
  const canonicalResult = canonicalPath(candidate);
  if (
    canonicalWorkspace === null || canonicalResult === null
    || !(canonicalResult === canonicalWorkspace || canonicalResult.startsWith(canonicalWorkspace + sep))
  ) {
    return { state: "invalid", outcome: null, summary: null, bytes: null, isSymlink: false };
  }
  let bytes;
  try {
    bytes = readFileSync(candidate);
  } catch (error) {
    return error?.code === "ENOENT"
      ? { state: "missing", outcome: null, summary: null, bytes: null, isSymlink: false }
      : { state: "invalid", outcome: null, summary: null, bytes: null, isSymlink: false };
  }
  let isSymlink = false;
  try { isSymlink = lstatSync(candidate).isSymbolicLink(); } catch { isSymlink = true; }
  const parsed = parseAgentResult(bytes.toString("utf8"));
  // An unreadable block still leaves the worker's file: its bytes ride
  // along so the result can be returned to the owner as written.
  return parsed
    ? { state: "ok", outcome: parsed.outcome, summary: parsed.summary, bytes, isSymlink }
    : { state: "invalid", outcome: null, summary: null, bytes, isSymlink };
}

/**
 * Runner-written readonly result (NOT-1830): a readonly worker has no
 * write tool, so when its final assistant message carries a valid
 * fenced agent-result block the Runner alone writes that final message
 * verbatim to `join(workspaceRoot, resultPath)` — the file the worker
 * would have written in edit mode — and the usual read/stage/publish
 * path then applies unchanged. Returns true only when the bytes landed.
 * The destination must stay inside the canonical workspace (parent
 * symlinks included, re-checked after creating parent directories)
 * and must not be an existing symlink or directory: anything else is
 * refused (the caller fails `result_invalid` and publishes nothing)
 * rather than written through.
 */
function writeRunnerResult(workspaceRoot, resultPath, text) {
  try {
    const candidate = join(workspaceRoot, resultPath);
    const canonicalWorkspace = canonicalPath(workspaceRoot);
    const canonicalResult = canonicalPath(candidate);
    if (
      canonicalWorkspace === null || canonicalResult === null
      || !(canonicalResult === canonicalWorkspace || canonicalResult.startsWith(canonicalWorkspace + sep))
    ) {
      return false;
    }
    const refuseObstruction = () => {
      try {
        const st = lstatSync(candidate);
        return st.isSymbolicLink() || st.isDirectory();
      } catch {
        return false;
      }
    };
    if (refuseObstruction()) return false;
    mkdirSync(dirname(candidate), { recursive: true });
    const canonicalParent = canonicalPath(dirname(candidate));
    if (
      canonicalParent === null
      || !(canonicalParent === canonicalWorkspace || canonicalParent.startsWith(canonicalWorkspace + sep))
    ) {
      return false;
    }
    if (refuseObstruction()) return false;
    writeFileSync(candidate, text, "utf8");
    return true;
  } catch {
    return false;
  }
}

const isNonEmptyStringValue = (v) => typeof v === "string" && v.length > 0;

const TERMINAL_STATUSES = new Set(TERMINAL_JOB_STATUSES);
const STALE_CODES = new Set(["already_terminal", "stale_fence"]);

// A memory-only refusal from an injected launcher requeues the job.
// Duplicate launches must still fail.
const MEMORY_REFUSAL_RE = /insufficient memory:|memory pressure is |no measured memory/;
const NON_MEMORY_REFUSAL_RE = /already holds a reservation/;

function refusalChain(error) {
  const chain = [];
  let current = error;
  for (let depth = 0; current && depth < 4; depth += 1) {
    chain.push(current);
    current = current.cause;
  }
  return chain;
}

/** Whether `error` is a claim refused only for insufficient memory. */
export function isMemoryOnlyRefusal(error) {
  const chain = refusalChain(error);
  const message = chain.map((e) => e?.message ?? String(e ?? "")).join("; ");
  if (NON_MEMORY_REFUSAL_RE.test(message)) return false;
  if (chain.some((e) => e?.code === "insufficient_memory")) return true;
  // A pre-launch headroom refusal (NOT-1728) is the same wait shape:
  // nothing launched, the claim releases back to queued.
  if (chain.some((e) => e?.code === "headroom_refused")) return true;
  return /refused claim/.test(message) && MEMORY_REFUSAL_RE.test(message);
}

/**
 * The queued wait reason for a memory refusal, e.g.
 * "awaiting memory: slice headroom 2000000000 bytes below the
 * 2147483648-byte floor (…)" — the budget's measured numbers, kept
 * verbatim after the refusal prefix is dropped.
 */
export function awaitingMemoryReason(error) {
  const message = String(error?.message ?? error ?? "insufficient memory");
  if (message.startsWith("awaiting headroom")) return message.slice(0, 500);
  const detail = message.replace(
    /^refused claim.*?:\s*(?=(?:insufficient memory:|memory pressure is |no measured memory))/,
    "",
  );
  const body = detail.startsWith("insufficient memory:")
    ? `awaiting memory:${detail.slice("insufficient memory:".length)}`
    : `awaiting memory: ${detail}`;
  return body.slice(0, 500);
}

/**
 * Whether `budget` currently refuses claims for memory only (fresh
 * `check()`), so a memory-waited claim should stay queued. Budgets
 * without check() cannot prove a shortfall, so they never gate.
 */
export function budgetMemoryShortfall(budget) {
  if (typeof budget?.check !== "function") return false;
  try {
    const fitting = budget.check();
    const errors = Array.isArray(fitting?.errors) ? fitting.errors : [];
    return errors.length > 0
      && errors.every((e) => MEMORY_REFUSAL_RE.test(String(e)) && !NON_MEMORY_REFUSAL_RE.test(String(e)));
  } catch {
    return false;
  }
}

/**
 * Canonical form of a path for containment checks: the longest existing
 * prefix is resolved with `realpath` (so symlinks in it are followed to
 * their real location) and the not-yet-existing suffix is re-appended.
 * A dangling symlink in the existing prefix is followed via its link
 * target instead of being treated as a plain missing name, so
 * `<root>/link -> <outside>` can never pass as `<root>/link`. Purely
 * lexical comparison would authorize exactly that escape.
 *
 * Symlink chains are followed iteratively with a visited set and a hop
 * budget: a cyclic link (`a -> b -> a`, or a self-link) makes `realpath`
 * fail with ELOOP and a naive recursive follow would overflow the stack
 * before the run's cleanup wiring exists. A cycle (or an over-long
 * chain) canonicalizes to null — never authorized, never a crash.
 */
const MAX_SYMLINK_HOPS = 40;

function canonicalPath(path) {
  let current = resolve(path);
  const suffix = [];
  const visited = new Set();
  for (let hops = 0; hops <= MAX_SYMLINK_HOPS; hops += 1) {
    try {
      const real = realpathSync(current);
      return suffix.length ? join(real, ...suffix.reverse()) : real;
    } catch {
      let linkStat = null;
      try { linkStat = lstatSync(current); } catch { linkStat = null; }
      if (linkStat?.isSymbolicLink()) {
        if (visited.has(current)) return null;
        visited.add(current);
        let target;
        try {
          target = resolve(dirname(current), readlinkSync(current));
        } catch {
          return null;
        }
        current = suffix.length ? join(target, ...[...suffix].reverse()) : target;
        suffix.length = 0;
        continue;
      }
      const parent = dirname(current);
      if (parent === current) return resolve(path);
      suffix.push(basename(current));
      current = parent;
    }
  }
  return null;
}

/**
 * The candidate's canonical path when it sits inside an authorized root,
 * else null. Unresolvable candidates (symlink cycles, dangling loops)
 * are unauthorized: the caller falls back to isolated scratch inside
 * the guarded run/cleanup flow instead of rejecting before cleanup.
 */
function authorizedCanonical(candidate, roots) {
  if (typeof candidate !== "string" || candidate.length === 0) return null;
  let target;
  try {
    target = canonicalPath(candidate);
  } catch {
    return null;
  }
  if (target === null) return null;
  return roots.some((root) => target === root || target.startsWith(root + sep)) ? target : null;
}

export class LocalWorker {
  #pull;
  #adapter;
  #dispatcher;
  #budget;
  #launcher;
  #workspaces;
  #workspacePreparer;
  #scratchRoot;
  #deck;
  #skillServers;
  #deckRunToken;
  #deckPreflightFor;
  #grantReferences;
  #grantRefOption;
  #actorForJob;
  #capabilityCheck;
  #onRuntimeAuthFailed;
  #onRuntimeUsageLimited;
  #loginFingerprintFor;
  #log;
  #now;
  // Runtime -> usage-limit cap record { resetAt, setAt, nodeId, login }
  // learned from a launch that ended `usage_limited` on this worker
  // (NOT-1541: `login` is the fingerprint of the client login the
  // limit was observed on). While the reset is in the future and the
  // login is unchanged the runtime is capped locally: claimNext
  // refuses and a claimed job for it is released back to the queue
  // unlaunched, so a stale dispatcher report can never re-dispatch
  // into the same exhausted quota inside the window. A login change
  // (current fingerprint differs from the record's) clears it at once.
  #cappedRuntimes = new Map();
  #setIntervalFn;
  #clearIntervalFn;
  #cancelPollMs;
  #resultFileName;
  #outbox = null;
  #active = new Map();
  // Recheck an injected memory refusal before pulling again.
  // claimNext claims nothing (the queued job keeps its awaiting-memory
  // reason instead of claim/release churn). The check re-runs on every
  // claim attempt — the node loop's poll interval and its wake on job
  // completion — so the claim retries as soon as headroom recovers.
  #waitingForMemory = null;
  // Fresh local headroom (NOT-1728): sampler + limits + the gate
  // serializing check+reserve admissions across this node's workers.
  // After a headroom release, claimNext re-evaluates the sampler on
  // every poll instead of claiming into the same refusal.
  #headroomSampler = null;
  #headroomLimits = undefined;
  #headroomFreshAfterMs = undefined;
  #admissionGate = null;
  #waitingForHeadroom = null;
  lastHeartbeatError = null;

  constructor({
    pullNode, adapter, dispatcher = null, budget = null, launcher = null,
    workspaces = [], workspacePreparer = null, scratchRoot = tmpdir(), deck, skillServers = [],
    deckRunToken = null, deckPreflightFor = null,
    grantReferences = {}, grantRef, actorForJob: actorFn,
    capabilityCheck = null, onRuntimeAuthFailed = null, onRuntimeUsageLimited = null,
    loginFingerprintFor = null, log = null,
    now = Date.now,
    setIntervalFn = setInterval, clearIntervalFn = clearInterval,
    cancelPollMs = 1_000, resultFileName = "result.json", outbox = null,
    headroomSampler = null, headroomLimits = undefined, headroomFreshAfterMs = undefined,
    admissionGate = null,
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
      throw new TypeError("budget must provide reserve()/release() (see LinuxBudget/DarwinBudget)");
    }
    if (launcher !== null && typeof launcher.launch !== "function") {
      throw new TypeError("launcher must provide launch({ jobId, command })");
    }
    if (
      outbox !== null &&
      (typeof outbox?.stage !== "function" ||
        typeof outbox?.inspect !== "function" ||
        typeof outbox?.publish !== "function")
    ) {
      throw new TypeError("outbox must be a FencedOutbox (stage/inspect/publish)");
    }
    if (headroomSampler !== null && headroomSampler !== undefined && typeof headroomSampler !== "function") {
      throw new TypeError("headroomSampler must be a function when present");
    }
    if (admissionGate !== null && admissionGate !== undefined && typeof admissionGate?.runExclusive !== "function") {
      throw new TypeError("admissionGate must provide runExclusive(fn) when present");
    }
    if (workspacePreparer !== null && typeof workspacePreparer?.prepare !== "function") {
      throw new TypeError("workspacePreparer must provide prepare(job, options) (see createWorkspacePreparer)");
    }
    if (capabilityCheck !== null && capabilityCheck !== undefined && typeof capabilityCheck !== "function") {
      throw new TypeError("capabilityCheck must be a function (spec) => check result when present");
    }
    if (onRuntimeAuthFailed !== null && onRuntimeAuthFailed !== undefined && typeof onRuntimeAuthFailed !== "function") {
      throw new TypeError("onRuntimeAuthFailed must be a function (runtime, reason) when present");
    }
    if (onRuntimeUsageLimited !== null && onRuntimeUsageLimited !== undefined && typeof onRuntimeUsageLimited !== "function") {
      throw new TypeError("onRuntimeUsageLimited must be a function (runtime, resetAt, reason) when present");
    }
    if (loginFingerprintFor !== null && loginFingerprintFor !== undefined && typeof loginFingerprintFor !== "function") {
      throw new TypeError("loginFingerprintFor must be a function (runtime) => fingerprint | null when present");
    }
    if (log !== null && log !== undefined && typeof log !== "function") {
      throw new TypeError("log must be a function (line) when present");
    }
    if (typeof now !== "function") {
      throw new TypeError("now must be a function returning ms epoch when present");
    }
    this.#pull = pullNode;
    this.#adapter = adapter;
    this.#dispatcher = dispatcher;
    this.#budget = budget;
    this.#launcher = launcher;
    // An unresolvable root (e.g. a symlink cycle) authorizes nothing:
    // fail closed by dropping it instead of throwing at construction.
    this.#workspaces = workspaces
      .map((root) => {
        try { return canonicalPath(root); } catch { return null; }
      })
      .filter((root) => root !== null);
    this.#workspacePreparer = workspacePreparer;
    this.#scratchRoot = scratchRoot;
    this.#deck = deck;
    this.#skillServers = [...skillServers];
    this.#deckRunToken = deckRunToken;
    this.#deckPreflightFor = deckPreflightFor;
    this.#grantReferences = { ...grantReferences };
    this.#grantRefOption = grantRef;
    this.#actorForJob = typeof actorFn === "function" ? actorFn : actorForJob;
    this.#capabilityCheck = typeof capabilityCheck === "function" ? capabilityCheck : null;
    this.#onRuntimeAuthFailed = typeof onRuntimeAuthFailed === "function" ? onRuntimeAuthFailed : null;
    this.#onRuntimeUsageLimited = typeof onRuntimeUsageLimited === "function" ? onRuntimeUsageLimited : null;
    this.#loginFingerprintFor = typeof loginFingerprintFor === "function" ? loginFingerprintFor : null;
    this.#log = typeof log === "function" ? log : null;
    this.#now = now;
    this.#setIntervalFn = setIntervalFn;
    this.#clearIntervalFn = clearIntervalFn;
    this.#cancelPollMs = cancelPollMs;
    this.#resultFileName = resultFileName;
    this.#outbox = outbox;
    this.#headroomSampler = typeof headroomSampler === "function" ? headroomSampler : null;
    // Validated eagerly: a bad limit fails construction, not a claim.
    this.#headroomLimits = headroomLimits !== undefined
      ? resolveHeadroomLimits({ limits: headroomLimits })
      : undefined;
    this.#headroomFreshAfterMs = headroomFreshAfterMs;
    this.#admissionGate = admissionGate ?? createLocalAdmissionGate();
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

  // The current login fingerprint for `runtime`, or null when no
  // reader is configured or none is readable. Never throws.
  #currentLogin(runtime) {
    if (this.#loginFingerprintFor === null) return null;
    try {
      const value = this.#loginFingerprintFor(runtime);
      return typeof value === "string" && value.length > 0 ? value : null;
    } catch {
      return null;
    }
  }

  // The active usage-limit cap on `runtime` at the worker clock: the
  // reset time while it is still in the future, else null (expired
  // entries are dropped — the cap lifts on its own at the reset). A
  // cap whose recorded login no longer matches the client's current
  // fingerprint is dropped here too: the limit belonged to the old
  // login, and the new login must not wait on it (NOT-1541). Either
  // fingerprint unreadable keeps the plain reset behavior.
  #activeCap(runtime) {
    if (typeof runtime !== "string" || runtime.length === 0) return null;
    const record = this.#cappedRuntimes.get(runtime);
    if (record === undefined) return null;
    const resetAt = typeof record === "number" ? record : record.resetAt;
    const login = typeof record === "number" ? null : (record.login ?? null);
    if (!(resetAt > this.#now())) {
      this.#cappedRuntimes.delete(runtime);
      return null;
    }
    if (login !== null) {
      const current = this.#currentLogin(runtime);
      if (current !== null && current !== login) {
        this.#cappedRuntimes.delete(runtime);
        try {
          this.#log?.(`usage cap on ${runtime} cleared: login changed (${shortLoginFingerprint(login)} -> ${shortLoginFingerprint(current)})`);
        } catch { /* logging never fails a claim */ }
        return null;
      }
    }
    return resetAt;
  }

  // Fresh local headroom verdict (NOT-1728): sample now and evaluate
  // against this worker's limits. The sample is forced fresh
  // (`fresh: true` bypasses any sampler cache): pressure that landed
  // since an earlier read must refuse here, at claim and again at
  // launch, instead of riding a cached healthy reading. No sampler
  // configured means no local gate (legacy doubles keep working); a
  // configured sampler that cannot produce a valid fresh sample
  // refuses — unknown resources never imply spare capacity.
  #headroomVerdict() {
    if (this.#headroomSampler === null) return { ok: true, refusalReason: null };
    let sample = null;
    try {
      sample = projectHeadroomSample(this.#headroomSampler({ runningJobIds: this.runningJobIds, fresh: true }));
    } catch {
      sample = null;
    }
    return evaluateHeadroom(sample, {
      now: this.#now,
      limits: this.#headroomLimits,
      ...(this.#headroomFreshAfterMs !== undefined ? { freshAfterMs: this.#headroomFreshAfterMs } : {}),
    });
  }

  claimNext() {
    if (this.draining) {
      throw new WorkerError("node_unavailable", `node ${this.nodeId} is draining; it accepts no new claims`);
    }
    if (this.#waitingForMemory !== null) {
      if (this.#budgetMemoryWait()) return null;
      this.#waitingForMemory = null;
    }
    if (this.#waitingForHeadroom !== null) {
      if (!this.#headroomVerdict().ok) return null;
      this.#waitingForHeadroom = null;
    }
    // Fresh resources before claim: refuse locally (claim nothing,
    // burn no attempt) while this node's own sample is beyond its
    // limits. The dispatcher re-checks the last heartbeat sample.
    if (this.#headroomSampler !== null && !this.#headroomVerdict().ok) return null;
    // This worker's runtime is inside a usage-limit window learned
    // from its own last launch: claim nothing until the reset (the
    // dispatcher's eligibility verdict says the same from the marked
    // node report; this covers the stale-report window between the
    // two).
    if (this.#activeCap(this.#adapter.runtime) !== null) return null;
    return this.#pull.claimNext();
  }

  // Whether the budget still refuses a claim for
  // memory only. Budgets without check() cannot prove recovery, so
  // they never gate: the next claim attempt re-decides at reserve time
  // (and requeues again if memory is still short).
  #budgetMemoryWait() {
    return budgetMemoryShortfall(this.#budget);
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

  #grantRefFor(job, claim = {}) {
    // A credential carried on the authenticated claim itself is scoped
    // to this run only, so concurrent runs cannot reuse each other's
    // bearer; it outranks every reusable source below (the per-grant
    // map is keyed by grantId, which jobs reuse across runs).
    for (const candidate of [
      claim?.grantRef,
      claim?.claim?.grantRef,
      claim?.grantReference,
      claim?.claim?.grantReference,
      claim?.grant?.reference,
      claim?.claim?.grant?.reference,
    ]) {
      if (isNonEmptyStringValue(candidate)) return candidate;
    }
    // The grant binding lives on the claim record (the dispatcher's
    // record column), never on the stored job.
    const claimedGrantId = claim?.grantId ?? claim?.claim?.grantId ?? null;
    if (claimedGrantId && this.#grantReferences[claimedGrantId]) return this.#grantReferences[claimedGrantId];
    return typeof this.#grantRefOption === "function"
      ? this.#grantRefOption(job)
      : this.#grantRefOption;
  }

  async #readbackStatus(job, claim) {
    if (!this.#dispatcher || typeof this.#dispatcher.status !== "function") return null;
    const ownerId = claim?.ownerId ?? null;
    if (!ownerId) return null;
    try {
      const record = await this.#dispatcher.status({ principal: { ownerId }, jobId: claim.jobId });
      return record?.status ?? record?.snapshot?.status ?? null;
    } catch {
      return null;
    }
  }

  /**
   * Deliver one job's staged input files into its prepared checkout
   * (NOT-1457): fetch each declared file through the worker's
   * dispatcher handle (`readInputFile`, the same handle for an
   * in-process dispatcher and a remote HTTP node), write it under the
   * checkout creating parent directories, and verify the received
   * size and SHA-256 against the declaration. Each delivered path is
   * appended as `/<path>` to `<checkout>/.git/info/exclude`, so the
   * delivered bytes never show in `git status` and can never be
   * committed or pushed.
   *
   * Any failure — the path already exists in the checkout, a parent
   * that is a symlink or resolves outside the checkout, a read error,
   * or a size/checksum mismatch — throws a `workspace_input_failed`
   * WorkerError naming the path, after removing every file written
   * so far (including a partly written current file). The caller
   * completes the job failed with that code, never launches the
   * client, and disposes the checkout as for any setup failure.
   *
   * A cancel arriving mid-delivery is checked between chunks (before
   * each file and before each `readInputFile` fetch, and when a fetch
   * fails under an aborted signal): it throws `workspace_aborted`
   * naming the path — after the same partial-file cleanup — instead
   * of grinding through up to 250 MiB and reporting a failure. The
   * caller maps that code to the canceled path, exactly as a
   * preparation abort is mapped.
   */
  async #deliverInputFiles({ checkoutDir, entries, claim, fence, signal }) {
    const INPUT_CHUNK_BYTES = 4_194_304;
    const written = [];
    let currentPath = entries[0]?.path ?? "unknown";
    const fail = (path, detail) =>
      new WorkerError("workspace_input_failed", `input file ${path}: ${detail}`);
    const abortedError = (path) =>
      new WorkerError("workspace_aborted", `input file ${path}: delivery canceled`);
    const throwIfAborted = (path) => {
      if (signal?.aborted) throw abortedError(path);
    };
    try {
      const canonicalCheckout = canonicalPath(checkoutDir);
      if (canonicalCheckout === null) {
        throw fail(currentPath, "the prepared checkout does not resolve to a path inside itself");
      }
      // The node identity/credential ride the dispatcher call exactly
      // as they ride every other fenced worker write (PullNode holds
      // both); a remote HTTP dispatcher handle forwards them verbatim.
      const nodeId = claim?.nodeId ?? this.#pull.nodeId ?? this.nodeId;
      const credential = this.#pull.credential ?? claim?.credential ?? undefined;
      const peerId = this.#pull.peerId ?? claim?.peerId ?? undefined;
      const readChunk = async (entry, offset, length) => {
        const args = {
          ...fence, nodeId, credential, peerId,
          sha256: entry.sha256, offset, length,
        };
        if (typeof this.#dispatcher?.readInputFile === "function") {
          return this.#dispatcher.readInputFile(args);
        }
        if (typeof this.#pull.readInputFile === "function") {
          return this.#pull.readInputFile(args);
        }
        throw new Error("the worker's dispatcher handle provides no readInputFile");
      };
      let totalBytes = 0;
      for (const entry of entries) {
        const path = entry?.path;
        currentPath = typeof path === "string" && path.length > 0 ? path : "unknown";
        throwIfAborted(currentPath);
        const segments = typeof path === "string" ? path.split("/") : [];
        const pathValid = typeof path === "string" && path.length > 0
          && !path.startsWith("/") && !path.includes("\\") && !path.includes("\0")
          && segments.length > 0
          && segments.every((seg) => /^[A-Za-z0-9._-]+$/.test(seg) && seg !== "." && seg !== "..")
          && segments[0] !== ".git"
          && typeof entry?.sha256 === "string" && /^[0-9a-f]{64}$/.test(entry.sha256)
          && Number.isInteger(entry?.sizeBytes) && entry.sizeBytes >= 0;
        if (!pathValid) {
          throw fail(currentPath, "declared path, sha256 or sizeBytes is invalid");
        }
        const target = join(checkoutDir, ...segments);
        let existing = null;
        try { existing = lstatSync(target); } catch { existing = null; }
        if (existing !== null) {
          throw fail(path, "path already exists in the checkout");
        }
        // Parent chain: no existing segment may be a symlink (or a
        // non-directory); segments are created one by one below and
        // re-checked, and the canonical parent must stay inside the
        // canonical checkout.
        const checkParents = () => {
          let dir = checkoutDir;
          const walked = [];
          for (const segment of segments.slice(0, -1)) {
            dir = join(dir, segment);
            walked.push(segment);
            let stat = null;
            try { stat = lstatSync(dir); } catch { stat = null; }
            if (stat?.isSymbolicLink()) {
              throw fail(path, `parent directory ${walked.join("/")} is a symlink`);
            }
            if (stat !== null && !stat.isDirectory()) {
              throw fail(path, `parent ${walked.join("/")} is not a directory`);
            }
          }
        };
        checkParents();
        const parentDir = dirname(target);
        mkdirSync(parentDir, { recursive: true });
        checkParents();
        const canonicalParent = canonicalPath(parentDir);
        if (
          canonicalParent === null
          || !(canonicalParent === canonicalCheckout || canonicalParent.startsWith(canonicalCheckout + sep))
        ) {
          throw fail(path, "parent directory resolves outside the checkout");
        }
        // Fetch and write incrementally under the declared identity:
        // size and SHA-256 are verified over the received bytes
        // before the file counts as delivered (and is excluded).
        const hash = createHash("sha256");
        let received = 0;
        const fd = openSync(target, "wx");
        written.push(target);
        try {
          while (received < entry.sizeBytes) {
            throwIfAborted(path);
            const length = Math.min(INPUT_CHUNK_BYTES, entry.sizeBytes - received);
            let piece;
            try {
              // eslint-disable-next-line no-await-in-loop
              piece = await readChunk(entry, received, length);
            } catch (error) {
              if (signal?.aborted) throw abortedError(path);
              throw fail(path, `read failed: ${error?.message ?? String(error)}`);
            }
            if (typeof piece?.dataBase64 !== "string") {
              throw fail(path, "read returned no dataBase64");
            }
            if (piece.sha256 !== undefined && piece.sha256 !== entry.sha256) {
              throw fail(path, "read returned bytes for a different sha256");
            }
            if (piece.sizeBytes !== undefined && piece.sizeBytes !== entry.sizeBytes) {
              throw fail(path, `read returned sizeBytes ${piece.sizeBytes}, expected ${entry.sizeBytes}`);
            }
            const bytes = Buffer.from(piece.dataBase64, "base64");
            if (bytes.length === 0) {
              throw fail(path, "read returned no bytes before the end of the file");
            }
            hash.update(bytes);
            writeSync(fd, bytes);
            received += bytes.length;
            if (piece.eof) break;
          }
        } finally {
          closeSync(fd);
        }
        throwIfAborted(path);
        if (received !== entry.sizeBytes) {
          throw fail(path, `size mismatch: expected ${entry.sizeBytes} bytes, received ${received}`);
        }
        const actualSha = hash.digest("hex");
        if (actualSha !== entry.sha256) {
          throw fail(path, `sha256 mismatch: expected ${entry.sha256}, received ${actualSha}`);
        }
        try {
          const infoDir = join(checkoutDir, ".git", "info");
          mkdirSync(infoDir, { recursive: true });
          appendFileSync(join(infoDir, "exclude"), `/${path}\n`);
        } catch (error) {
          throw fail(path, `could not append to .git/info/exclude: ${error?.message ?? String(error)}`);
        }
        totalBytes += received;
      }
      return { files: entries.length, bytes: totalBytes };
    } catch (error) {
      for (const writtenPath of written) {
        try { rmSync(writtenPath, { force: true }); } catch { /* best-effort partial cleanup */ }
      }
      if (error?.code === "workspace_input_failed" || error?.code === "workspace_aborted") throw error;
      throw fail(currentPath, error?.message ?? String(error));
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

    const actor = this.#actorForJob(job, claim);
    const grantRef = this.#grantRefFor(job, claim);
    const outcome = {
      jobId,
      status: "failed",
      intendedStatus: "failed",
      reason: null,
      exitCode: null,
      failure: null,
      actor,
      workspaceRoot: null,
      isolatedWorkspace: true,
      workspaceKind: null,
      repository: null,
      ref: null,
      checkoutSha: null,
      pushedSha: null,
      published: false,
      head: null,
      publicationError: null,
      workspaceError: null,
      workspaceDisposed: false,
      scratchDir: null,
      grantFile: null,
      grantFileRemoved: false,
      unitName: unitNameForJobId(jobId),
      sessionId: null,
      resumeId: null,
      eventsAppended: 0,
      artifactRefs: [],
      stagedArtifactRefs: [],
      publishedDestination: null,
      outboxManifest: null,
      unitReleased: false,
      completedAfterCleanup: false,
      completionWithheld: false,
      aborted: false,
      appendErrors: [],
      cleanupErrors: [],
      completionError: null,
      heartbeatError: null,
      deckPreflight: null,
      memoryWait: null,
      authWait: null,
      headroomWait: null,
      usageWait: null,
      usageLimited: null,
    };

    // A launch that fails on sign-in (the CLI itself reports no login,
    // even though the node's last probe said `yes`/`unknown`) is a
    // `runtime_auth_failed`; notify the owner so the node reports that
    // runtime `no` until its login changes. Before any session
    // started the job is released back to queued (see `authWait`
    // below); after a session started it ends
    // `failed: runtime_auth_failed`. The dispatcher's completion /
    // release path also marks the stored node report.
    const noteRuntimeAuthFailed = (runtime, failureReason) => {
      if (typeof runtime !== "string" || runtime.length === 0) return;
      try { this.#onRuntimeAuthFailed?.(runtime, failureReason); } catch { /* observer errors never fail the run */ }
    };
    const authFailureLineFrom = (...texts) => {
      for (const text of texts) {
        const line = runtimeAuthFailureLine(typeof text === "string" ? text : "");
        if (line !== null) return line;
      }
      return null;
    };

    // A launch that ends on the provider's usage limit ends the job
    // `failed: usage_limited` with the client's own error text as the
    // reason, and caps this runtime locally (and on the node report,
    // via the observer) until the parsed reset — or the default
    // backoff when the error carries no reset time. `usageLimitResetAt`
    // rides the structured failure so the dispatcher marks the same
    // window on the stored node report.
    let usageLimitResetAt = null;
    let usageLimitLogin = null;
    const noteRuntimeUsageLimited = (runtime, resetAt, failureReason) => {
      const at = Number.isFinite(resetAt) && resetAt > 0
        ? resetAt
        : this.#now() + USAGE_LIMIT_DEFAULT_BACKOFF_MS;
      usageLimitResetAt = at;
      // The cap belongs to the login/node it is observed on (NOT-1541):
      // record the current fingerprint so a later login switch clears
      // this cap instead of blocking the new login until the reset.
      const login = typeof runtime === "string" && runtime.length > 0
        ? this.#currentLogin(runtime)
        : null;
      usageLimitLogin = login;
      const capInfo = { resetAt: at, setAt: this.#now(), nodeId: this.nodeId, login };
      if (typeof runtime === "string" && runtime.length > 0) {
        this.#cappedRuntimes.set(runtime, capInfo);
      }
      outcome.usageLimited = {
        runtime: runtime ?? null, resetAt: at, reason: failureReason ?? null,
        login, nodeId: capInfo.nodeId, setAt: capInfo.setAt,
      };
      try { this.#onRuntimeUsageLimited?.(runtime, at, failureReason, capInfo); } catch { /* observer errors never fail the run */ }
      return at;
    };
    // First usage-limit hit across error sources, in priority order:
    // parsed `kind: "error"` event texts, structured error events in
    // the raw stdout tail, then stderr / explicit error messages.
    // Raw stdout tool/agent output is never scanned as plain text —
    // a tool line mentioning a limit must not cap the client or
    // replace the real failure reason.
    const usageLimitFrom = (...texts) => {
      for (const text of texts) {
        const hit = usageLimitFromText(typeof text === "string" ? text : "", { now: () => this.#now() });
        if (hit !== null) return hit;
      }
      return null;
    };
    const usageLimitHit = (errorEventText, stdoutText, ...stderrTexts) =>
      usageLimitFrom(errorEventText)
      ?? usageLimitFromStructuredText(typeof stdoutText === "string" ? stdoutText : "", { now: () => this.#now() })
      ?? usageLimitFrom(...stderrTexts);

    let handle = null;
    let reservation = null;
    // Set only when the claim was refused solely for insufficient
    // memory before anything launched: instead of completing failed,
    // the job is released back to queued with this wait reason.
    let memoryWait = null;
    // Set only when this worker's runtime is inside a usage-limit
    // window learned from an earlier launch on this worker: like a
    // memory wait, nothing launches and the claim is released back to
    // the queue (eligible elsewhere, or here after the reset).
    let usageWait = null;
    // Set only when a launch fails on sign-in before any worker
    // session started on this node (no session id was ever seen):
    // like a memory wait, nothing ran, so the claim is released back
    // to queued (eligible on another capable node) instead of
    // ending `failed`, and the runtime is marked `no` here. A
    // sign-in failure after a session started stays a terminal
    // `runtime_auth_failed` failure.
    let authWait = null;
    const awaitingSignInReason = (detail) => {
      const text = String(detail ?? "").replace(/^runtime_auth_failed:\s*/, "").trim() || "sign-in failed";
      return `awaiting sign-in: runtime_auth_failed on ${this.nodeId ?? "this node"}: ${text}`.slice(0, 500);
    };
    // Set only when a fresh local headroom sample (NOT-1728) refuses
    // admission before launch: same release-back-to-queued wait as a
    // memory refusal, with the headroom reason. Mirrored into
    // `memoryWait` so the existing wait/release plumbing applies.
    let headroomWait = null;
    let status = "failed";
    let reason = null;
    let exitCode = 1;
    let runResult = null;
    let sessionId = null;
    let runDir = null;
    let grantFile = null;
    let adapterFailure = null;
    let failureCode = null;
    let failureSecrets = [];
    let workspaceRoot = null;
    let authorized = false;
    let prepared = null;
    // The outbox active for THIS job: a plain (local-filesystem)
    // outbox applies to every job as before; a portable/remote
    // outbox (one exposing `appliesToJob`, see src/service.js)
    // applies only to jobs declaring `outboxReturn`, leaving
    // ordinary jobs on the legacy completion path.
    let activeOutbox = null;
    const earlyEvents = [];

    // Scratch creation and workspace authorization sit INSIDE the
    // guarded setup/cleanup flow: the claim is already in `#active`, so
    // a throw here (scratch failure, unresolvable workspace symlink
    // cycle) must degrade to a controlled setup failure — or, for an
    // unauthorized candidate, isolated scratch — with grant/scratch
    // cleanup and the single completion still landing below, never a
    // rejected runClaimed leaking the active entry and claimed job.
    try {
      mkdirSync(this.#scratchRoot, { recursive: true });
      runDir = mkdtempSync(join(this.#scratchRoot, "agent-runner-run-"));
      grantFile = join(runDir, "grant.json");
      // Run in the canonical path so spawn/mkdir cannot follow a symlink
      // out of the authorized root after the check.
      const canonicalWorkspace = authorizedCanonical(job.workspace?.path, this.#workspaces);
      authorized = canonicalWorkspace !== null;
      workspaceRoot = authorized ? canonicalWorkspace : runDir;
    } catch (error) {
      reason = `run setup failed: ${error?.message ?? String(error)}`;
      authorized = false;
      workspaceRoot = runDir;
    }
    outcome.workspaceRoot = workspaceRoot;
    outcome.isolatedWorkspace = !authorized;
    outcome.scratchDir = runDir;
    outcome.grantFile = grantFile;

    // Disposable GitHub workspaces: only a job naming a repository
    // engages the preparer (non-code work requests no Git credential
    // and keeps the local/scratch resolution above). A preparation
    // failure is terminal for the run — the named error completes the
    // job as failed/canceled below with no launch and NO fallback to
    // a local workspace or any owner credential.
    if (reason === null && this.#workspacePreparer && job?.workspace?.repository) {
      try {
        prepared = await this.#workspacePreparer.prepare(job, {
          signal: controller.signal,
          grantId: claim?.grantId ?? null,
          // The authenticated claim carries this run's matched
          // operator repository credential (when the dispatcher
          // attached one); the preparer's provider may use it, in
          // memory only, for this run's clone and push. A claim with
          // no repository credential leaves the node's own login in
          // place; a present-but-unusable one fails by name in the
          // provider, never by falling back.
          claim,
          onEvent: (event) => earlyEvents.push(event),
        });
        if (!prepared?.path) {
          throw new WorkspaceError(
            "workspace_invalid_request",
            "repository workspace preparation returned no checkout path; refusing any local fallback",
          );
        }
        workspaceRoot = prepared.path;
        authorized = true;
        outcome.workspaceRoot = workspaceRoot;
        outcome.isolatedWorkspace = false;
        outcome.workspaceKind = prepared.kind ?? "github";
        outcome.repository = prepared.repository ?? null;
        outcome.ref = prepared.ref ?? null;
        outcome.checkoutSha = prepared.sha ?? prepared.checkoutSha ?? null;
      } catch (error) {
        const code = error?.code ?? "workspace_failed";
        const message = error?.message ?? String(error);
        outcome.workspaceError = { code, message };
        outcome.workspaceKind = "github";
        outcome.repository = job.workspace?.repository ?? null;
        reason = `${code}: ${message}`;
        if (code === "workspace_aborted") {
          status = "canceled";
          exitCode = 130;
        }
        prepared = null;
      }
    }

    // Fail closed before launch: an edit job whose per-run credential
    // cannot push would silently lose every edit when the checkout is
    // disposed below, so require push authorization up front. The
    // prepared handle is retained so cleanup still disposes its
    // scratch tree and credential.
    if (
      reason === null &&
      prepared &&
      (prepared.kind === "github" || prepared.repository) &&
      (job.mode ?? "readonly") === "edit" &&
      prepared.canPush !== true
    ) {
      const message = `credential for ${prepared.repository ?? job.workspace?.repository} does not permit pushing; refusing to run an edit job whose changes could not be published`;
      outcome.workspaceError = { code: "workspace_push_denied", message };
      reason = `workspace_push_denied: ${message}`;
    }

    // Input-file delivery (NOT-1457): a job declaring `inputFiles`
    // gets each staged file fetched through the dispatcher handle and
    // written into the prepared checkout (verified, and excluded via
    // `.git/info/exclude`) before the client launches. Any delivery
    // failure completes the job `failed: workspace_input_failed`
    // naming the path — no launch, partly written files removed by
    // the delivery helper, and the prepared checkout disposed below
    // exactly as for any other setup failure. A cancel arriving
    // mid-delivery (checked between chunks) completes it `canceled`
    // instead. Jobs with no declared input files make no read call
    // and keep their event stream.
    if (
      reason === null &&
      Array.isArray(job?.inputFiles) &&
      job.inputFiles.length > 0
    ) {
      if (!prepared?.path) {
        const path = job.inputFiles[0]?.path ?? "unknown";
        const message = `input file ${path}: no prepared repository checkout to deliver into`;
        outcome.workspaceError = { code: "workspace_input_failed", message };
        reason = `workspace_input_failed: ${message}`;
      } else {
        try {
          const delivered = await this.#deliverInputFiles({
            checkoutDir: prepared.path,
            entries: job.inputFiles,
            claim,
            fence,
            signal: controller.signal,
          });
          earlyEvents.push({
            kind: "workspace",
            status: "inputs_ready",
            files: delivered.files,
            bytes: delivered.bytes,
          });
        } catch (error) {
          const message = error?.message ?? String(error);
          if (error?.code === "workspace_aborted") {
            // Canceled mid-delivery: the canceled path, exactly as for
            // an aborted preparation above — never a failure, and the
            // client is never launched either way.
            outcome.workspaceError = { code: "workspace_aborted", message };
            reason = `workspace_aborted: ${message}`;
            status = "canceled";
            exitCode = 130;
          } else {
            outcome.workspaceError = { code: "workspace_input_failed", message };
            reason = `workspace_input_failed: ${message}`;
          }
        }
      }
    }

    try {
      if (authorized) mkdirSync(workspaceRoot, { recursive: true });
      writeFileSync(grantFile, `${JSON.stringify({
        jobId, grantId: claim?.grantId ?? null, grantRef: grantRef ?? null,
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
    let skillCtx = null;
    if (reason === null) {
      try {
        // Per-run skill resolution: skill server entries may be factories
        // `(ctx) => server | null` (the node's Deck entry builds its scope
        // headers from this job), and the Deck run token may be a resolver.
        skillCtx = {
          job,
          claim,
          jobId,
          workspaceRoot,
          deckId: job.deckId ?? this.#deck?.deckId ?? undefined,
          grantRef,
          signal: controller.signal,
        };
        const resolvedSkillServers = [];
        for (const entry of this.#skillServers) {
          const server = typeof entry === "function" ? await entry(skillCtx) : entry;
          if (server) resolvedSkillServers.push(server);
        }
        // Deck key for this job only: the dispatcher's standing key
        // carried on the authenticated claim. (A worker-level configured
        // token, when a caller sets `deckRunToken` directly, applies
        // only with no claim key; the production node wiring sets none —
        // there is no per-node key file.) With neither, the launch stays
        // bearer-free. The value reaches the child env only
        // (AGENT_DECK_RUN_TOKEN via the launch spec's run token)
        // and joins failureSecrets below for tail scrubbing; it is
        // never serialized into argv or the grant file. (Claude's MCP
        // config is file-backed in this run's private scratch dir —
        // mode-0600 and removed on teardown — instead of inline argv.)
        const configuredRunToken = typeof this.#deckRunToken === "function"
          ? this.#deckRunToken(job, skillCtx)
          : this.#deckRunToken;
        const resolvedRunToken = claimDeckKey(claim) ?? configuredRunToken;
        // Effort pin: the job's own declared `effort` reaches every
        // runtime's launch spec as pins.effort (Claude --effort,
        // Codex -c model_reasoning_effort, Muse --reasoning-effort;
        // Cursor has no effort flag and was refused at submit).
        const effort = job.effort ?? undefined;
        spec = {
          runtime: this.#adapter.runtime,
          ...(effort != null ? { pins: { effort } } : {}),
          prompt: job.prompt,
          mode: job.mode ?? "readonly",
          model: job.model,
          resumeId: job.resumeSessionId ?? undefined,
          workspaceRoot,
          scratchDir: runDir,
          // Authoritative id from the claim (the same id fencing this run):
          // the launch adapter exports it to every runtime's child env as
          // AGENT_RUNNER_JOB_ID, resumed launches included.
          jobId,
          deckId: job.deckId,
          grantRef,
          deck: this.#deck
            ? {
              ...this.#deck,
              deckId: skillCtx.deckId,
              ...(isNonEmptyStringValue(resolvedRunToken) ? { runToken: resolvedRunToken } : {}),
            }
            : undefined,
          extraMcpServers: resolvedSkillServers.length ? resolvedSkillServers : undefined,
          env: { [LEXICON_ACTOR_ENV]: actor },
        };
        // Values handed to this job from credentials/grants, scrubbed
        // from any stored failure tail (the launch adapter scrubs its
        // own capture too; this layer covers custom adapters).
        failureSecrets = [
          grantRef,
          resolvedRunToken,
          claimRepositoryCredential(claim)?.token,
          this.#deck?.runToken,
          ...Object.values(this.#grantReferences ?? {}),
          ...Object.entries(spec.env ?? {})
            .filter(([key]) => /(TOKEN|SECRET|PASSWORD|PASSWD|API_?KEY|PRIVATE_?KEY|GRANT|CREDENTIAL)/i.test(key))
            .map(([, value]) => value),
        ];
        // Validate the launch plan before any spawn/reservation. With a
        // unit launcher, reservation + execution happen together inside
        // the adapter run (see spawnViaLauncher below): the contained
        // process IS the adapter process, launched exactly once.
        if (typeof this.#adapter.buildLaunch === "function") this.#adapter.buildLaunch(spec);
        // Usage-limit window learned from an earlier launch on this
        // worker: never spawn into the same exhausted quota. The job
        // is released back to queued below (like a memory wait) and
        // becomes eligible elsewhere or here after the reset.
        const activeCap = this.#activeCap(spec.runtime);
        if (activeCap !== null) {
          usageWait = `awaiting usage limit reset: ${spec.runtime} capped until ${new Date(activeCap).toISOString()}`;
        }
        // Fresh headroom before launch (NOT-1728): re-sample locally
        // at admission time — pressure may have landed between the
        // dispatcher's claim check and this launch. A refusal here
        // launches nothing and releases the claim back to queued.
        if (usageWait === null && this.#headroomSampler !== null) {
          const verdict = this.#headroomVerdict();
          if (!verdict.ok) {
            headroomWait = `awaiting headroom: ${verdict.refusalReason}`;
            memoryWait = headroomWait;
          }
        }
        // Capability re-check at setup, sharing discovery's resolver: a
        // binary/auth/model capability lost since the claim fails the run
        // setup closed (naming the missing capability) before any spawn,
        // instead of launching into a setup error.
        if (usageWait === null && this.#capabilityCheck) {
          const check = this.#capabilityCheck(spec);
          const missing = check === false
            ? ["runtime-capability"]
            : Array.isArray(check?.missing) ? check.missing : [];
          if (check === false || check?.ok === false || missing.length > 0) {
            // A missing provider capability at launch is a sign-in
            // failure: the job ends `failed: runtime_auth_failed` and
            // the node marks that runtime `no` until a probe passes.
            const authFailed = missing.some((cap) => typeof cap === "string" && cap.startsWith("provider:"));
            throw new WorkerError(
              authFailed ? "runtime_auth_failed" : "missing_capability",
              `missing capability ${missing.join(", ") || "runtime-capability"} for runtime ${spec.runtime ?? "unknown"}${spec.model ? ` model ${spec.model}` : ""}; this node cannot run this job`,
            );
          }
        }
        if (usageWait === null && headroomWait === null && !this.#launcher && this.#budget) {
          if (this.#headroomSampler !== null) {
            // Serialize check+reserve: concurrent admissions on this
            // node decide one at a time against post-reserve resources,
            // never both against the same stale sample (NOT-1728).
            reservation = await this.#admissionGate.runExclusive(() => {
              const verdict = this.#headroomVerdict();
              if (!verdict.ok) {
                throw new WorkerError("headroom_refused", `awaiting headroom: ${verdict.refusalReason}`);
              }
              return this.#budget.reserve({ jobId });
            });
          } else {
            reservation = this.#budget.reserve({ jobId });
          }
        }
      } catch (error) {
        // A memory-only refusal at reservation time is a wait, not a
        // setup failure: nothing launched, so the job is released back
        // to queued below instead of completing failed.
        if (isMemoryOnlyRefusal(error)) {
          memoryWait = awaitingMemoryReason(error);
          if (memoryWait.startsWith("awaiting headroom")) headroomWait = memoryWait;
        } else if (error?.code === "runtime_auth_failed") {
          reason = `runtime_auth_failed: ${error?.message ?? String(error)}`;
          noteRuntimeAuthFailed(spec?.runtime, reason);
          // Setup never spawned anything, so no session started:
          // release back to queued (below) rather than failing.
          authWait = awaitingSignInReason(error?.message ?? String(error));
        } else {
          reason = `run setup failed: ${error?.message ?? String(error)}`;
        }
        // A failed unit launch may have started the unit and retained a
        // recoverable handle (error.handle / launcher.getHandle): keep it
        // so cleanup below retries the stop and frees the reservation
        // instead of leaking a live unit behind a completed job.
        try { handle = error?.handle ?? this.#launcher?.getHandle?.(jobId) ?? null; } catch { handle = null; }
        if (handle?.reservation) reservation = handle.reservation;
        if (handle?.unitName) outcome.unitName = handle.unitName;
      }
    }
    outcome.reservation = reservation;

    if (reason === null && memoryWait === null && usageWait === null && authWait === null) {
      let eventChain = Promise.resolve();
      let seen = 0;
      // Sequenced transcript lines, in append order, for the outbox
      // transcript artifact (the same texts appended as log events).
      const transcriptLines = [];
      // Parsed event texts per stream, kept only as a fallback tail for
      // adapters that report no raw stdout/stderr capture of their own.
      const eventStdout = [];
      const eventStderr = [];
      // Last message event text, tracked for adapters that do
      // not report a native final assistant text of their own (the
      // launch adapters do, via `finalAssistantText` on their run
      // result): the readonly result publication below reads the
      // final assistant message only, never an earlier one, and a
      // result event's text never substitutes for an assistant message.
      let lastMessageEventText = null;
      const queueEvent = (event) => {
        seen += 1;
        if (!sessionId && event?.sessionId) sessionId = event.sessionId;
        if (typeof event?.text === "string" && event.text) {
          if (event.kind === "message") lastMessageEventText = event.text;
          (event.kind === "error" ? eventStderr : eventStdout).push(event.text);
        }
        const text = JSON.stringify(event);
        transcriptLines.push(text);
        try { onEvent?.(event); } catch { /* observer errors never fail the run */ }
        eventChain = eventChain.then(async () => {
          try {
            await this.#pull.appendLog({
              ...fence,
              stream: event?.kind === "error" ? "stderr" : "stdout",
              text,
            });
            outcome.eventsAppended += 1;
          } catch (error) {
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
        });
        return eventChain;
      };

      // Workspace-preparation events (token-free by construction)
      // join the sequenced stream ahead of adapter output.
      for (const event of earlyEvents) queueEvent(event);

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

      // Contained execution: when a unit launcher is configured, the
      // adapter's single spawn goes through it. The launcher starts the
      // plan (argv/cwd/env from the adapter-built plan) inside the
      // transient unit and exposes `done` settling with the unit's exit;
      // events/result/cancel therefore apply to the contained process —
      // never to a second, bare launch. Abort stops the unit but still
      // awaits `done`, so cleanup only starts after the tree is down.
      const spawnViaLauncher = async (plan, helpers) => {
        // `workingDirectory` is the launcher's name for the unit's
        // WorkingDirectory property (its `cwd` alias is accepted too);
        // passing only the plan's `cwd` naming would be silently
        // dropped by a launcher that reads `workingDirectory`, leaving
        // relative result writes outside the authorized workspace.
        // Stream callbacks feed the adapter parser incrementally while
        // the contained process runs, so sequenced dispatcher events
        // land during execution — not only when `done` settles.
        let streamedStdout = false;
        let streamedStderr = false;
        const launchOnce = () => this.#launcher.launch({
          jobId,
          command: plan.argv, plan, cwd: plan.cwd, workingDirectory: plan.cwd, env: plan.env,
          wait: true, signal: controller.signal, helpers,
          onStdout: (chunk) => { streamedStdout = true; helpers.push?.(chunk); },
          onStderr: (chunk) => { streamedStderr = true; helpers.push?.(chunk, { stream: "stderr" }); },
        });
        // Last-second admission (NOT-1728): with a sampler configured,
        // re-sample inside the serialized gate immediately before the
        // contained launch reserves its unit, so a pressure change
        // since setup cannot slip a launch through. A refusal throws
        // `headroom_refused` before any unit starts and releases as a
        // wait below. Without a sampler the launch path is unchanged.
        handle = this.#headroomSampler !== null
          ? await this.#admissionGate.runExclusive(async () => {
            const verdict = this.#headroomVerdict();
            if (!verdict.ok) {
              throw new WorkerError("headroom_refused", `awaiting headroom: ${verdict.refusalReason}`);
            }
            return launchOnce();
          })
          : await launchOnce();
        reservation = handle?.reservation ?? reservation;
        outcome.reservation = reservation;
        if (handle?.unitName) outcome.unitName = handle.unitName;
        const donePromise = handle?.done
          ?? (typeof handle?.wait === "function" ? handle.wait() : null);
        if (!donePromise || typeof donePromise.then !== "function") {
          throw new WorkerError(
            "launcher_no_done",
            `launcher for job ${jobId} returned no done/wait handle; contained execution cannot be awaited`,
          );
        }
        const onAbortStop = () => {
          Promise.resolve(handle.stop?.()).catch(() => {});
        };
        if (controller.signal.aborted) onAbortStop();
        else controller.signal.addEventListener?.("abort", onAbortStop, { once: true });
        try {
          const res = await donePromise;
          // A stream that was already delivered incrementally must not
          // be fed again from the settled result (duplicate events);
          // a buffered launcher that never streamed still feeds its
          // settled stdout/stderr here, after `done`, as before.
          if (!streamedStderr && typeof res?.stderr === "string" && res.stderr) {
            helpers.push?.(res.stderr, { stream: "stderr" });
          }
          const lines = streamedStdout
            ? undefined
            : res?.lines
              ?? (typeof res?.stdout === "string" && res.stdout ? [res.stdout] : undefined);
          return {
            exitCode: Number.isInteger(res?.exitCode) ? res.exitCode : 1,
            ...((typeof res?.signal === "string" && res.signal)
              ? { signal: res.signal }
              : typeof res?.closeSignal === "string" && res.closeSignal
                ? { signal: res.closeSignal }
                : {}),
            ...(typeof res?.stdoutTail === "string" ? { stdoutTail: res.stdoutTail } : {}),
            ...(typeof res?.stderrTail === "string" ? { stderrTail: res.stderrTail } : {}),
            ...(lines !== undefined ? { lines } : {}),
            ...(controller.signal.aborted ? { aborted: true } : {}),
          };
        } finally {
          controller.signal.removeEventListener?.("abort", onAbortStop);
        }
      };

      let runError = null;
      let adapterAttempted = false;
      // Wall-clock launch time (file mtimes are wall-clock): a result
      // file last written before this run launched is a leftover of an
      // earlier run in the same workspace, not this run's result.
      let runLaunchedAtMs = null;
      // Deck bind preflight: initialize the node's Deck endpoint with
      // this run's scope headers (and the claim key, when the claim
      // carries one) BEFORE any spawn; the session is closed on every path.
      // A failed bind ends the job `deck_bind_failed` with Deck's own
      // message as the reason, and no CLI starts.
      let deckClient = null;
      try {
        if (this.#deckPreflightFor && skillCtx) {
          deckClient = await this.#deckPreflightFor(skillCtx);
          await deckClient.verify({ signal: controller.signal });
          outcome.deckPreflight = { status: "ok" };
        }
      } catch (error) {
        let message = error?.deckMessage ?? error?.message ?? String(error);
        for (const secret of failureSecrets) {
          if (isNonEmptyStringValue(secret)) message = message.split(secret).join("[REDACTED]");
        }
        message = message.slice(0, 500);
        try { error.message = message; } catch { /* reason carries it below */ }
        runError = error;
        failureCode = "deck_bind_failed";
        outcome.deckPreflight = { status: "failed", code: "deck_bind_failed", message };
      } finally {
        if (deckClient) {
          try { await deckClient.close(); } catch { /* session cleanup is best-effort */ }
        }
      }
      if (!runError) {
        try {
          adapterAttempted = true;
          runLaunchedAtMs = Date.now();
          runResult = await this.#adapter.run(spec, {
            signal: controller.signal,
            onEvent: queueEvent,
            ...(this.#launcher ? { spawnFn: spawnViaLauncher } : {}),
          });
        } catch (error) {
          runError = error;
          // Same recoverable-handle discipline as setup: a contained launch
          // that failed after starting its unit retains a handle cleanup
          // must stop (and thereby free the reservation) before completion.
          if (!handle) {
            try { handle = error?.handle ?? this.#launcher?.getHandle?.(jobId) ?? null; } catch { handle = null; }
            if (handle?.reservation) reservation = handle.reservation;
            if (handle?.unitName) outcome.unitName = handle.unitName;
          }
        } finally {
          if (pollTimer !== null) this.#clearIntervalFn(pollTimer);
        }
      } else if (pollTimer !== null) {
        this.#clearIntervalFn(pollTimer);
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
      // Structured failure for a failed adapter run: exit code/signal
      // plus the capped, scrubbed raw tails (falling back to the parsed
      // event texts for adapters that report no raw capture). Built
      // after `exitCode` is classified below via this closure.
      const buildAdapterFailure = () => {
        const pickString = (...values) => {
          for (const value of values) if (typeof value === "string" && value) return value;
          return "";
        };
        const fromResult = runResult?.failure && typeof runResult.failure === "object"
          ? runResult.failure
          : null;
        const failureSignal = pickString(
          runResult?.signal,
          fromResult?.signal,
          runError?.signal,
        ) || null;
        return buildFailure({
          exitCode,
          signal: failureSignal,
          stderrTail: pickString(
            runResult?.stderrTail,
            fromResult?.stderrTail,
            runResult?.stderr,
            runError?.stderrTail,
            runError?.stderr,
          ) || eventStderr.join("\n"),
          stdoutTail: pickString(
            runResult?.stdoutTail,
            fromResult?.stdoutTail,
            runResult?.stdout,
            runError?.stdoutTail,
            runError?.stdout,
          ) || eventStdout.join("\n"),
        }, failureSecrets);
      };
      if (aborted) {
        status = "canceled";
        reason = "canceled";
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 130;
      } else if (runError) {
        status = "failed";
        reason = (runError?.message ?? String(runError)).slice(0, 500);
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 1;
        adapterFailure = buildAdapterFailure();
        // A real launch that ended on the provider's usage limit is
        // `usage_limited`, with the client's own error text as the
        // reason (structured error event first, never the stderr
        // footer that followed it), and caps the runtime on this
        // node until the parsed reset.
        const limit = adapterAttempted
          ? (usageLimitHit(
            eventStderr.join("\n"),
            adapterFailure?.stdoutTail,
            adapterFailure?.stderrTail,
            runError?.message,
          ) ?? (runError?.code === USAGE_LIMIT_FAILURE_CODE
            ? {
              text: String(runError?.message ?? "").replace(/^usage_limited:\s*/, ""),
              resetAt: Number.isFinite(runError?.resetAt) ? runError.resetAt : parseUsageLimitReset(String(runError?.message ?? ""), this.#now()),
            }
            : null))
          : null;
        if (limit !== null && limit.text.length > 0) {
          reason = `usage_limited: ${limit.text}`.slice(0, 500);
          failureCode = USAGE_LIMIT_FAILURE_CODE;
          noteRuntimeUsageLimited(spec?.runtime, limit.resetAt, reason);
        } else if (adapterAttempted) {
          // A real launch that reached the CLI and failed on sign-in
          // (adapter throw or captured output) is a runtime auth
          // failure, not a generic adapter failure: the job ends
          // `runtime_auth_failed` and the node marks the runtime `no`.
          const authLine = runError?.code === "runtime_auth_failed"
            ? (runError?.message ?? String(runError))
            : authFailureLineFrom(
              runError?.message,
              adapterFailure?.stderrTail,
              adapterFailure?.stdoutTail,
            );
          if (authLine !== null || String(reason).includes("runtime_auth_failed")) {
            reason = `runtime_auth_failed: ${String(authLine ?? reason).replace(/^runtime_auth_failed:\s*/, "")}`.slice(0, 500);
            noteRuntimeAuthFailed(spec?.runtime, reason);
            // No session ever started (no session id from events or
            // the result): this launch proved only that this node
            // cannot sign in, so the job goes back to the queue for
            // another capable node instead of ending `failed`.
            if (!sessionId) authWait = awaitingSignInReason(reason);
          }
        }
        if (!failureCode) {
          failureCode = String(reason).includes("runtime_auth_failed") ? "runtime_auth_failed" : "adapter_exit";
        }
        // A contained launch refused only for insufficient memory never
        // started a unit (no handle): that is a memory wait, not an
        // adapter failure — the job is requeued below.
        if (!handle && isMemoryOnlyRefusal(runError)) {
          memoryWait = awaitingMemoryReason(runError);
          if (memoryWait.startsWith("awaiting headroom")) headroomWait = memoryWait;
        }
      } else if (runResult?.exitCode === 0) {
        status = "completed";
        reason = null;
        exitCode = 0;
      } else {
        status = "failed";
        exitCode = Number.isInteger(runResult?.exitCode) ? runResult.exitCode : 1;
        adapterFailure = buildAdapterFailure();
        const signalNote = adapterFailure.signal ? ` (signal ${adapterFailure.signal})` : "";
        // The CLI ran and ended on the provider's usage limit (the
        // structured error event, which raw stderr may have buried
        // under a systemd footer): classify `usage_limited` with the
        // client's own text and cap the runtime until the reset.
        const limit = usageLimitHit(
          eventStderr.join("\n"),
          adapterFailure.stdoutTail,
          adapterFailure.stderrTail,
          runResult?.reason,
        );
        // The CLI ran and exited for missing authentication: classify
        // as a sign-in failure (job `failed: runtime_auth_failed`,
        // runtime marked `no` on this node) rather than a generic
        // adapter exit.
        const authLine = limit === null
          ? authFailureLineFrom(
            adapterFailure.stderrTail,
            adapterFailure.stdoutTail,
            runResult?.reason,
          )
          : null;
        if (limit !== null) {
          reason = `usage_limited: ${limit.text}`.slice(0, 500);
          failureCode = USAGE_LIMIT_FAILURE_CODE;
          noteRuntimeUsageLimited(spec?.runtime, limit.resetAt, reason);
        } else if (authLine !== null) {
          reason = `runtime_auth_failed: ${authLine}`.slice(0, 500);
          failureCode = "runtime_auth_failed";
          noteRuntimeAuthFailed(spec?.runtime, reason);
          if (!sessionId) authWait = awaitingSignInReason(reason);
        } else {
          failureCode = "adapter_exit";
          // Prefer the last structured error event (parsed event
          // text, then raw JSON error lines), then the last
          // meaningful raw line — footer lines such as
          // "Memory swap peak: 0B" are never the reason.
          const structured = eventStderr.at(-1)
            ?? lastStructuredErrorText(adapterFailure.stdoutTail)
            ?? lastStructuredErrorText(adapterFailure.stderrTail);
          const detail = structured
            ?? lastFailureLine(adapterFailure.stderrTail)
            ?? lastFailureLine(adapterFailure.stdoutTail);
          reason = `adapter exited ${exitCode}${signalNote}${detail ? `: ${detail}` : ""}`.slice(0, 500);
        }
      }

      // Result-based completion: a job carrying `result.path` completes
      // by the worker's own outcome in the fenced `agent-result` block
      // at that path (read here, on the node that ran it), not by exit
      // code alone. Exit 0 with outcome done|partial completes; blocked
      // and failed outcomes fail with the result summary as the reason;
      // a missing or unreadable result fails result_missing /
      // result_invalid. A nonzero exit was already classified
      // adapter_exit above and never reads the result. Jobs with no
      // `result` keep the exit-code rule unchanged.
      const declaredResultPath = isNonEmptyStringValue(job?.result?.path) ? job.result.path : null;
      // The exact bytes that decide a worker_blocked/worker_failed
      // outcome, preserved so the result staged for publication (after
      // the transcript staging await below) is those bytes — never a
      // same-outcome/same-summary replacement written by a background
      // writer in between (NOT-1753 repair). Null for every other
      // outcome, and for a symlinked source (staging refuses to
      // follow it either way).
      let decidingResultBytes = null;
      // True only when the Runner itself wrote the declared result
      // path from a readonly final assistant message (below): staging
      // must then stage that declared path even on success, where the
      // usual `resultFileName` (outboxReturn or the worker default,
      // e.g. result.json) may name a different file that was never
      // written.
      let runnerWrittenResult = false;
      // True on the readonly absent/invalid paths below: the Runner
      // wrote nothing, so the declared path must neither be decided
      // from nor staged/published — a file already sitting at
      // `result.path` is left untouched and explicitly skipped by
      // staging (the failed-job staging path targets that path, so
      // merely not writing/deleting it would publish it).
      let suppressReadonlyResultStaging = false;
      if (status === "completed" && declaredResultPath !== null) {
        let workerResult = null;
        if ((job.mode ?? "readonly") === "readonly") {
          // Readonly-final-message publication (NOT-1830): a readonly
          // worker cannot write the declared result file, so the
          // Runner reads the block from the FINAL assistant message
          // only (never an earlier message, never a result event,
          // never a file the worker somehow left behind), validates
          // it through the existing result rules, and alone writes
          // the declared path — after which the file is read and
          // staged/published below exactly as an edit-mode result.
          // Every source consulted here is assistant-message text
          // only: the adapter's native final assistant text, the
          // final message among its normalized events, or the last
          // message event streamed to this worker. No assistant
          // message at all yields no final text — a result event
          // carrying a block does not count. An absent block in the
          // final message is result_missing even when an earlier
          // message carried one; a present-but-unreadable block is
          // result_invalid. Neither writes nor publishes anything,
          // and neither touches a file already at the declared path:
          // that file is left exactly as found and staging skips it
          // explicitly (suppressReadonlyResultStaging). Edit mode
          // never enters this branch: its worker-written file keeps
          // deciding the outcome as before.
          const finalText = typeof runResult?.finalAssistantText === "string"
            ? runResult.finalAssistantText
            : (finalAssistantTextFromEvents(runResult?.events)
              ?? lastMessageEventText);
          const block = typeof finalText === "string" ? extractAgentResultBlock(finalText) : null;
          if (block === null) {
            suppressReadonlyResultStaging = true;
            status = "failed";
            failureCode = "result_missing";
            reason = `result_missing: required result not found at ${declaredResultPath}`.slice(0, 500);
          } else if (!parseAgentResult(block)) {
            suppressReadonlyResultStaging = true;
            status = "failed";
            failureCode = "result_invalid";
            reason = `result_invalid: no readable agent-result outcome at ${declaredResultPath}`.slice(0, 500);
          } else if (!writeRunnerResult(workspaceRoot, declaredResultPath, finalText)) {
            suppressReadonlyResultStaging = true;
            status = "failed";
            failureCode = "result_invalid";
            reason = `result_invalid: no readable agent-result outcome at ${declaredResultPath}`.slice(0, 500);
          } else {
            runnerWrittenResult = true;
            workerResult = readWorkerResult(workspaceRoot, declaredResultPath);
          }
        } else {
          workerResult = readWorkerResult(workspaceRoot, declaredResultPath);
        }
        if (workerResult !== null && workerResult.state === "missing") {
          status = "failed";
          failureCode = "result_missing";
          reason = `result_missing: required result not found at ${declaredResultPath}`.slice(0, 500);
        } else if (workerResult !== null && (workerResult.state === "invalid" || workerResult.outcome === null)) {
          status = "failed";
          failureCode = "result_invalid";
          if (workerResult.isSymlink !== true) decidingResultBytes = workerResult.bytes ?? null;
          reason = `result_invalid: no readable agent-result outcome at ${declaredResultPath}`.slice(0, 500);
        } else if (workerResult !== null && workerResult.outcome === "blocked") {
          status = "failed";
          failureCode = "worker_blocked";
          if (workerResult.isSymlink !== true) decidingResultBytes = workerResult.bytes ?? null;
          reason = (typeof workerResult.summary === "string" && workerResult.summary.length > 0
            ? workerResult.summary
            : "blocked").slice(0, 500);
        } else if (workerResult !== null && workerResult.outcome === "failed") {
          status = "failed";
          failureCode = "worker_failed";
          if (workerResult.isSymlink !== true) decidingResultBytes = workerResult.bytes ?? null;
          reason = (typeof workerResult.summary === "string" && workerResult.summary.length > 0
            ? workerResult.summary
            : "failed").slice(0, 500);
        }
        if (status === "failed") {
          adapterFailure = buildFailure({
            exitCode,
            signal: null,
            stderrTail: "",
            stdoutTail: eventStdout.join("\n"),
            code: failureCode,
            reason,
          }, failureSecrets);
        }
      }

      activeOutbox = this.#outbox && typeof this.#outbox.appliesToJob === "function"
        ? (this.#outbox.appliesToJob(job) ? this.#outbox : null)
        : this.#outbox;
      if (activeOutbox && memoryWait === null && usageWait === null && authWait === null) {
        // Fenced outbox return path: stage the transcript (always, so a
        // failed/lost run's partials stay inspectable) and the result
        // (the exact submitted path, bytes verbatim) under the claim
        // fence, announcing each staged artifact as a sequenced
        // artifact event. Publication itself happens in the
        // dispatcher's pre-terminal hook during complete() below,
        // before the terminal commit enqueues the success callback;
        // cleanup still runs between staging and completion. A
        // completed run whose required result cannot be staged
        // surfaces as failed here rather than completing silently
        // without its result.
        const leaderId = claim?.ownerId ?? null;
        const outFence = {
          ...fence,
          nodeId: claim?.nodeId ?? this.nodeId,
          leaseId: claim?.leaseId ?? claim?.lease?.leaseId ?? null,
          leaseExpiresAt: claim?.leaseExpiresAt ?? claim?.lease?.expiresAt ?? null,
        };
        // Exact result path for this job: the declared
        // `outboxReturn.resultFileName` when present (validated as a
        // safe relative path; submit-time validation rejects
        // traversal declarations, and this re-check fails closed for
        // jobs that reached a worker by any other route), else the
        // worker's configured name. The canonical result path must
        // stay inside the canonical workspace root — an intermediate
        // symlink escaping it is refused before any byte is read,
        // the outbox refuses a final-component symlink, and the
        // remote client binds its opened descriptor to this same
        // authorized root (stageOne) so a swap after this check
        // cannot redirect the read.
        //
        // NOT-1753 repair: `result.path` and
        // `outboxReturn.resultFileName` are accepted independently,
        // and the worker_blocked/worker_failed outcome above was
        // decided from `result.path`. For those two failures the
        // staged result must therefore be that declared file — not
        // `resultFileName` (default result.json): otherwise a
        // verdict.json-only result never stages (and never publishes
        // before the wake), and a decoy result.json stages instead.
        const declaredResultName = job?.outboxReturn?.resultFileName;
        const resultFileName = declaredResultName ?? this.#resultFileName;
        //
        // File transfer: the same holds for every failed ending. The
        // worker's result file is the owner's to read whatever the
        // outcome (unreadable block, nonzero exit, timeout), so any
        // failed run of a job declaring `result.path` stages that
        // file — the bytes already read above when the outcome was
        // read from it, the file itself otherwise.
        //
        // The same holds for a successful readonly run whose result
        // the Runner itself wrote at `result.path` from the final
        // assistant message (NOT-1830): that file may differ from
        // `resultFileName`/`result.json` (e.g. worker-result.md), and
        // staging the configured name instead would fail a valid
        // completion whose result was in fact written.
        //
        // The readonly absent/invalid outcomes are the exception:
        // suppressReadonlyResultStaging keeps them out of
        // workerResultFailure (so the declared path is not selected
        // for staging) and the failed-staging branch below skips the
        // result stage explicitly, so a pre-existing file at
        // result.path is neither staged nor published.
        const workerResultFailure = status === "failed" && declaredResultPath !== null && !suppressReadonlyResultStaging;
        const stagedResultName = (workerResultFailure || runnerWrittenResult)
          ? declaredResultPath
          : resultFileName;
        const resultNameUnsafe = typeof stagedResultName !== "string"
          || stagedResultName.length === 0
          || stagedResultName.startsWith("/")
          || stagedResultName.includes("\0")
          || stagedResultName.split("/").some((segment) => segment === "" || segment === "." || segment === "..");
        const stageOne = async (kind, sourcePath, mediaType, extra = {}) => {
          // Bind the read to the root authorized for this artifact:
          // the canonical workspace root for the result, the per-run
          // scratch dir for the transcript. A portable/remote outbox
          // uses it to pin the opened descriptor's location beneath
          // that root, so an intermediate-directory symlink swapped in
          // after the canonical check above cannot redirect the read
          // outside it (a local FencedOutbox ignores the field and
          // applies its own canonical/fd binding). An unresolvable
          // root fails closed before any byte is read.
          const authorizedRoot = canonicalPath(kind === RESULT_KIND ? workspaceRoot : runDir);
          if (authorizedRoot === null) {
            throw new WorkerError("unsafe_path", `authorized root for ${kind} staging does not resolve`);
          }
          const staged = await activeOutbox.stage({
            jobId, leaderId, fence: outFence, kind, sourcePath, mediaType, authorizedRoot, ...extra,
          });
          outcome.stagedArtifactRefs.push(staged.stagedRef);
          try {
            await this.#pull.appendArtifact({
              ...fence,
              artifactRef: staged.stagedRef,
              mediaType: staged.mediaType,
              sizeBytes: staged.sizeBytes,
            });
          } catch (error) {
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
          return staged;
        };
        const resolveResultPath = () => {
          if (resultNameUnsafe) {
            throw new WorkerError("unsafe_path", `declared resultFileName ${JSON.stringify(stagedResultName)} is not a safe relative path`);
          }
          const candidate = join(workspaceRoot, stagedResultName);
          const canonicalWorkspace = canonicalPath(workspaceRoot);
          const canonicalResult = canonicalPath(candidate);
          if (
            canonicalWorkspace === null || canonicalResult === null
            || !(canonicalResult === canonicalWorkspace || canonicalResult.startsWith(canonicalWorkspace + sep))
          ) {
            throw new WorkerError("unsafe_path", `declared result path escapes the workspace root: ${stagedResultName}`);
          }
          return candidate;
        };
        const intendedCompleted = status === "completed";
        let transcriptStaged = false;
        let stagingError = null;
        try {
          const transcriptPath = join(runDir, "transcript.log");
          writeFileSync(transcriptPath, transcriptLines.length ? `${transcriptLines.join("\n")}\n` : "");
          await stageOne(TRANSCRIPT_KIND, transcriptPath, "text/plain");
          transcriptStaged = true;
        } catch (error) {
          stagingError = error;
          outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
        }
        // NOT-1753 repair: for a worker_blocked/worker_failed result,
        // stage a snapshot of the exact bytes that decided the outcome
        // (captured in memory above), never a re-read of the declared
        // path. The transcript staging awaited above is exactly the
        // interval in which a background writer can replace that file
        // with same-outcome/same-summary bytes that decided nothing;
        // the hook's summary comparison cannot tell those apart. The
        // snapshot lives in the per-run scratch dir, so its stage
        // authorizes against the run dir (the `authorizedRoot` extra
        // overrides stageOne's workspace root for the result kind);
        // the staged name stays the declared `result.path`.
        let decidingSnapshotPath = null;
        let decidingSnapshotRoot = null;
        if (workerResultFailure && decidingResultBytes !== null && !resultNameUnsafe) {
          try {
            decidingSnapshotRoot = canonicalPath(runDir);
            if (decidingSnapshotRoot !== null) {
              decidingSnapshotPath = join(runDir, "deciding-result.json");
              writeFileSync(decidingSnapshotPath, decidingResultBytes, { flag: "wx" });
            }
          } catch (error) {
            stagingError = error;
            decidingSnapshotPath = null;
            decidingSnapshotRoot = null;
          }
        }
        let resultPath = null;
        try { resultPath = decidingSnapshotPath ?? resolveResultPath(); } catch (error) { stagingError = error; }
        const resultExtra = {
          destination: job?.outboxReturn?.destination ?? undefined,
          // The name actually staged: for a worker_blocked/
          // worker_failed result this is the declared `result.path`
          // that decided the outcome (see stagedResultName above),
          // which the dispatcher's staging check accepts alongside
          // `outboxReturn.resultFileName`.
          resultFileName: stagedResultName,
          // Snapshot staging (above) reads from the per-run scratch
          // dir, not the workspace: authorize against that root.
          ...(decidingSnapshotPath !== null ? { authorizedRoot: decidingSnapshotRoot } : {}),
        };
        let stagedResult = false;
        if (intendedCompleted) {
          try {
            if (!resultPath) throw stagingError;
            await stageOne(RESULT_KIND, resultPath, "application/json", resultExtra);
            stagedResult = true;
          } catch (error) {
            stagingError = error;
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
          if (!stagedResult || !transcriptStaged) {
            status = "failed";
            reason = !stagedResult
              ? `required result unavailable at ${stagedResultName}: ${stagingError?.message ?? "missing"}`.slice(0, 500)
              : `required transcript unavailable: ${stagingError?.message ?? "missing"}`.slice(0, 500);
            exitCode = 1;
          }
        } else if (!suppressReadonlyResultStaging && resultPath && existsSync(resultPath) && !(() => {
          // A failed run that never read its result (nonzero exit,
          // timeout): return the declared file only when this run
          // wrote it. One left in the workspace by an earlier run
          // (older than this launch, 2 s of mtime slack) or present
          // though nothing launched is not this run's result.
          if (!workerResultFailure || decidingSnapshotPath !== null) return false;
          if (runLaunchedAtMs === null) return true;
          try { return statSync(resultPath).mtimeMs < runLaunchedAtMs - 2000; } catch { return true; }
        })()) {
          // Result of a failed/canceled run: staged under the claim
          // fence. The dispatcher returns it to the owner when it is
          // the declared `result.path` file of a failed run, and
          // keeps anything else inspectable only.
          try {
            await stageOne(RESULT_KIND, resultPath, "application/json", resultExtra);
          } catch (error) {
            outcome.appendErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
          }
        }
        outcome.artifactRefs = [...outcome.stagedArtifactRefs];
      } else if (status === "completed") {
        // A Runner-written readonly result lives at the declared
        // `result.path`, which may differ from the configured
        // `resultFileName`; reference the file that was written.
        const resultPath = join(workspaceRoot, runnerWrittenResult ? declaredResultPath : this.#resultFileName);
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

      // Authorized branch push: a successful edit run publishes HEAD
      // to the authorized branch through the job-scoped transport
      // (never the agent process env). A credential that cannot push
      // fails closed with the named error — an edit run must never
      // report completion while its changes are about to be disposed.
      //
      // Salvage publication: a failed, timed-out, or canceled edit run
      // whose HEAD has commits ahead of its checkout pin publishes that
      // exact HEAD the same way during finalization (before disposal
      // drops the per-run credential), WITHOUT changing the terminal
      // status, reason, or exit code — the outcome reports
      // `published: true` with `head`/`pushedSha` and the original
      // reason intact. The salvaged push deliberately carries no run
      // AbortSignal: a timed-out/canceled run's signal is already
      // aborted, and finalization must still land the push. No salvage
      // push happens when HEAD equals the pin (unchanged or
      // uncommitted-only work — a push would publish nothing new), for
      // readonly runs, or when the run never launched. Movement must be
      // *proven ahead*: HEAD merely differing from the pin is not
      // enough — the pin must be an ancestor of HEAD, so a HEAD the
      // agent reset or replaced with an older/unrelated commit never
      // publishes. A prepared handle without currentHead()/
      // isAncestor(), or a missing/unproven pin or HEAD, fails closed
      // (recorded as `publicationError`, no push call) rather than
      // treating an unknown or divergent HEAD as committed progress. A salvage push
      // failure is recorded as `publicationError` and likewise never
      // masks the original terminal outcome.
      if (
        prepared &&
        (prepared.kind === "github" || prepared.repository) &&
        (job.mode ?? "readonly") === "edit" &&
        memoryWait === null &&
        usageWait === null &&
        authWait === null &&
        (status === "completed" || status === "failed" || status === "canceled")
      ) {
        if (status === "completed") {
          if (prepared.canPush !== true || typeof prepared.push !== "function") {
            status = "failed";
            exitCode = 1;
            reason = `workspace_push_denied: credential for ${prepared.repository ?? job.workspace?.repository} does not permit pushing`;
          } else {
            try {
              const pushed = await prepared.push({ signal: controller.signal, acceptPublished: true });
              outcome.head = pushed?.sha ?? outcome.checkoutSha;
              outcome.pushedSha = pushed?.alreadyPublished ? null : outcome.head;
              outcome.published = true;
            } catch (error) {
              status = "failed";
              exitCode = 1;
              reason = `${error?.code ?? "workspace_push_failed"}: ${error?.message ?? String(error)}`;
            }
          }
        } else if (prepared.canPush !== true || typeof prepared.push !== "function") {
          outcome.publicationError = {
            code: "workspace_push_denied",
            message: `credential for ${prepared.repository ?? job.workspace?.repository} does not permit pushing; committed HEAD not published`,
          };
        } else {
          try {
            const pin = prepared.sha ?? prepared.checkoutSha ?? outcome.checkoutSha ?? null;
            // Fail closed unless HEAD movement ahead of the pin is
            // proven: an injected preparer without currentHead(), or a
            // missing pin/HEAD, proves nothing — never push on an
            // unknown HEAD (that would publish unchanged work and
            // falsely report published:true). The real
            // WorkspacePreparer always provides currentHead().
            // Differing from the pin still does not prove ahead: an
            // agent can reset or replace HEAD with an older or
            // unrelated commit, so the pin must also be proven an
            // ancestor of HEAD (isAncestor) before anything pushes —
            // a preparer without isAncestor() likewise fails closed.
            if (typeof prepared.currentHead !== "function") {
              outcome.publicationError = {
                code: "workspace_push_failed",
                message: "prepared workspace provides no currentHead(); cannot prove HEAD moved ahead of its checkout pin; committed HEAD not published",
              };
            } else {
              const head = await prepared.currentHead();
              if (typeof head !== "string" || head.length === 0 || typeof pin !== "string" || pin.length === 0) {
                outcome.publicationError = {
                  code: "workspace_push_failed",
                  message: "cannot prove HEAD moved ahead of its checkout pin (missing HEAD or checkout pin); committed HEAD not published",
                };
              } else if (head !== pin) {
                if (typeof prepared.isAncestor !== "function") {
                  outcome.publicationError = {
                    code: "workspace_push_failed",
                    message: "prepared workspace provides no isAncestor(); cannot prove HEAD moved ahead of its checkout pin; committed HEAD not published",
                  };
                } else if (!(await prepared.isAncestor(pin, head))) {
                  outcome.publicationError = {
                    code: "workspace_push_failed",
                    message: `HEAD ${head} is not ahead of its checkout pin ${pin}: pin is not an ancestor of HEAD; committed HEAD not published`,
                  };
                } else {
                  outcome.head = head;
                  const pushed = await prepared.push({});
                  outcome.pushedSha = pushed?.sha ?? head;
                  outcome.head = outcome.pushedSha;
                  outcome.published = true;
                }
              }
            }
          } catch (error) {
            outcome.publicationError = {
              code: error?.code ?? "workspace_push_failed",
              message: error?.message ?? String(error),
            };
          }
        }
      }
    }

    outcome.sessionId = sessionId;
    outcome.resumeId = sessionId;
    if (memoryWait !== null || usageWait !== null || authWait !== null) {
      // Nothing launched: the intended outcome is the queue, not a
      // terminal record. Cleanup below still runs first (grant file,
      // scratch, any prepared checkout), then the claim is released.
      status = "queued";
      reason = memoryWait ?? usageWait ?? authWait;
      exitCode = null;
      adapterFailure = null;
    }
    outcome.memoryWait = memoryWait;
    outcome.authWait = authWait;
    outcome.headroomWait = headroomWait;
    outcome.usageWait = usageWait;
    outcome.intendedStatus = status;
    // One shape on every terminal job: a failed job carries
    // `failure: { code, reason, … }` (adapter tails/exit kept alongside)
    // in the outcome, the dispatcher's status snapshot and the terminal
    // event. Completed/canceled jobs carry no failure.
    if (status === "failed" && memoryWait === null && usageWait === null && authWait === null) {
      if (typeof reason !== "string" || reason.length === 0) {
        reason = failureCode ?? "worker_failed";
      }
      const derivedCode = failureCode
        ?? adapterFailure?.code
        ?? (reason.startsWith("run setup failed")
          ? "run_setup_failed"
          : (/^([a-z][a-z0-9_]*):\s*/.exec(reason)?.[1] ?? "worker_failed"));
      adapterFailure = {
        ...(adapterFailure ?? buildFailure({ exitCode, signal: null }, failureSecrets)),
        code: derivedCode,
        reason,
        // The provider reset rides the structured failure so the
        // dispatcher's cap on the node report uses the same instant
        // this worker observed; its login fingerprint (NOT-1541) rides
        // along so that dispatcher cap is login-bound too.
        ...(derivedCode === USAGE_LIMIT_FAILURE_CODE && Number.isFinite(usageLimitResetAt)
          ? { resetAt: usageLimitResetAt }
          : {}),
        ...(derivedCode === USAGE_LIMIT_FAILURE_CODE && typeof usageLimitLogin === "string"
          && usageLimitLogin ? { capLogin: usageLimitLogin } : {}),
      };
      failureCode = derivedCode;
    } else if (status !== "failed") {
      adapterFailure = null;
    }
    outcome.reason = reason;
    outcome.exitCode = exitCode;
    outcome.failure = adapterFailure;

    // Cleanup, always before completion: stop/release the containment
    // unit, then remove the grant file and the per-run scratch directory.
    if (!handle && this.#launcher) {
      // Last resort: a retained recoverable handle for this job (failed
      // launch whose stop is still due) must not be left live.
      try { handle = this.#launcher.getHandle?.(jobId) ?? null; } catch { handle = null; }
    }
    // Tracks the FINAL stop attempt: a failed first attempt retried to
    // success still releases; only a persistently failing stop withholds.
    let stopOk = true;
    const tryStop = async (candidate) => {
      try {
        await candidate.stop();
        stopOk = true;
        return true;
      } catch (error) {
        stopOk = false;
        outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
        return false;
      }
    };
    if (handle && typeof handle.stop === "function") {
      if (!(await tryStop(handle))) {
        // One immediate retry through the launcher-retained handle: a
        // transient stop failure still releases in-run; only a
        // persistent failure withholds completion below. The budget
        // reservation is never freed directly here — the launcher
        // keeps it until the unit is actually down.
        let retry = handle;
        try { retry = this.#launcher?.getHandle?.(jobId) ?? handle; } catch { retry = handle; }
        if (retry) await tryStop(retry);
      }
    } else if (this.#budget && reservation) {
      try {
        this.#budget.release(jobId);
      } catch (error) {
        stopOk = false;
        outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
      }
    }
    // Containment counts as released only when the final stop attempt
    // succeeded AND no budget reservation survives (the launcher
    // retains both while its stop fails). With neither budget nor
    // handle there is nothing to release.
    const containmentReleased = stopOk && (this.#budget ? !this.#budget.has(jobId) : true);
    outcome.unitReleased = containmentReleased;
    try {
      if (grantFile) rmSync(grantFile, { force: true });
    } catch (error) {
      outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
    }
    outcome.grantFileRemoved = grantFile ? !existsSync(grantFile) : true;
    // Disposable checkout disposal (removes its scratch tree and the
    // in-memory per-run credential) lands before completion, exactly
    // like grant-file/scratch removal.
    if (prepared && typeof prepared.dispose === "function") {
      try {
        await prepared.dispose();
        outcome.workspaceDisposed = true;
      } catch (error) {
        outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
      }
      prepared = null;
    }
    try {
      if (runDir) rmSync(runDir, { recursive: true, force: true });
    } catch (error) {
      outcome.cleanupErrors.push({ code: error?.code ?? "error", message: error?.message ?? String(error) });
    }

    // A live unit must never hide behind a terminal job: when the stop
    // persistently fails, withhold the fenced completion entirely. The
    // running claim is NOT forgotten and the active controller is kept,
    // so the job stays claimed (and budget-reserved) at the dispatcher
    // until containment reconciles — lease expiry or an operator stop
    // of the retained handle — instead of completing over a live unit.
    if (!containmentReleased) {
      outcome.completionWithheld = true;
      outcome.completionError = {
        code: "containment_not_released",
        message: `containment for job ${jobId} was not stopped/released; completion withheld so a live unit is not hidden behind a terminal job`,
      };
      outcome.status = status;
      outcome.completedAfterCleanup = false;
      signal?.removeEventListener?.("abort", onCallerAbort);
      return outcome;
    }

    // Memory / usage-limit wait: no terminal completion. Release the
    // claim back to the dispatcher queue with the wait reason (no
    // failed event, no wake), remember a memory refusal so claimNext
    // re-checks headroom on its bounded poll / completion wake
    // instead of claiming into the same refusal (a usage-limit cap
    // gates claimNext via #cappedRuntimes until its reset), and
    // report the queued outcome.
    if (memoryWait !== null || usageWait !== null || authWait !== null) {
      const waitReason = memoryWait ?? usageWait ?? authWait;
      outcome.completedAfterCleanup = true;
      try {
        if (typeof this.#pull.releaseClaim !== "function") {
          const unavailable = new TypeError("pull node does not support releaseClaim; withholding completion so the job is not failed for a wait that never launched");
          unavailable.code = "release_claim_unavailable";
          throw unavailable;
        }
        const record = await this.#pull.releaseClaim({ ...fence, reason: waitReason });
        outcome.status = record?.status ?? "queued";
        outcome.seq = record?.seq ?? record?.lastSeq ?? null;
        if (memoryWait !== null) this.#waitingForMemory = true;
        if (headroomWait !== null) this.#waitingForHeadroom = headroomWait;
      } catch (error) {
        outcome.completionError = { code: error?.code ?? "error", message: error?.message ?? String(error) };
        if (STALE_CODES.has(error?.code)) {
          outcome.terminalDeduplicated = true;
          outcome.status = (await this.#readbackStatus(job, claim)) ?? status;
        } else {
          outcome.status = status;
        }
      } finally {
        this.#pull.forgetRunning?.(jobId);
        signal?.removeEventListener?.("abort", onCallerAbort);
        this.#active.delete(jobId);
      }
      return outcome;
    }

    // The single fenced completion lands only after cleanup. A dispatcher
    // cancel that already committed wins: the stale completion is absorbed
    // and the committed terminal status is read back, never duplicated.
    outcome.completedAfterCleanup = true;
    try {
      const record = await this.#pull.complete({
        ...fence, status, reason, exitCode,
        ...(outcome.failure ? { failure: outcome.failure } : {}),
        artifactRefs: outcome.artifactRefs,
      });
      outcome.status = record?.status ?? status;
      if (activeOutbox && outcome.status === "completed") {
        // The dispatcher's pre-terminal hook published the staged
        // bundle during complete() (deferred commit runs before
        // complete returns; on a deferred-commit failure complete()
        // throws instead and the callback stays held until descriptor
        // recovery publishes and activates it).
        // Surface the published destination refs on the outcome; the
        // staged refs stay recorded separately.
        try {
          const published = activeOutbox.inspect({ jobId });
          if (published?.status === "published") {
            outcome.outboxManifest = published;
            outcome.publishedDestination = published.destination;
            outcome.artifactRefs = published.artifacts.map((entry) =>
              join(published.destination, entry.filename));
          }
        } catch { /* outcome inspection never fails the completed run */ }
      }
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
