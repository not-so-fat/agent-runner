// Pull-node lease client: outbound claim + 15s heartbeat over a dispatcher.
//
// A tailnet (remote Mac) pull node additionally carries its verified
// peer identity (`peerId`) and configured worker MCP endpoint: both
// are presented at enrolment (binding the issued credential to the
// peer) and the peer rides every later call, so the dispatcher refuses
// a replayed credential from any other identity. Local VPS nodes omit
// both and keep the credential-only behaviour.
//
// A pull node never receives pushed work. It enrols once with a
// single-use enrolment token, keeps the issued identity-bound credential,
// claims work outbound (`claimNext`), and heartbeats every
// HEARTBEAT_INTERVAL_MS (15s) with a capacity snapshot — OS, labels, free
// CPU/RAM/slots, load and CLI login/account — which renews the 180s fenced
// leases of the jobs it reports running. The dispatcher marks the node
// offline and those jobs `lost` after STALE_AFTER_MS (180s) of silence;
// see `expireStaleNodes` in src/jobs.js. Only local VPS nodes are
// supported initially.
//
// This module opens no sockets and starts no timer until `start()` is
// called; the scheduler is injectable so tests run on virtual time.

import {
  ENROLMENT_TOKEN_TTL_MS,
  HEARTBEAT_INTERVAL_MS,
  LEASE_MS,
  STALE_AFTER_MS,
} from "./jobs.js";
import { evaluateHeadroom, projectHeadroomSample } from "./headroom.js";

export { ENROLMENT_TOKEN_TTL_MS, HEARTBEAT_INTERVAL_MS, LEASE_MS, STALE_AFTER_MS };

/** A heartbeat taking longer than this (measured from when it was due) is logged. */
export const HEARTBEAT_SLOW_MS = 5_000;

const SNAPSHOT_FIELDS = [
  "os", "labels", "freeCpu", "freeRamMb", "freeSlots",
  "load", "cliLogin", "cliAccount", "runtimeCapabilities", "runnerVersion",
  "headroom", "nodeProfile",
];

function pickSnapshot(source) {
  const out = {};
  if (!source || typeof source !== "object") return out;
  for (const field of SNAPSHOT_FIELDS) {
    if (source[field] !== undefined) out[field] = source[field];
  }
  return out;
}

export class PullNode {
  #dispatcher;
  #nodeId;
  #credential;
  #enrolmentToken;
  #enrolFields;
  #snapshot;
  #peerId;
  #mcpEndpoint;
  #heartbeatIntervalMs;
  #setIntervalFn;
  #clearIntervalFn;
  #timer = null;
  #running = new Set();
  // Memory-wait gate (production node loop claims through PullNode
  // directly, bypassing LocalWorker.claimNext): after a claim is
  // released back to queued for insufficient memory, claimNext claims
  // nothing while the injected `memoryShortfall()` checker still
  // reports a memory-only shortfall. The checker
  // re-runs on every claim attempt (poll interval / completion wake),
  // so claiming resumes as soon as headroom recovers. Without a
  // checker the gate never blocks.
  #memoryShortfall = null;
  #waitingForMemory = null;
  // Fresh local headroom sample + limits (NOT-1728): when a sampler
  // is configured, claimNext refuses locally before claiming while
  // the fresh sample is beyond the limits, and heartbeats carry the
  // sampler's sample when the snapshot does not supply one.
  #headroomSampler = null;
  #headroomLimits = undefined;
  #headroomFreshAfterMs = undefined;
  #log = () => {};
  #now = Date.now;
  #nextHeartbeatDueAt = null;

  constructor({
    dispatcher, nodeId, credential, enrolmentToken, enrol, snapshot, peerId, mcpEndpoint,
    heartbeatIntervalMs = HEARTBEAT_INTERVAL_MS,
    setIntervalFn = setInterval, clearIntervalFn = clearInterval,
    memoryShortfall = null,
    headroomSampler = null,
    headroomLimits = undefined,
    headroomFreshAfterMs = undefined,
    log = () => {},
    now = Date.now,
  } = {}) {
    if (!dispatcher || typeof dispatcher.heartbeatNode !== "function"
      || typeof dispatcher.claimNext !== "function") {
      throw new TypeError("PullNode requires a dispatcher with heartbeatNode and claimNext");
    }
    if (typeof nodeId !== "string" || nodeId.length === 0) {
      throw new TypeError("nodeId must be a non-empty string");
    }
    if (!Number.isFinite(heartbeatIntervalMs) || heartbeatIntervalMs <= 0) {
      throw new TypeError("heartbeatIntervalMs must be a positive finite number");
    }
    if (memoryShortfall !== null && memoryShortfall !== undefined && typeof memoryShortfall !== "function") {
      throw new TypeError("memoryShortfall must be a function () => boolean when present");
    }
    this.#memoryShortfall = typeof memoryShortfall === "function" ? memoryShortfall : null;
    if (headroomSampler !== null && headroomSampler !== undefined && typeof headroomSampler !== "function") {
      throw new TypeError("headroomSampler must be a function when present");
    }
    this.#headroomSampler = typeof headroomSampler === "function" ? headroomSampler : null;
    this.#headroomLimits = headroomLimits;
    this.#headroomFreshAfterMs = headroomFreshAfterMs;
    this.#log = typeof log === "function" ? log : () => {};
    this.#now = typeof now === "function" ? now : Date.now;
    this.#dispatcher = dispatcher;
    this.#nodeId = nodeId;
    this.#credential = credential;
    this.#enrolmentToken = enrolmentToken;
    this.#enrolFields = enrol ?? {};
    this.#snapshot = snapshot;
    this.#peerId = peerId;
    this.#mcpEndpoint = mcpEndpoint;
    this.#heartbeatIntervalMs = heartbeatIntervalMs;
    this.#setIntervalFn = setIntervalFn;
    this.#clearIntervalFn = clearIntervalFn;
    this.running = false;
    this.lastHeartbeatError = null;
  }

  get nodeId() { return this.#nodeId; }
  get credential() { return this.#credential; }
  get heartbeatIntervalMs() { return this.#heartbeatIntervalMs; }
  get peerId() { return this.#peerId; }
  get mcpEndpoint() { return this.#mcpEndpoint; }
  get runningJobIds() { return [...this.#running]; }

  #resolveSnapshot() {
    const fromFn = typeof this.#snapshot === "function" ? this.#snapshot() : this.#snapshot;
    return pickSnapshot(fromFn);
  }

  // Fresh local sample from the configured sampler, or null. The
  // sampler receives the ids this node currently reports running so
  // its running count matches the heartbeat's. `fresh` bypasses any
  // sampler cache (admission gates only): a cached reading can never
  // hide pressure that landed after it was measured.
  #sampleHeadroom(runningJobIds, { fresh = false } = {}) {
    if (this.#headroomSampler === null) return null;
    try {
      return projectHeadroomSample(this.#headroomSampler({ runningJobIds, fresh }));
    } catch {
      return null;
    }
  }

  #headroomEvaluation(runningJobIds) {
    const sample = this.#sampleHeadroom(runningJobIds, { fresh: true });
    return evaluateHeadroom(sample, {
      limits: this.#headroomLimits,
      ...(this.#headroomFreshAfterMs !== undefined ? { freshAfterMs: this.#headroomFreshAfterMs } : {}),
    });
  }

  /**
   * Enrol with the single-use enrolment token and adopt the issued
   * identity-bound credential. Reusing the token fails in the dispatcher.
   */
  async enrol() {
    if (typeof this.#enrolmentToken !== "string" || this.#enrolmentToken.length === 0) {
      throw new TypeError("enrol() requires an enrolmentToken");
    }
    if (typeof this.#dispatcher.enrolNodeWithToken !== "function") {
      throw new TypeError("dispatcher does not support enrolNodeWithToken");
    }
    const snap = this.#resolveSnapshot();
    const record = await this.#dispatcher.enrolNodeWithToken({
      enrolmentToken: this.#enrolmentToken,
      nodeId: this.#nodeId,
      capabilities: this.#enrolFields.capabilities ?? snap.capabilities ?? [],
      labels: this.#enrolFields.labels ?? snap.labels ?? {},
      kind: this.#enrolFields.kind,
      os: this.#enrolFields.os ?? snap.os,
      freeCpu: this.#enrolFields.freeCpu ?? snap.freeCpu,
      freeRamMb: this.#enrolFields.freeRamMb ?? snap.freeRamMb,
      freeSlots: this.#enrolFields.freeSlots ?? snap.freeSlots,
      load: this.#enrolFields.load ?? snap.load,
      cliLogin: this.#enrolFields.cliLogin ?? snap.cliLogin,
      cliAccount: this.#enrolFields.cliAccount ?? snap.cliAccount,
      runtimeCapabilities: this.#enrolFields.runtimeCapabilities ?? snap.runtimeCapabilities,
      runnerVersion: this.#enrolFields.runnerVersion ?? snap.runnerVersion,
      headroom: this.#enrolFields.headroom ?? snap.headroom,
      nodeProfile: this.#enrolFields.nodeProfile ?? snap.nodeProfile,
      peerId: this.#peerId ?? this.#enrolFields.peerId,
      mcpEndpoint: this.#mcpEndpoint ?? this.#enrolFields.mcpEndpoint,
    });
    if (record && typeof record.credential === "string") this.#credential = record.credential;
    return record;
  }

  /**
   * Send one heartbeat snapshot; renews leases of reported running jobs.
   * A heartbeat that fails or whose duration — measured from when it
   * was due (`dueAt`, supplied by the loop; manual calls are due when
   * invoked) — exceeds HEARTBEAT_SLOW_MS logs one line with the due
   * time, the duration, the error if any, and how long the main thread
   * was blocked (late start past the due time plus the synchronous
   * snapshot/sample time inside this call) (NOT-2007).
   */
  async heartbeatNow({ dueAt } = {}) {
    const startedAt = this.#now();
    const due = Number.isFinite(dueAt) ? dueAt : startedAt;
    const snapshotStartedAt = this.#now();
    let snapshotBlockedMs;
    let record;
    try {
      const raw = typeof this.#snapshot === "function" ? this.#snapshot() : this.#snapshot;
      const snap = pickSnapshot(raw);
      // Cursor and Muse can wait for a workspace lock before the launcher
      // reserves a unit. Renew those claims alongside the budget snapshot.
      const runningJobIds = [...new Set([...this.#running, ...(raw?.runningJobIds ?? [])])];
      if (snap.headroom === undefined) {
        const sampled = this.#sampleHeadroom(runningJobIds);
        if (sampled !== null) snap.headroom = sampled;
      }
      snapshotBlockedMs = this.#now() - snapshotStartedAt;
      record = await this.#dispatcher.heartbeatNode({
        nodeId: this.#nodeId,
        credential: this.#credential,
        peerId: this.#peerId,
        ...snap,
        runningJobIds,
      });
    } catch (error) {
      // One catch around snapshot preparation (snapshot callback,
      // pickSnapshot, runningJobIds) and the dispatcher call, so every
      // failure path logs the heartbeat-failed line before rejecting.
      this.#logHeartbeat(due, startedAt, snapshotBlockedMs ?? this.#now() - snapshotStartedAt, error);
      throw error;
    }
    this.lastHeartbeatError = null;
    this.#logHeartbeat(due, startedAt, snapshotBlockedMs, null);
    return record;
  }

  #logHeartbeat(dueAt, startedAt, snapshotBlockedMs, error) {
    const durationMs = this.#now() - dueAt;
    if (error === null && !(durationMs > HEARTBEAT_SLOW_MS)) return;
    const blockedMs = Math.max(0, startedAt - dueAt) + Math.max(0, snapshotBlockedMs);
    const at = new Date(dueAt).toISOString();
    this.#log(error !== null && error !== undefined
      ? `agent-runner node ${this.#nodeId}: heartbeat failed at ${at} durationMs=${durationMs} blockedMs=${blockedMs} error=${error?.message ?? String(error)}`
      : `agent-runner node ${this.#nodeId}: heartbeat slow at ${at} durationMs=${durationMs} blockedMs=${blockedMs}`);
  }

  /** Outbound pull claim. Tracks the claimed job for heartbeat renewal. */
  async claimNext() {
    if (this.#waitingForMemory !== null) {
      let waiting = false;
      if (this.#memoryShortfall) {
        try { waiting = Boolean(this.#memoryShortfall()); } catch { waiting = false; }
      }
      if (waiting) return null;
      this.#waitingForMemory = null;
    }
    // Fresh local headroom gate (NOT-1728): with a sampler configured,
    // claim nothing while the node's own fresh resources are beyond
    // its limits — the dispatcher judges the last heartbeat the same
    // way, and this closes the window since that heartbeat. No claim
    // is attempted, so no attempt is burned.
    if (this.#headroomSampler !== null) {
      const verdict = this.#headroomEvaluation([...this.#running]);
      if (!verdict.ok) return null;
    }
    const claim = await this.#dispatcher.claimNext({
      nodeId: this.#nodeId,
      credential: this.#credential,
      peerId: this.#peerId,
    });
    if (claim && claim.jobId) this.#running.add(claim.jobId);
    return claim;
  }

  /** Alias for claimNext. */
  async claim() { return this.claimNext(); }

  /** Drain this node at the dispatcher: no new claims, current fence finishes. */
  async drain() {
    return this.#dispatcher.drainNode({ nodeId: this.#nodeId, credential: this.#credential, peerId: this.#peerId });
  }

  /** Clear a dispatcher drain on this node. */
  async undrain() {
    return this.#dispatcher.undrainNode({ nodeId: this.#nodeId, credential: this.#credential, peerId: this.#peerId });
  }

  /** Append a sequenced log event under the claimed job's fence. */
  async appendLog({ jobId, attemptId, fencingToken, stream, text } = {}) {
    return this.#dispatcher.appendLog({
      jobId, nodeId: this.#nodeId, credential: this.#credential, peerId: this.#peerId, attemptId, fencingToken, stream, text,
    });
  }

  /** Append a sequenced artifact event under the claimed job's fence. */
  async appendArtifact({ jobId, attemptId, fencingToken, artifactRef, mediaType, sizeBytes } = {}) {
    return this.#dispatcher.appendArtifact({
      jobId, nodeId: this.#nodeId, credential: this.#credential, peerId: this.#peerId, attemptId, fencingToken, artifactRef, mediaType, sizeBytes,
    });
  }

  /** Stop heartbeat-renewing a job locally without completing it. */
  forgetRunning(jobId) {
    return this.#running.delete(jobId);
  }

  /**
   * Release a claimed job back to the dispatcher queue (memory-floor
   * refusal): the job returns to `queued` with the wait reason, no
   * terminal record and no wake. Stops heartbeat-renewing it locally.
   */
  async releaseClaim({ jobId, attemptId, fencingToken, reason } = {}) {
    if (typeof this.#dispatcher.releaseClaim !== "function") {
      throw new TypeError("dispatcher does not support releaseClaim");
    }
    const record = await this.#dispatcher.releaseClaim({
      jobId, nodeId: this.#nodeId, credential: this.#credential, peerId: this.#peerId,
      attemptId, fencingToken, reason,
    });
    if (jobId) this.#running.delete(jobId);
    // Arm the memory gate: claimNext stays idle (re-checking on each
    // poll/completion wake) until the checker reports headroom back.
    this.#waitingForMemory = true;
    return record;
  }

  /** Alias for releaseClaim. */
  async requeueClaim(args) { return this.releaseClaim(args); }

  /** Complete a claimed job under its fence; stops heartbeat renewal. */
  async complete(completion = {}) {
    const record = await this.#dispatcher.complete({
      ...completion,
      nodeId: this.#nodeId,
      credential: this.#credential,
      peerId: completion.peerId ?? this.#peerId,
    });
    if (completion.jobId) this.#running.delete(completion.jobId);
    return record;
  }

  /** Start the heartbeat loop (unref'd by default scheduler). */
  start() {
    if (this.running) return this;
    this.running = true;
    this.#nextHeartbeatDueAt = this.#now() + this.#heartbeatIntervalMs;
    this.#timer = this.#setIntervalFn(() => {
      const tickAt = this.#now();
      const dueAt = this.#nextHeartbeatDueAt ?? tickAt;
      // Advance by one cadence from the due time; beats missed while
      // the thread was blocked coalesce into this one late start, so
      // the next due time re-anchors ahead of now instead of firing
      // catch-up beats back to back.
      this.#nextHeartbeatDueAt = dueAt + this.#heartbeatIntervalMs <= tickAt
        ? tickAt + this.#heartbeatIntervalMs
        : dueAt + this.#heartbeatIntervalMs;
      this.heartbeatNow({ dueAt }).catch((error) => { this.lastHeartbeatError = error; });
    }, this.#heartbeatIntervalMs);
    this.#timer?.unref?.();
    return this;
  }

  stop() {
    this.running = false;
    this.#nextHeartbeatDueAt = null;
    if (this.#timer !== null) {
      this.#clearIntervalFn(this.#timer);
      this.#timer = null;
    }
    return this;
  }
}

export function createPullNode(options) {
  return new PullNode(options);
}

export default PullNode;
