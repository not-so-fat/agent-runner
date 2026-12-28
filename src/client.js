// Request/response client over an injected transport.
//
// A transport is any object providing `send(message)` and, optionally,
// `onMessage(handler)` returning an unsubscribe function. Responses are
// correlated to requests by `payload.replyTo`. The client starts no timers
// unless a request passes `timeoutMs`, and never opens sockets itself.

import { createHash } from "node:crypto";
import {
  CONTRACT_VERSION,
  MESSAGE_TYPES,
  TERMINAL_JOB_STATUSES,
  createAttemptCompletion,
  createCursor,
  encodeCursor,
  parseCursor,
  validateAttemptCompletion,
  validateEvent,
  validateGrant,
  validateJobStatus,
  createMessage,
} from "./protocol.js";
import {
  createFleetCursor,
  encodeFleetCursor,
  parseFleetCursor,
  validateFleetHealthEvent,
  validateFleetSnapshot,
} from "./fleet.js";
import {
  grantDeckErrorsForV2,
  validateJobV2,
} from "./contract.js";

export class Client {
  #send;
  #now;
  #idGenerator;
  #pending = new Map();
  #subscribers = new Set();
  #unsubscribe = null;

  constructor({ transport, send, onMessage, now = Date.now, idGenerator } = {}) {
    if (typeof send === "function") {
      this.#send = send;
    } else if (transport && typeof transport.send === "function") {
      this.#send = (message) => transport.send(message);
    } else {
      throw new TypeError("client requires a transport with send(message) or a send function");
    }
    this.#now = now;
    this.#idGenerator = idGenerator;
    const subscribe =
      onMessage ?? (transport && typeof transport.onMessage === "function"
        ? transport.onMessage.bind(transport)
        : null);
    if (subscribe) {
      const unsubscribe = subscribe((message) => this.#receive(message));
      this.#unsubscribe = typeof unsubscribe === "function" ? unsubscribe : null;
    }
  }

  #stamp() {
    return { now: this.#now, idGenerator: this.#idGenerator };
  }

  /** Send a fire-and-forget message. Returns the sent message. */
  notify(type, payload = {}) {
    const message = createMessage(type, payload, this.#stamp());
    this.#send(message);
    return message;
  }

  /**
   * Send a request and resolve with the response message whose
   * `payload.replyTo` equals the request id. Rejects on send failure,
   * on close, or after `timeoutMs` when a positive timeout is given.
   */
  request(type, payload = {}, { timeoutMs = 0 } = {}) {
    const message = createMessage(type, payload, this.#stamp());
    return new Promise((resolve, reject) => {
      let timer = null;
      const settle = (finish, value) => {
        if (timer !== null) clearTimeout(timer);
        this.#pending.delete(message.id);
        finish(value);
      };
      if (timeoutMs > 0) {
        timer = setTimeout(
          () => settle(reject, new Error(`request ${message.id} timed out after ${timeoutMs}ms`)),
          timeoutMs,
        );
        timer.unref?.();
      }
      this.#pending.set(message.id, {
        resolve: (value) => settle(resolve, value),
        reject: (value) => settle(reject, value),
      });
      try {
        Promise.resolve(this.#send(message)).catch((error) => settle(reject, error));
      } catch (error) {
        settle(reject, error);
      }
    });
  }

  /** Alias for request(). */
  call(type, payload, options) {
    return this.request(type, payload, options);
  }

  /** Feed an inbound message for transports without onMessage subscribe. */
  handleMessage(message) {
    this.#receive(message);
  }

  /**
   * Subscribe to every inbound message (responses and streamed events).
   * Returns an unsubscribe function. Subscriber errors are isolated so one
   * bad handler cannot break response routing for the others.
   */
  subscribe(handler) {
    if (typeof handler !== "function") {
      throw new TypeError("subscriber must be a function");
    }
    this.#subscribers.add(handler);
    return () => this.#subscribers.delete(handler);
  }

  #receive(message) {
    for (const handler of [...this.#subscribers]) {
      try {
        handler(message);
      } catch {
        // Isolated: a subscriber failure must not break reply routing.
      }
    }
    const replyTo = message?.payload?.replyTo;
    if (typeof replyTo !== "string") return;
    this.#pending.get(replyTo)?.resolve(message);
  }

  get pendingCount() {
    return this.#pending.size;
  }

  close() {
    this.#unsubscribe?.();
    this.#unsubscribe = null;
    for (const entry of [...this.#pending.values()]) {
      entry.reject(new Error("client closed"));
    }
    this.#pending.clear();
    this.#subscribers.clear();
  }
}

export function createClient(options) {
  return new Client(options);
}

// ---------------------------------------------------------------------------
// Typed submit client: submit/status/list/wait/cancel/resume/transfer/
// retarget/capacity/drain plus the Dealer stream and completion
// primitives, all over one injected transport and one authenticated owner.
//
// Owner authentication: the client is constructed with an authenticated
// `ownerId` and either a v1 `grant` object or an opaque `authReference`
// bound to a `grantId` — ownerId alone is never sufficient and every
// operation fails locally with OwnerAuthError until a credential is
// present. The credential is sent only inside the request
// envelope (`payload.auth`) and is never included in results or error
// messages. `wakeTarget` is an opaque caller-owned handle (string or
// object) passed through to the service untouched; this library never
// parses, dereferences or prints it beyond echoing the caller's own value
// back in submit/status results.
//
// ---------------------------------------------------------------------------

/** Wire types used by the typed submit client. */
export const SUBMIT_TYPES = Object.freeze({
  SUBMIT: MESSAGE_TYPES.JOB_REQUEST,
  STATUS: "job.status",
  LIST: "job.list",
  CANCEL: "job.cancel",
  RESUME: "job.resume",
  TRANSFER: "job.transfer",
  RETARGET_CALLBACK: "job.callback.retarget",
  EVENTS_READ: "events.read",
  CAPACITY: "job.capacity",
  DRAIN: "node.drain",
  FLEET_SNAPSHOT: "fleet.snapshot",
  FLEET_HEALTH: "fleet.health.read",
  COMPLETE_ATTEMPT: MESSAGE_TYPES.ATTEMPT_COMPLETE,
  STAGE_INPUT_FILE: "job.inputFile.stage",
  WORKER_DECKS_LIST: "workerDecks.list",
});

/** Base error for typed submit operations. Carries a stable `code`. */
export class SubmitError extends Error {
  constructor(message, { code = "submit_error", jobId } = {}) {
    super(message);
    this.name = new.target.name;
    this.code = code;
    if (jobId !== undefined) this.jobId = jobId;
  }
}

/** Owner authentication failed locally or was rejected by the service. */
export class OwnerAuthError extends SubmitError {
  constructor(message = "owner authentication failed", options = {}) {
    super(message, { code: "owner_unauthorized", ...options });
  }
}

/** The node/session a job would resume on is unavailable. */
export class ResumeUnavailableError extends SubmitError {
  constructor(message, { jobId, resumeSessionId } = {}) {
    super(message, { code: "resume_node_unavailable", jobId });
    if (resumeSessionId !== undefined) this.resumeSessionId = resumeSessionId;
  }
}

/** The referenced job does not exist on the service. */
export class JobNotFoundError extends SubmitError {
  constructor(message, { jobId } = {}) {
    super(message, { code: "job_not_found", jobId });
  }
}

/** A compare-and-swap owner transfer lost the race (stale expected owner). */
export class OwnerConflictError extends SubmitError {
  constructor(message = "owner transfer conflict", { jobId } = {}) {
    super(message, { code: "owner_conflict", jobId });
  }
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

function normalizeCursor(cursor, { jobId } = {}) {
  if (cursor === undefined || cursor === null) {
    return createCursor({ jobId, afterSeq: 0 });
  }
  const parsed = typeof cursor === "string" ? parseCursor(cursor) : cursor;
  const errors = [];
  if (!isNonEmptyString(parsed?.jobId)) errors.push("cursor jobId must be a non-empty string");
  if (!Number.isInteger(parsed?.afterSeq) || parsed.afterSeq < 0) {
    errors.push("cursor afterSeq must be a non-negative integer");
  }
  if (jobId !== undefined && parsed?.jobId !== jobId) {
    errors.push("cursor jobId must match the requested jobId");
  }
  if (errors.length > 0) {
    throw new TypeError(`invalid cursor: ${errors.join("; ")}`);
  }
  return createCursor({ jobId: parsed.jobId, afterSeq: parsed.afterSeq });
}

function cursorFor(jobId, seq) {
  return encodeCursor(createCursor({ jobId, afterSeq: Number.isInteger(seq) && seq > 0 ? seq : 0 }));
}

function checkedEvent(event) {
  const check = validateEvent(event);
  if (!check.ok) {
    throw new SubmitError(`invalid event in stream: ${check.errors.join("; ")}`, {
      code: "invalid_event",
      jobId: event?.jobId,
    });
  }
  return event;
}

function terminalResultOf(event) {
  return {
    jobId: event.jobId,
    runId: event.jobId,
    status: event.payload.status,
    reason: event.payload.reason ?? null,
    ...(event.payload.failure ? { failure: event.payload.failure } : {}),
    ...(Number.isInteger(event.payload.exitCode) ? { exitCode: event.payload.exitCode } : {}),
    seq: event.seq,
    cursor: cursorFor(event.jobId, event.seq),
    event,
  };
}

/**
 * Typed submit client over a common injected transport.
 *
 * Construct with `{ transport, ownerId, grant }` for a full v1 grant, or
 * `{ transport, ownerId, grantId, authReference }` for an opaque credential
 * bound to a grant id. A `Client` instance may be supplied instead of a
 * transport (`{ client, ... }`). The underlying generic client is exposed
 * as `.client` for callers that also need raw request/response access.
 */
export class SubmitClient {
  #client;
  #now;
  #ownerId;
  #grantId;
  #authReference;
  #grant;

  constructor({ client, transport, send, onMessage, ownerId, grant, grantId, authReference, now = Date.now, idGenerator } = {}) {
    this.#client = client ?? new Client({ transport, send, onMessage, now, idGenerator });
    this.#now = now;
    this.#grant = grant ?? null;
    if (grant) {
      this.#ownerId = ownerId ?? grant.subject?.id;
      this.#grantId = grantId ?? grant.id;
      this.#authReference = authReference ?? grant.reference;
    } else {
      this.#ownerId = ownerId;
      this.#grantId = grantId;
      this.#authReference = authReference;
    }
    Object.defineProperty(this, "client", { value: this.#client, enumerable: true });
  }

  #auth() {
    if (!isNonEmptyString(this.#ownerId)) {
      throw new OwnerAuthError("owner authentication required: no authenticated ownerId");
    }
    // OwnerId alone is never a credential — impersonating a known owner
    // must fail before anything is sent. A full grant object is validated
    // locally first (shape, expiry, revocation, subject binding); the
    // opaque path requires both grantId and its authReference. Either
    // way the envelope always carries grantId + reference for the service
    // to verify, and rejected messages never echo the credential.
    if (isObject(this.#grant)) {
      this.#assertGrantCurrent();
      if (!isNonEmptyString(this.#grantId) || !isNonEmptyString(this.#authReference)) {
        throw new OwnerAuthError(
          "owner authentication required: validated grant or grantId + authReference required",
        );
      }
    } else if (this.#grant !== null && this.#grant !== undefined) {
      throw new OwnerAuthError("owner grant rejected: grant must be an object");
    } else if (!isNonEmptyString(this.#grantId) || !isNonEmptyString(this.#authReference)) {
      throw new OwnerAuthError(
        "owner authentication required: validated grant or grantId + authReference required",
      );
    }
    return { ownerId: this.#ownerId, grantId: this.#grantId, reference: this.#authReference };
  }

  #assertGrantCurrent() {
    if (!isObject(this.#grant)) return;
    const check = validateGrant(this.#grant, { now: this.#now });
    if (!check.ok) {
      throw new OwnerAuthError(`owner grant rejected: ${check.errors.join("; ")}`);
    }
    if (this.#grant.subject?.id !== this.#ownerId) {
      throw new OwnerAuthError("owner grant subject does not match the authenticated owner");
    }
  }

  async #request(type, payload, { timeoutMs = 0 } = {}) {
    // Transport exceptions and service diagnostics can echo the entire auth
    // envelope. Only expose local messages and recognized service codes.
    let response;
    try {
      response = await this.#client.request(type, payload, { timeoutMs });
    } catch {
      throw new SubmitError("transport request failed", { code: "transport_error" });
    }
    const p = response.payload ?? {};
    const error = isObject(p.error) ? p.error : null;
    const code = error?.code ?? p.code;
    if (error || code || typeof p.error === "string") {
      const jobId = payload.jobId ?? payload.job?.id ?? payload.completion?.jobId;
      if (code === "owner_unauthorized") throw new OwnerAuthError(undefined, { jobId });
      if (code === "owner_conflict") throw new OwnerConflictError(undefined, { jobId });
      if (code === "resume_node_unavailable") {
        const affinity = p.resumeSessionId ?? error?.resumeSessionId;
        const resumeSessionId = affinity && !JSON.stringify(affinity).includes(this.#authReference) ? affinity : undefined;
        throw new ResumeUnavailableError("resume node unavailable", { jobId, resumeSessionId });
      }
      if (code === "job_not_found") throw new JobNotFoundError("job not found", { jobId });
      // Unschedulable rejections carry the per-node eligibility reasons
      // (node ids + templated sign-in reasons only, never secrets).
      if (code === "unschedulable") {
        throw new SubmitError(String(error?.message ?? "unschedulable"), { code, jobId });
      }
      // `deck_key_missing` carries the deck UUID and the deck-key fix
      // (no key material): surface both rather than flattening the code.
      if (code === "deck_key_missing") {
        throw new SubmitError(String(error?.message ?? "deck_key_missing"), { code, jobId });
      }
      // Input-file refusals name the path/offset (no bytes): surface them.
      if (["input_file_missing", "input_file_integrity_mismatch", "input_file_offset_mismatch"].includes(code)) {
        throw new SubmitError(String(error?.message ?? code), { code, jobId });
      }
      // Shared worker-deck policy refusals (NOT-1485) are the caller's to
      // reconcile (refresh grants/policy, then retry): surface them.
      if (typeof code === "string" && code.startsWith("worker_deck_")) {
        throw new SubmitError(String(error?.message ?? code), { code, jobId });
      }
      const safeCode = ["invalid_job", "job_terminal", "unsupported_type"].includes(code) ? code : "service_error";
      throw new SubmitError("service request failed", { code: safeCode, jobId });
    }
    return p;
  }

  #snapshotResult(snapshot) {
    const check = validateJobStatus(snapshot);
    if (!check.ok) {
      throw new SubmitError(`invalid job status snapshot: ${check.errors.join("; ")}`, {
        code: "invalid_status",
        jobId: snapshot?.jobId,
      });
    }
    const result = {
      jobId: snapshot.jobId,
      runId: snapshot.jobId,
      status: snapshot.status,
      reason: snapshot.reason ?? null,
      // Dispatcher placement (jobs.current_node_id); null when the job
      // is unassigned — snapshotted absence never invents a node.
      currentNodeId: isNonEmptyString(snapshot.currentNodeId) ? snapshot.currentNodeId : null,
      seq: snapshot.seq,
      cursor: cursorFor(snapshot.jobId, snapshot.seq),
    };
    if (snapshot.wakeTarget !== undefined) result.wakeTarget = snapshot.wakeTarget;
    if (snapshot.failure) result.failure = snapshot.failure;
    return result;
  }

  /** Current status snapshot for one job. */
  async status(jobId, { timeoutMs = 0 } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(SUBMIT_TYPES.STATUS, { jobId, auth }, { timeoutMs });
    return this.#snapshotResult(p.status ?? p);
  }

  /** Status snapshots for every job visible to the authenticated owner. */
  async list({ timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(SUBMIT_TYPES.LIST, { auth }, { timeoutMs });
    if (!Array.isArray(p.jobs)) {
      throw new SubmitError("invalid job list: jobs must be an array", { code: "invalid_status" });
    }
    return p.jobs.map((snapshot) => this.#snapshotResult(snapshot));
  }

  /**
   * Cancel a job. Resolves with the terminal result actually reached
   * (`{ jobId, runId, status: "canceled", reason, seq, cursor, event }`),
   * or with the pre-existing terminal result when the job already finished.
   */
  async cancel(jobId, { timeoutMs = 0 } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(SUBMIT_TYPES.CANCEL, { jobId, auth }, { timeoutMs });
    if (p.event) return terminalResultOf(checkedEvent(p.event));
    return this.#snapshotResult(p.status ?? p);
  }

  /**
   * Resume event reading from a cursor: resolves with the events after the
   * cursor, the next cursor and the current status snapshot. Rejects with
   * ResumeUnavailableError when the job's resume node/session is unavailable.
   */
  async resume(jobId, { cursor, wakeTarget, timeoutMs = 0 } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const from = normalizeCursor(cursor, { jobId });
    const payload = { jobId, cursor: from, auth };
    if (wakeTarget !== undefined) payload.wakeTarget = structuredClone(wakeTarget);
    const p = await this.#request(SUBMIT_TYPES.RESUME, payload, { timeoutMs });
    const events = (p.events ?? []).map((event) => checkedEvent(event));
    const lastSeq = events.at(-1)?.seq ?? from.afterSeq;
    return {
      jobId,
      runId: jobId,
      events,
      cursor: cursorFor(jobId, p.afterSeq ?? lastSeq),
      status: p.status ? this.#snapshotResult(p.status) : undefined,
    };
  }

  /**
   * Scoped shared worker-deck read (NOT-1485): the caller-first
   * {id, name} array for the authenticated grant's caller, intersected
   * with the grant's provisioned decks. The caller is derived by the
   * dispatcher from the grant registration — never supplied here — so
   * one leader's read cannot enumerate another caller's approvals.
   * Resolves `{ callerId, revision, decks }`.
   */
  async listWorkerDecks({ timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(SUBMIT_TYPES.WORKER_DECKS_LIST, { auth }, { timeoutMs });
    return {
      callerId: p.callerId ?? null,
      revision: p.revision ?? null,
      decks: Array.isArray(p.decks) ? p.decks : [],
    };
  }

  /**
   * Aggregate capacity snapshot across enrolled nodes, optionally for a
   * (possibly synthetic) `job` — `{ clientId, placement, labels, ... }` —
   * or `{ clientId, accountId, labels }` identifying the work whose
   * per-node eligibility the operator wants to inspect. Resolves with
   * `{ nodes, status, admissible, chosenNodeId, labels, account }`
   * (the trailing fields default when the service omits them).
   */
  async capacity({ job, clientId, accountId, labels, timeoutMs = 0 } = {}) {
    if (job !== undefined && !isObject(job)) throw new TypeError("capacity job must be an object when present");
    if (labels !== undefined && !isObject(labels)) throw new TypeError("capacity labels must be an object when present");
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const payload = { auth };
    if (job !== undefined) payload.job = structuredClone(job);
    if (clientId !== undefined) payload.clientId = clientId;
    if (accountId !== undefined) payload.accountId = accountId;
    if (labels !== undefined) payload.labels = { ...labels };
    const p = await this.#request(SUBMIT_TYPES.CAPACITY, payload, { timeoutMs });
    return {
      nodes: p.nodes ?? [],
      status: p.status ?? null,
      admissible: p.admissible ?? false,
      chosenNodeId: p.chosenNodeId ?? null,
      labels: p.labels ?? {},
      account: p.account ?? null,
    };
  }

  /** Drain a node (or the default node): stop admission, report running jobs. */
  async drain({ nodeId, timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const payload = { auth };
    if (nodeId !== undefined) payload.nodeId = nodeId;
    const p = await this.#request(SUBMIT_TYPES.DRAIN, payload, { timeoutMs });
    return {
      drained: p.drained ?? true,
      nodeId: p.nodeId ?? nodeId ?? null,
      runningJobIds: p.runningJobIds ?? [],
    };
  }

  /**
   * Fleet snapshot: healthy/drained/offline nodes, running jobs, queued
   * jobs with their reasons and per-account quota counted once per
   * account. The snapshot is validated on arrival — a payload carrying a
   * prompt, wake target, credential or other secret-bearing key is
   * rejected as `invalid_fleet` instead of being handed to the caller.
   */
  async fleet({ timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(SUBMIT_TYPES.FLEET_SNAPSHOT, { auth }, { timeoutMs });
    const snapshot = p.snapshot ?? p.fleet;
    const check = validateFleetSnapshot(snapshot);
    if (!check.ok) {
      throw new SubmitError(`invalid fleet snapshot: ${check.errors.join("; ")}`, { code: "invalid_fleet" });
    }
    return snapshot;
  }

  /** Alias for fleet(). */
  async fleetSnapshot(options) { return this.fleet(options); }

  /**
   * Deduplicated fleet health events after a cursor (encoded fleet
   * cursor, a cursor object, or `afterSeq`): `node_lost`, `login_expired`
   * and `account_capped` transitions, one event per incident, replayed
   * by sequence so a reconnect loses none. Resolves with
   * `{ events, afterSeq, cursor }`.
   */
  async fleetEvents({ cursor, afterSeq, timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    let from = 0;
    if (cursor !== undefined && cursor !== null) {
      from = (typeof cursor === "string" ? parseFleetCursor(cursor) : createFleetCursor(cursor)).afterSeq;
    } else if (afterSeq !== undefined && afterSeq !== null) {
      if (!Number.isInteger(afterSeq) || afterSeq < 0) {
        throw new TypeError("fleet cursor afterSeq must be a non-negative integer");
      }
      from = afterSeq;
    }
    const p = await this.#request(
      SUBMIT_TYPES.FLEET_HEALTH,
      { cursor: createFleetCursor({ afterSeq: from }), afterSeq: from, auth },
      { timeoutMs },
    );
    if (!Array.isArray(p.events)) {
      throw new SubmitError("invalid fleet health events: events must be an array", { code: "invalid_fleet" });
    }
    const events = p.events.map((event) => {
      const check = validateFleetHealthEvent(event);
      if (!check.ok) {
        throw new SubmitError(`invalid fleet health event: ${check.errors.join("; ")}`, { code: "invalid_fleet" });
      }
      return event;
    });
    const last = Number.isInteger(p.afterSeq) ? p.afterSeq : (events.at(-1)?.seq ?? from);
    return { events, afterSeq: last, cursor: encodeFleetCursor(createFleetCursor({ afterSeq: last })) };
  }

  /** Alias for fleetEvents(). */
  async healthEvents(options) { return this.fleetEvents(options); }

  /**
   * Transfer job ownership to `newOwnerId` (compare-and-swap). Only the
   * authenticated current owner may transfer; `expectedOwnerId` (default:
   * the authenticated owner) must still be the current owner when the
   * transfer commits, or the request rejects with OwnerConflictError.
   * A supplied opaque `wakeTarget` retargets any still-pending terminal
   * callback delivery, so its next retry goes to the new target.
   * Resolves with `{ jobId, runId, ownerId, previousOwnerId, status,
   * reason, seq, cursor, wakeTarget?, retargeted }` (`retargeted` counts
   * pending durable deliveries moved; the in-memory fixture double has
   * no delivery engine and reports 0).
   */
  async transfer(jobId, { newOwnerId, expectedOwnerId, wakeTarget, timeoutMs = 0 } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (!isNonEmptyString(newOwnerId)) throw new TypeError("newOwnerId must be a non-empty string");
    if (expectedOwnerId !== undefined && !isNonEmptyString(expectedOwnerId)) {
      throw new TypeError("expectedOwnerId must be a non-empty string when present");
    }
    if (wakeTarget !== undefined && !(isNonEmptyString(wakeTarget) || isObject(wakeTarget) || Array.isArray(wakeTarget))) {
      throw new TypeError("wakeTarget must be a non-empty string or an opaque object when present");
    }
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const payload = { jobId, newOwnerId, auth };
    if (expectedOwnerId !== undefined) payload.expectedOwnerId = expectedOwnerId;
    if (wakeTarget !== undefined) payload.wakeTarget = structuredClone(wakeTarget);
    const p = await this.#request(SUBMIT_TYPES.TRANSFER, payload, { timeoutMs });
    const base = p.status
      ? this.#snapshotResult(p.status)
      : { jobId, runId: jobId, status: null, reason: null, seq: 0, cursor: cursorFor(jobId, 0) };
    return {
      ...base,
      jobId,
      runId: jobId,
      ownerId: p.newOwnerId ?? newOwnerId,
      previousOwnerId: p.previousOwnerId ?? this.#ownerId,
      wakeTarget: p.wakeTarget ?? wakeTarget ?? base.wakeTarget,
      retargeted: Number.isInteger(p.retargeted) ? p.retargeted : 0,
    };
  }

  /**
   * Retarget a job's opaque wake target without changing ownership:
   * still-pending terminal callback deliveries will retry against the
   * new target. Acknowledged deliveries are never rewritten. Resolves
   * with `{ jobId, runId, wakeTarget, retargeted }`.
   */
  async retargetCallback(jobId, { wakeTarget, timeoutMs = 0 } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    if (!(isNonEmptyString(wakeTarget) || isObject(wakeTarget) || Array.isArray(wakeTarget))) {
      throw new TypeError("wakeTarget must be a non-empty string or an opaque object");
    }
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(
      SUBMIT_TYPES.RETARGET_CALLBACK,
      { jobId, wakeTarget: structuredClone(wakeTarget), auth },
      { timeoutMs },
    );
    return {
      jobId,
      runId: jobId,
      wakeTarget: p.wakeTarget ?? wakeTarget,
      retargeted: Number.isInteger(p.retargeted) ? p.retargeted : 0,
    };
  }

  /**
   * Collect events for one job until its terminal event arrives.
   *
   * Subscribes to streamed events first, then issues exactly one
   * `events.read` replay request from the cursor — it never polls status.
   * Live events and replayed events are deduplicated by seq and delivered
   * to `onEvent` in ascending seq order as they are first seen.
   */
  async #collect(jobId, { cursor, onEvent, signal, timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const from = normalizeCursor(cursor, { jobId });
    if (signal?.aborted) throw signal.reason ?? new Error("operation aborted");
    const seen = new Map();
    let nextSeq = from.afterSeq + 1;
    let terminal = null;
    let failure = null;
    let wake = () => {};
    let changed = new Promise((resolve) => { wake = resolve; });
    const rearm = () => { changed = new Promise((resolve) => { wake = resolve; }); };
    const deliver = (event) => {
      let checked;
      try {
        checked = checkedEvent(event);
      } catch (error) {
        failure = failure ?? error;
        wake();
        return;
      }
      if (checked.jobId !== jobId || seen.has(checked.seq) || checked.seq <= from.afterSeq) return;
      seen.set(checked.seq, checked);
      if (checked.kind === "terminal" && TERMINAL_JOB_STATUSES.includes(checked.payload?.status)) {
        terminal = checked;
      }
      // Deliver in ascending seq order: live events can arrive ahead of
      // the replay response, so buffer until the next expected seq lands.
      while (seen.has(nextSeq)) {
        const ordered = seen.get(nextSeq);
        nextSeq += 1;
        try {
          onEvent?.(ordered);
        } catch (error) {
          failure = failure ?? error;
          break;
        }
      }
      wake();
    };
    const unsubscribe = this.#client.subscribe((message) => {
      const event = message?.payload;
      if (event && event.jobId === jobId && typeof event.kind === "string" && Number.isInteger(event.seq)) {
        deliver(event);
      }
    });
    const onAbort = () => wake();
    signal?.addEventListener?.("abort", onAbort, { once: true });
    try {
      const p = await this.#request(
        SUBMIT_TYPES.EVENTS_READ,
        { jobId, cursor: from, auth },
        { timeoutMs },
      );
      for (const event of p.events ?? []) deliver(event);
      // A resume cursor can already include the terminal event. Keep it
      // as result metadata without delivering it to the caller twice.
      if (p.terminal) {
        const last = checkedEvent(p.terminal);
        if (last.jobId === jobId && last.seq === from.afterSeq && last.kind === "terminal"
            && TERMINAL_JOB_STATUSES.includes(last.payload?.status)) {
          terminal = last;
        }
      }
      // Block on streamed events until the terminal one arrives. Each
      // delivery re-arms `changed` before waking waiters, so no polling
      // timer or busy loop is involved.
      while (!terminal && !failure && !signal?.aborted) {
        rearm();
        // eslint-disable-next-line no-await-in-loop
        await changed;
      }
    } finally {
      signal?.removeEventListener?.("abort", onAbort);
      unsubscribe();
    }
    if (failure) throw failure;
    if (signal?.aborted) throw signal.reason ?? new Error("operation aborted");
    const events = [...seen.values()].sort((a, b) => a.seq - b.seq);
    return { events, terminal, cursor: cursorFor(jobId, terminal?.seq ?? from.afterSeq) };
  }

  /**
   * Block until the job reaches a terminal status, without polling.
   * Resolves with the terminal result `{ jobId, runId, status, reason,
   * seq, cursor, event }`. `onEvent` observes each event as it streams.
   */
  async wait(jobId, options = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const { terminal } = await this.#collect(jobId, options);
    return terminalResultOf(terminal);
  }

  /**
   * Dealer stream primitive: stream a job's sequenced events from a cursor
   * (replay first, then live) until the terminal event. Resolves with
   * `{ jobId, runId, events, terminal, cursor }` where `terminal` is the
   * terminal event.
   */
  async stream(jobId, options = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const { events, terminal, cursor } = await this.#collect(jobId, options);
    return { jobId, runId: jobId, events, terminal, cursor };
  }

  /**
   * Dealer completion primitive: publish an attempt completion. The
   * completion is validated against its submit and, when `lease` is given,
   * the current lease fence before sending. Resolves with the terminal
   * result the completion produced.
   */
  async completeAttempt(fields, { submit, lease, timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const completion = createAttemptCompletion(fields, submit, { now: this.#now, lease });
    const check = validateAttemptCompletion(completion, submit, { lease, now: this.#now });
    if (!check.ok) throw new TypeError(`invalid attempt completion: ${check.errors.join("; ")}`);
    const p = await this.#request(
      SUBMIT_TYPES.COMPLETE_ATTEMPT,
      { completion: structuredClone(completion), auth },
      { timeoutMs },
    );
    if (p.event) return terminalResultOf(checkedEvent(p.event));
    return this.#snapshotResult(p.status ?? p);
  }

  /**
   * Stage one piece of an input file with the dispatcher, under the same
   * owner authentication as submit. `offset` must equal the bytes already
   * held for this sha256; each piece carries at most 4194304 raw bytes.
   * Resolves with `{ sha256, sizeBytes, heldBytes, offset, complete, eof,
   * deduplicated }`. A final piece whose bytes do not match the declared
   * sha256 rejects `input_file_integrity_mismatch`.
   */
  async stageInputFile({ sha256, sizeBytes, offset, dataBase64 } = {}, { timeoutMs = 0 } = {}) {
    if (typeof sha256 !== "string" || sha256.length === 0) throw new TypeError("sha256 must be a non-empty string");
    if (!Number.isInteger(sizeBytes) || sizeBytes < 1) throw new TypeError("sizeBytes must be a positive integer");
    if (!Number.isInteger(offset) || offset < 0) throw new TypeError("offset must be a non-negative integer");
    if (typeof dataBase64 !== "string") throw new TypeError("dataBase64 must be a string");
    const auth = this.#auth();
    this.#assertGrantCurrent();
    const p = await this.#request(
      SUBMIT_TYPES.STAGE_INPUT_FILE,
      { sha256, sizeBytes, offset, dataBase64, auth },
      { timeoutMs },
    );
    return {
      sha256: p.sha256 ?? sha256,
      sizeBytes: p.sizeBytes ?? sizeBytes,
      heldBytes: p.heldBytes ?? offset,
      offset: p.offset ?? p.heldBytes ?? offset,
      complete: p.complete ?? false,
      eof: p.eof ?? (p.complete ?? false),
      deduplicated: p.deduplicated ?? false,
    };
  }

  /**
   * Stage a whole in-memory input file in 4 MiB pieces (the per-call
   * limit), then resolve with the final piece's result. `sha256` and
   * `sizeBytes` default to the bytes' own identity.
   */
  async stageInputFileBytes(bytesInput, { sha256, sizeBytes, chunkBytes = 4194304, timeoutMs = 0 } = {}) {
    const bytes = Buffer.isBuffer(bytesInput)
      ? bytesInput
      : bytesInput instanceof Uint8Array
        ? Buffer.from(bytesInput)
        : typeof bytesInput === "string"
          ? Buffer.from(bytesInput, "utf8")
          : null;
    if (bytes === null) throw new TypeError("input file bytes must be a Buffer, Uint8Array or string");
    const declaredSha = sha256 ?? createHash("sha256").update(bytes).digest("hex");
    const declaredSize = sizeBytes ?? bytes.length;
    const chunk = Math.min(Math.max(1, chunkBytes), 4194304);
    let last = {
      sha256: declaredSha, sizeBytes: declaredSize, heldBytes: 0, offset: 0,
      complete: false, eof: false, deduplicated: false,
    };
    for (let offset = 0; offset < bytes.length; offset += chunk) {
      // eslint-disable-next-line no-await-in-loop
      last = await this.stageInputFile({
        sha256: declaredSha,
        sizeBytes: declaredSize,
        offset,
        dataBase64: bytes.subarray(offset, offset + chunk).toString("base64"),
      }, { timeoutMs });
    }
    return last;
  }

  /** Alias for stageInputFileBytes(). */
  async stageInputFileData(bytes, options) { return this.stageInputFileBytes(bytes, options); }

  /**
   * Submit a v2 job (`contractVersion "2.0.0"` — the only contract this
   * client sends; a v1 job is refused locally with the retired-version
   * message). Owner and grant binding come from the grant, so the job
   * carries neither. Resolves with the queued acknowledgement:
   * `{ jobId, runId, status: "queued", reason, seq, cursor, wakeTarget? }`.
   * Re-submitting the same owner + job id for the same owner and grant
   * returns the same run. Throws TypeError for a malformed job and
   * OwnerAuthError when the authenticated owner/grant does not authorize
   * the job.
   */
  async submit(job, { wakeTarget, timeoutMs = 0 } = {}) {
    const auth = this.#auth();
    const check = validateJobV2(job);
    if (!check.ok) throw new TypeError(`invalid_job: ${check.errors.join("; ")}`);
    if (isObject(this.#grant)) {
      const forGrant = grantDeckErrorsForV2(job, this.#grant, { now: this.#now });
      if (forGrant.length > 0) {
        throw new OwnerAuthError(`owner grant does not authorize job: ${forGrant.join("; ")}`);
      }
    }
    if (wakeTarget !== undefined && !(isNonEmptyString(wakeTarget) || isObject(wakeTarget) || Array.isArray(wakeTarget))) {
      throw new TypeError("wakeTarget must be a non-empty string or an opaque object when present");
    }
    const payload = { job: structuredClone(job), auth };
    const effectiveWake = wakeTarget ?? job.wakeTarget;
    if (effectiveWake !== undefined) payload.wakeTarget = structuredClone(effectiveWake);
    const p = await this.#request(SUBMIT_TYPES.SUBMIT, payload, { timeoutMs });
    return this.#snapshotResult({
      contractVersion: CONTRACT_VERSION,
      jobId: p.jobId ?? job.id,
      status: p.status ?? "queued",
      reason: p.reason ?? null,
      currentNodeId: isNonEmptyString(p.currentNodeId) ? p.currentNodeId : null,
      seq: p.seq ?? 1,
      ts: p.ts ?? this.#now(),
      wakeTarget: p.wakeTarget ?? effectiveWake,
    });
  }

  close() {
    this.#client.close();
  }
}

export function createSubmitClient(options) {
  return new SubmitClient(options);
}
