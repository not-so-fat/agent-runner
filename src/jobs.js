// Durable, fenced job queue with a resumable event stream (loopback dispatcher).
//
// Jobs and sequenced events persist in SQLite (node:sqlite), so a repeat
// submit across a restart yields the one queued job for its owner/idempotency
// key. This module opens no sockets: the "loopback" dispatcher is an
// in-process handler (`handle`) plus direct async methods, which keeps tests
// on doubles and virtual time with no live service calls. `listen` is never
// called here. `node:sqlite` (added in Node 22.5.0) is loaded lazily at
// construction, not at import time, so importing this module — or the
// package root, which re-exports it — never fails on a runtime without it;
// constructing a dispatcher there raises a clear error instead.
//
// Authorization is by owner, not by session: any authenticated session whose
// principal owner matches the job owner may read/cancel/resume it, and a
// different owner fails with `forbidden`. Submit additionally validates the
// v1 job contract (and, when a grant is supplied, the job against it).
//
// Fencing: every claim bumps the job's fencing token. Worker writes
// (log/artifact/completion) must present the current token, node and attempt
// under an unexpired lease: claims and resumes persist the lease bounds
// (`lease_acquired_at`/`lease_expires_at` alongside `lease_id`), and a write
// at or after `lease_expires_at` fails `stale_fence` even when the token,
// node and attempt still match. A cancel bumps the token and commits the
// single terminal record, so a late worker write fails `stale_fence`
// instead of creating a second terminal.
// Executor selection is serialized: claims run on a promise chain inside
// `BEGIN IMMEDIATE` transactions, so concurrent claimants cannot take the
// same job. Resume targets only the node recorded at first claim
// (`originalNodeId`) or fails `node_unavailable`; it never falls over to a
// different node.
//
// Terminal callbacks use a transactional outbox: every terminal commit
// (worker completion in any terminal status including `lost`, owner cancel,
// and the lease-expiry sweep that marks held jobs `lost`) inserts exactly
// one pending `callback_outbox` row in the same transaction as the terminal
// record. Delivery invokes only the configured hook (`callbackHook`) with
// the job's opaque wake target and run id as separate argv entries; exit 0
// acknowledges, any other outcome retries with exponential backoff on the
// injected clock (see callback.js). Acknowledged rows stay acknowledged
// across restarts and are never delivered again. Ownership transfer is
// authorized compare-and-swap: only the current owner may transfer, the
// expected current owner must still match, and a wake target supplied with
// the transfer retargets still-pending deliveries to the new target.

import { createRequire } from "node:module";
import { randomUUID } from "node:crypto";

import {
  CONTRACT_VERSION,
  TERMINAL_JOB_STATUSES,
  createArtifactEvent,
  createClaim,
  createCursor,
  createLeaseFence,
  createLogEvent,
  createStatusEvent,
  createTerminalEvent,
  encodeCursor,
  parseCursor,
  validateJob,
  validateJobForGrant,
} from "./protocol.js";
import { computeCallbackBackoffMs, invokeCallbackHook } from "./callback.js";

export class JobError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "JobError";
    this.code = code;
  }
}

const TERMINAL = new Set(TERMINAL_JOB_STATUSES);
const QUEUED_REASON = "awaiting-capacity";
const UNASSIGNED_NODE = "unassigned";

function fail(code, message) {
  throw new JobError(code, message);
}

/**
 * Load `node:sqlite`'s DatabaseSync on first construction, not at import
 * time. `node:sqlite` was added in Node 22.5.0; a runtime without it must
 * still be able to import this module (and the package root that re-exports
 * it) — only constructing a dispatcher requires SQLite.
 */
function loadDatabaseSync() {
  try {
    return createRequire(import.meta.url)("node:sqlite").DatabaseSync;
  } catch {
    throw new Error(
      "node:sqlite is unavailable in this Node runtime; the durable job " +
        "queue requires Node >= 22.5.0 (node:sqlite was added in 22.5.0)",
    );
  }
}

/** Owner id for a principal: a bare id string or `{ ownerId | owner.id }`. */
export function principalOwnerId(principal) {
  if (typeof principal === "string" && principal.length > 0) return principal;
  if (principal && typeof principal === "object") {
    if (typeof principal.ownerId === "string" && principal.ownerId.length > 0) {
      return principal.ownerId;
    }
    if (typeof principal.owner?.id === "string" && principal.owner.id.length > 0) {
      return principal.owner.id;
    }
    if (typeof principal.id === "string" && principal.id.length > 0) return principal.id;
  }
  return null;
}

function requirePrincipal(principal) {
  const ownerId = principalOwnerId(principal);
  if (!ownerId) fail("unauthenticated", "an authenticated principal with an owner id is required");
  return ownerId;
}

function requireOwner(row, principal) {
  const ownerId = requirePrincipal(principal);
  if (row.owner_id !== ownerId) {
    fail("forbidden", `owner ${ownerId} may not access job ${row.job_id}`);
  }
  return ownerId;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY,
  owner_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  job_json TEXT NOT NULL,
  status TEXT NOT NULL,
  status_reason TEXT,
  original_node_id TEXT,
  current_node_id TEXT,
  attempt_id TEXT,
  lease_id TEXT,
  lease_acquired_at INTEGER,
  lease_expires_at INTEGER,
  fencing_token INTEGER NOT NULL,
  next_seq INTEGER NOT NULL DEFAULT 1,
  wake_target_json TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (owner_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS callback_outbox (
  delivery_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL UNIQUE,
  run_id TEXT NOT NULL,
  wake_target_json TEXT NOT NULL,
  terminal_status TEXT NOT NULL,
  terminal_seq INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL,
  last_exit_code INTEGER,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  acked_at INTEGER,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  job_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  event_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  ts INTEGER NOT NULL,
  event_json TEXT NOT NULL,
  PRIMARY KEY (job_id, seq)
);
CREATE TABLE IF NOT EXISTS nodes (
  node_id TEXT PRIMARY KEY,
  capabilities_json TEXT NOT NULL DEFAULT '[]',
  available INTEGER NOT NULL DEFAULT 1,
  total_weight REAL,
  available_weight REAL,
  enrolled_at INTEGER NOT NULL,
  heartbeat_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_jobs_owner_status ON jobs (owner_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_status_created ON jobs (status, created_at);
CREATE INDEX IF NOT EXISTS idx_events_job_seq ON events (job_id, seq);
CREATE INDEX IF NOT EXISTS idx_outbox_status_due ON callback_outbox (status, next_attempt_at, created_at);
`;

export class JobDispatcher {
  #db;
  #now;
  #idGenerator;
  #leaseMs;
  #callbackHook;
  #callbackSpawn;
  #callbackBaseMs;
  #callbackMaxMs;
  #callbackTimeoutMs;
  #claimChain = Promise.resolve();
  #callbackChain = Promise.resolve();
  #waiters = new Map();
  #closed = false;

  constructor({
    path = ":memory:",
    now = Date.now,
    idGenerator,
    leaseMs = 120_000,
    callbackHook = null,
    callbackSpawn,
    callbackBaseMs = 1_000,
    callbackMaxMs = 30_000,
    callbackTimeoutMs = 0,
  } = {}) {
    if (typeof now !== "function") throw new TypeError("now must be a function");
    if (!Number.isFinite(leaseMs) || leaseMs <= 0) throw new TypeError("leaseMs must be a positive finite number");
    if (callbackHook !== null && !(typeof callbackHook === "string" && callbackHook.length > 0)) {
      throw new TypeError("callbackHook must be a non-empty string path or null (disabled)");
    }
    if (callbackSpawn !== undefined && typeof callbackSpawn !== "function") {
      throw new TypeError("callbackSpawn must be a function");
    }
    if (!Number.isFinite(callbackBaseMs) || callbackBaseMs <= 0) {
      throw new TypeError("callbackBaseMs must be a positive finite number");
    }
    if (!Number.isFinite(callbackMaxMs) || callbackMaxMs < callbackBaseMs) {
      throw new TypeError("callbackMaxMs must be a finite number >= callbackBaseMs");
    }
    if (!Number.isFinite(callbackTimeoutMs) || callbackTimeoutMs < 0) {
      throw new TypeError("callbackTimeoutMs must be a finite number >= 0");
    }
    this.#now = now;
    this.#idGenerator = idGenerator;
    this.#leaseMs = leaseMs;
    this.#callbackHook = callbackHook;
    this.#callbackSpawn = callbackSpawn;
    this.#callbackBaseMs = callbackBaseMs;
    this.#callbackMaxMs = callbackMaxMs;
    this.#callbackTimeoutMs = callbackTimeoutMs;
    this.#db = new (loadDatabaseSync())(path);
    this.#db.exec("PRAGMA journal_mode = WAL");
    this.#db.exec("PRAGMA foreign_keys = ON");
    this.#db.exec(SCHEMA);
    this.#ensureLeaseColumns();
    this.#ensureCallbackArtifacts();
  }

  // Databases created before lease bounds were persisted lack the columns;
  // add them in place so reopening an existing file keeps every job row.
  // Rows predating the migration have null bounds and hold no current lease.
  #ensureLeaseColumns() {
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(jobs)").all().map((row) => row.name),
    );
    if (!columns.has("lease_acquired_at")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN lease_acquired_at INTEGER");
    }
    if (!columns.has("lease_expires_at")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN lease_expires_at INTEGER");
    }
  }

  // Databases created before durable callbacks lack `wake_target_json` and
  // the outbox table (SCHEMA's CREATE TABLE IF NOT EXISTS covers the table;
  // the column is added in place). Jobs that reached a terminal state
  // before the outbox existed get their one pending delivery backfilled
  // here, so upgrading never silently drops a terminal callback.
  #ensureCallbackArtifacts() {
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(jobs)").all().map((row) => row.name),
    );
    if (!columns.has("wake_target_json")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN wake_target_json TEXT");
    }
    const at = this.#now();
    const missing = this.#db.prepare(
      `SELECT j.* FROM jobs j
       LEFT JOIN callback_outbox o ON o.job_id = j.job_id
       WHERE o.job_id IS NULL AND j.status IN (${TERMINAL_JOB_STATUSES.map(() => "?").join(", ")})`,
    ).all(...TERMINAL_JOB_STATUSES);
    for (const row of missing) {
      this.#insertOutboxRow(row, { seq: Math.max(1, row.next_seq - 1), status: row.status }, at);
    }
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#db.close();
  }

  #generateId(hint) {
    if (typeof this.#idGenerator === "function") return String(this.#idGenerator(hint));
    return randomUUID();
  }

  #tx(fn) {
    this.#db.exec("BEGIN IMMEDIATE");
    try {
      const out = fn();
      this.#db.exec("COMMIT");
      return out;
    } catch (error) {
      try { this.#db.exec("ROLLBACK"); } catch { /* already rolled back */ }
      throw error;
    }
  }

  #jobRow(jobId) {
    return this.#db.prepare("SELECT * FROM jobs WHERE job_id = ?").get(jobId) ?? null;
  }

  #requireJob(jobId) {
    if (typeof jobId !== "string" || jobId.length === 0) fail("validation", "jobId must be a non-empty string");
    const row = this.#jobRow(jobId);
    if (!row) fail("not_found", `job not found: ${jobId}`);
    return row;
  }

  #record(row, extra = {}) {
    const lastSeq = row.next_seq - 1;
    return {
      id: row.job_id,
      jobId: row.job_id,
      idempotencyKey: row.idempotency_key,
      ownerId: row.owner_id,
      owner: { id: row.owner_id },
      status: row.status,
      reason: row.status_reason ?? null,
      originalNodeId: row.original_node_id ?? null,
      nodeId: row.current_node_id ?? null,
      currentNodeId: row.current_node_id ?? null,
      attemptId: row.attempt_id ?? null,
      leaseId: row.lease_id ?? null,
      leaseAcquiredAt: row.lease_acquired_at ?? null,
      leaseExpiresAt: row.lease_expires_at ?? null,
      fencingToken: row.fencing_token,
      seq: lastSeq,
      lastSeq,
      wakeTarget: this.#wakeTargetOf(row),
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      job: JSON.parse(row.job_json),
      ...extra,
    };
  }

  // The job's opaque wake target: the persisted column when present, else
  // the job's callback ref (rows predating the column). Returned parsed —
  // a string handle stays a string, an object handle stays an object.
  #wakeTargetOf(row) {
    if (row.wake_target_json !== null && row.wake_target_json !== undefined) {
      return JSON.parse(row.wake_target_json);
    }
    return JSON.parse(row.job_json).callback?.ref ?? null;
  }

  #validateWakeTarget(wakeTarget) {
    const ok = (typeof wakeTarget === "string" && wakeTarget.length > 0)
      || (wakeTarget !== null && typeof wakeTarget === "object");
    if (!ok) fail("validation", "wakeTarget must be a non-empty string or an opaque object when present");
  }

  // Insert the one pending outbox delivery for a terminal commit. Must run
  // inside the same transaction as the terminal record so a callback can
  // never be lost (or duplicated) across a crash between the two writes.
  // `UNIQUE(job_id)` enforces exactly one delivery per terminal job.
  #insertOutboxRow(row, terminalEvent, at = this.#now()) {
    const wakeTarget = this.#wakeTargetOf(row);
    const delivery = {
      deliveryId: this.#generateId("delivery"),
      jobId: row.job_id,
      runId: row.job_id,
      wakeTarget,
      terminalStatus: terminalEvent.status,
      terminalSeq: terminalEvent.seq,
      status: "pending",
      attempts: 0,
      nextAttemptAt: at,
      lastExitCode: null,
      lastError: null,
      createdAt: at,
      ackedAt: null,
      updatedAt: at,
    };
    this.#db.prepare(
      `INSERT INTO callback_outbox (delivery_id, job_id, run_id, wake_target_json,
         terminal_status, terminal_seq, status, attempts, next_attempt_at,
         last_exit_code, last_error, created_at, acked_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, NULL, NULL, ?, NULL, ?)`,
    ).run(
      delivery.deliveryId, delivery.jobId, delivery.runId, JSON.stringify(wakeTarget),
      delivery.terminalStatus, delivery.terminalSeq, at, at, at,
    );
    return delivery;
  }

  // Point the job (and every still-pending delivery for it) at a new wake
  // target. Acknowledged deliveries are historical and never rewritten.
  // Runs inside the caller's transaction; returns the pending count moved.
  #applyWakeTarget(row, wakeTarget) {
    row.wake_target_json = JSON.stringify(wakeTarget);
    const at = this.#now();
    const info = this.#db.prepare(
      "UPDATE callback_outbox SET wake_target_json = ?, updated_at = ? WHERE job_id = ? AND status = 'pending'",
    ).run(JSON.stringify(wakeTarget), at, row.job_id);
    return Number(info.changes ?? 0);
  }

  #deliveryRecord(row) {
    return {
      deliveryId: row.delivery_id,
      jobId: row.job_id,
      runId: row.run_id,
      wakeTarget: JSON.parse(row.wake_target_json),
      terminalStatus: row.terminal_status,
      terminalSeq: row.terminal_seq,
      status: row.status,
      attempts: row.attempts,
      nextAttemptAt: row.next_attempt_at,
      lastExitCode: row.last_exit_code ?? null,
      lastError: row.last_error ?? null,
      createdAt: row.created_at,
      ackedAt: row.acked_at ?? null,
      updatedAt: row.updated_at,
    };
  }

  #statusSnapshot(row) {
    return {
      contractVersion: CONTRACT_VERSION,
      jobId: row.job_id,
      status: row.status,
      // validateJobStatus requires a reason for queued; keep one present.
      reason: row.status === "queued" ? (row.status_reason ?? QUEUED_REASON) : (row.status_reason ?? null),
      seq: Math.max(1, row.next_seq - 1),
      ts: row.updated_at,
    };
  }

  #notify(jobId) {
    const waiters = this.#waiters.get(jobId);
    if (!waiters) return;
    this.#waiters.delete(jobId);
    // Snapshot: each `wake` deletes itself from this set as it fires.
    for (const wake of [...waiters]) wake();
  }

  // Insert the next sequenced event for a job row inside an open transaction.
  // `row` is a mutable copy; the caller persists its updated fields.
  #insertEvent(row, fields) {
    const seq = row.next_seq;
    const base = {
      eventId: fields.eventId ?? this.#generateId("event"),
      jobId: row.job_id,
      attemptId: fields.attemptId,
      nodeId: fields.nodeId,
      seq,
      ts: this.#now(),
      fencingToken: fields.fencingToken,
    };
    let event;
    if (fields.kind === "log") event = createLogEvent({ ...base, stream: fields.stream, text: fields.text });
    else if (fields.kind === "artifact") event = createArtifactEvent({ ...base, artifactRef: fields.artifactRef, mediaType: fields.mediaType, sizeBytes: fields.sizeBytes });
    else if (fields.kind === "terminal") event = createTerminalEvent({ ...base, status: fields.status, reason: fields.reason ?? null, exitCode: fields.exitCode });
    else event = createStatusEvent({ ...base, status: fields.status, reason: fields.reason });
    this.#db.prepare(
      "INSERT INTO events (job_id, seq, event_id, kind, ts, event_json) VALUES (?, ?, ?, ?, ?, ?)",
    ).run(row.job_id, seq, event.eventId, event.kind, event.ts, JSON.stringify(event));
    row.next_seq = seq + 1;
    row.updated_at = event.ts;
    return event;
  }

  #persistJob(row) {
    this.#db.prepare(
      `UPDATE jobs SET owner_id = ?, job_json = ?, status = ?, status_reason = ?, original_node_id = ?,
         current_node_id = ?, attempt_id = ?, lease_id = ?,
         lease_acquired_at = ?, lease_expires_at = ?,
         fencing_token = ?, next_seq = ?, wake_target_json = ?, updated_at = ? WHERE job_id = ?`,
    ).run(
      row.owner_id, row.job_json,
      row.status, row.status_reason ?? null, row.original_node_id ?? null,
      row.current_node_id ?? null, row.attempt_id ?? null, row.lease_id ?? null,
      row.lease_acquired_at ?? null, row.lease_expires_at ?? null,
      row.fencing_token, row.next_seq, row.wake_target_json ?? null, row.updated_at, row.job_id,
    );
  }

  // Commit the single terminal record for a job row inside an open
  // transaction: terminal event, status fields and the one pending outbox
  // delivery land atomically (the transactional outbox). Callers set the
  // final fencing token on the row first (complete keeps the holder's,
  // cancel and the lost sweep bump it) and persist capacity afterwards.
  #commitTerminal(row, { status, reason = null, exitCode } = {}) {
    const event = this.#insertEvent(row, {
      kind: "terminal", status, reason, exitCode,
      attemptId: row.attempt_id, nodeId: row.current_node_id ?? UNASSIGNED_NODE,
      fencingToken: row.fencing_token,
    });
    row.status = status;
    row.status_reason = reason ?? null;
    this.#persistJob(row);
    this.#insertOutboxRow(row, { seq: event.seq, status });
    return event;
  }

  #eventsAfter(jobId, afterSeq) {
    const rows = this.#db.prepare(
      "SELECT event_json FROM events WHERE job_id = ? AND seq > ? ORDER BY seq ASC",
    ).all(jobId, afterSeq);
    return rows.map((r) => JSON.parse(r.event_json));
  }

  // The full worker fence is required: fencing token, holding node and
  // attempt must all be presented and match the current holder, and the
  // persisted lease must still be unexpired (`now < lease_expires_at`, the
  // same boundary as protocol `validateLeaseFence`). Omitting any part of
  // the fence is a mismatch, not a skip — every worker write (log,
  // artifact, completion) goes through here before any mutation.
  #checkFence(row, { nodeId, attemptId, fencingToken }) {
    if (TERMINAL.has(row.status)) {
      fail("already_terminal", `job ${row.job_id} is already ${row.status}; the terminal record is final`);
    }
    if (fencingToken !== row.fencing_token) {
      fail("stale_fence", `stale fencing token ${fencingToken}; current fence is ${row.fencing_token}`);
    }
    if (nodeId !== row.current_node_id) {
      fail("stale_fence", `node ${nodeId} does not hold job ${row.job_id} (current node: ${row.current_node_id ?? "none"})`);
    }
    if (attemptId !== row.attempt_id) {
      fail("stale_fence", `attempt ${attemptId} does not hold job ${row.job_id} (current attempt: ${row.attempt_id ?? "none"})`);
    }
    const now = this.#now();
    if (row.lease_id == null || row.lease_expires_at == null) {
      fail("stale_fence", `job ${row.job_id} is not held under a current lease; no worker write is current`);
    }
    if (now >= row.lease_expires_at) {
      fail("stale_fence", `lease ${row.lease_id} for job ${row.job_id} expired at ${row.lease_expires_at} (now ${now}); the fence is no longer current`);
    }
  }

  #restoreCapacity(row) {
    const nodeId = row.current_node_id;
    if (!nodeId) return;
    const job = JSON.parse(row.job_json);
    const node = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
    if (!node || node.available_weight === null || node.total_weight === null) return;
    const restored = Math.min(node.total_weight, node.available_weight + (job.weight ?? 0));
    this.#db.prepare("UPDATE nodes SET available_weight = ? WHERE node_id = ?").run(restored, nodeId);
  }

  // -- submit / status / list --------------------------------------------------

  /**
   * Submit a v1 job. Idempotent by (owner, idempotencyKey): a repeat submit,
   * including after a restart on the same file, returns the one existing job
   * with `deduplicated: true` instead of inserting a second row. An optional
   * opaque `wakeTarget` is persisted as the job's callback target (default:
   * the job's `callback.ref`); supplying one on a deduplicated submit
   * retargets the job and any still-pending terminal delivery.
   */
  async submit({ principal, job, grant, wakeTarget } = {}) {
    const ownerId = requirePrincipal(principal);
    const effectiveGrant = grant ?? principal?.grant;
    if (wakeTarget !== undefined) this.#validateWakeTarget(wakeTarget);
    if (job === null || typeof job !== "object") fail("validation", "job must be an object");
    const ownerFromJob = job.owner?.id;
    if (ownerFromJob && ownerFromJob !== ownerId) {
      fail("forbidden", `principal owner ${ownerId} may not submit a job owned by ${ownerFromJob}`);
    }
    const check = effectiveGrant
      ? validateJobForGrant(job, effectiveGrant, { now: this.#now })
      : validateJob(job);
    if (!check.ok) fail("validation", `invalid job: ${check.errors.join("; ")}`);

    let createdEvent = null;
    const record = this.#tx(() => {
      const existing = this.#db.prepare(
        "SELECT * FROM jobs WHERE owner_id = ? AND idempotency_key = ?",
      ).get(ownerId, job.idempotencyKey);
      if (existing) {
        if (wakeTarget !== undefined) {
          const row = { ...existing };
          this.#applyWakeTarget(row, wakeTarget);
          this.#persistJob(row);
          return this.#record(row, { deduplicated: true });
        }
        return this.#record(existing, { deduplicated: true });
      }

      const jobId = typeof job.id === "string" && job.id.length > 0 ? job.id : this.#generateId("job");
      if (this.#jobRow(jobId)) {
        fail("validation", `job id already exists under a different owner/key: ${jobId}`);
      }
      const at = this.#now();
      const row = {
        job_id: jobId,
        owner_id: ownerId,
        idempotency_key: job.idempotencyKey,
        job_json: JSON.stringify(job),
        status: "queued",
        status_reason: QUEUED_REASON,
        original_node_id: null,
        current_node_id: null,
        attempt_id: this.#generateId("attempt"),
        lease_id: null,
        lease_acquired_at: null,
        lease_expires_at: null,
        fencing_token: 1,
        next_seq: 1,
        wake_target_json: JSON.stringify(wakeTarget ?? job.callback.ref),
        created_at: Number.isFinite(job.createdAt) ? job.createdAt : at,
        updated_at: at,
      };
      this.#db.prepare(
        `INSERT INTO jobs (job_id, owner_id, idempotency_key, job_json, status, status_reason,
           original_node_id, current_node_id, attempt_id, lease_id, lease_acquired_at, lease_expires_at,
           fencing_token, next_seq, wake_target_json, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).run(row.job_id, row.owner_id, row.idempotency_key, row.job_json, row.status, row.status_reason,
        null, null, row.attempt_id, null, null, null, row.fencing_token, 1, row.wake_target_json,
        row.created_at, row.updated_at);
      createdEvent = this.#insertEvent(row, {
        kind: "status",
        status: "queued",
        reason: QUEUED_REASON,
        attemptId: row.attempt_id,
        nodeId: UNASSIGNED_NODE,
        fencingToken: row.fencing_token,
      });
      this.#persistJob(row);
      return this.#record(row, { deduplicated: false, event: createdEvent });
    });
    if (createdEvent) this.#notify(record.jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(record.jobId));
    return record;
  }

  /** Job + status snapshot for the owner; a different owner fails `forbidden`. */
  async status({ principal, jobId } = {}) {
    const row = this.#requireJob(jobId);
    requireOwner(row, principal);
    return { ...this.#record(row), snapshot: this.#statusSnapshot(row) };
  }

  /** Owner-scoped list, oldest first; other owners' jobs are never included. */
  async list({ principal, status } = {}) {
    const ownerId = requirePrincipal(principal);
    const sql = status
      ? "SELECT * FROM jobs WHERE owner_id = ? AND status = ? ORDER BY created_at ASC, job_id ASC"
      : "SELECT * FROM jobs WHERE owner_id = ? ORDER BY created_at ASC, job_id ASC";
    const rows = status ? this.#db.prepare(sql).all(ownerId, status) : this.#db.prepare(sql).all(ownerId);
    return rows.map((row) => ({ ...this.#record(row), snapshot: this.#statusSnapshot(row) }));
  }

  /** Non-blocking snapshot of events with seq > afterSeq (or cursor). */
  async readEvents({ principal, jobId, afterSeq = 0, cursor } = {}) {
    const row = this.#requireJob(jobId);
    requireOwner(row, principal);
    const from = this.#resolveAfterSeq(jobId, afterSeq, cursor);
    const events = this.#eventsAfter(jobId, from);
    const lastSeq = events.length > 0 ? events[events.length - 1].seq : from;
    return {
      jobId,
      events,
      status: row.status,
      afterSeq: lastSeq,
      cursor: encodeCursor(createCursor({ jobId, afterSeq: lastSeq })),
    };
  }

  #resolveAfterSeq(jobId, afterSeq, cursor) {
    if (cursor !== undefined && cursor !== null) {
      let parsed;
      if (typeof cursor === "string") {
        try {
          parsed = parseCursor(cursor);
        } catch (error) {
          // A malformed client cursor is a validation failure, not a bare
          // TypeError: `handle` maps JobError codes to status 400, and
          // direct callers get the same `validation` code as every other
          // cursor/afterSeq rejection here.
          if (error instanceof TypeError) fail("validation", error.message);
          throw error;
        }
      } else {
        parsed = cursor;
      }
      if (!parsed || typeof parsed !== "object") fail("validation", "cursor must be a cursor object or an encoded cursor string");
      if (parsed.jobId !== jobId) fail("validation", `cursor jobId ${parsed.jobId} does not match job ${jobId}`);
      if (!Number.isInteger(parsed.afterSeq) || parsed.afterSeq < 0) fail("validation", "cursor afterSeq must be a non-negative integer");
      return parsed.afterSeq;
    }
    if (!Number.isInteger(afterSeq) || afterSeq < 0) fail("validation", "afterSeq must be a non-negative integer");
    return afterSeq;
  }

  /**
   * Resumable wait: resolves with just the events after the cursor once any
   * exist (or the job is terminal), otherwise parks until the next appended
   * event or `timeoutMs` (0 = wait for the next event). Replays nothing at
   * or before the cursor.
   */
  async wait({ principal, jobId, afterSeq = 0, cursor, timeoutMs = 0 } = {}) {
    const row0 = this.#requireJob(jobId);
    requireOwner(row0, principal);
    const from = this.#resolveAfterSeq(jobId, afterSeq, cursor);
    // Timeout scheduling uses the real clock; the injected clock only stamps
    // events, so a frozen virtual clock cannot park a timed wait forever.
    const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : null;
    for (;;) {
      const row = this.#requireJob(jobId);
      const events = this.#eventsAfter(jobId, from);
      if (events.length > 0 || TERMINAL.has(row.status)) {
        const lastSeq = events.length > 0 ? events[events.length - 1].seq : from;
        return {
          jobId,
          events,
          status: row.status,
          afterSeq: lastSeq,
          cursor: encodeCursor(createCursor({ jobId, afterSeq: lastSeq })),
        };
      }
      if (deadline !== null && Date.now() >= deadline) {
        return { jobId, events: [], status: row.status, afterSeq: from, cursor: encodeCursor(createCursor({ jobId, afterSeq: from })) };
      }
      await new Promise((resolve) => {
        let timer = null;
        let set = this.#waiters.get(jobId);
        if (!set) { set = new Set(); this.#waiters.set(jobId, set); }
        // `wake` removes itself however it fires — timeout or notification —
        // and drops the per-job entry once its last waiter is gone, so
        // repeated timed waits on a running/abandoned job cannot retain
        // closures in `#waiters` for the dispatcher's lifetime.
        const wake = () => {
          if (timer !== null) { clearTimeout(timer); timer = null; }
          set.delete(wake);
          if (set.size === 0 && this.#waiters.get(jobId) === set) this.#waiters.delete(jobId);
          resolve();
        };
        set.add(wake);
        if (timeoutMs > 0) {
          // Not unref'd: a pending timed wait must hold the loop until it
          // resolves, otherwise the process can exit with the wait lost.
          timer = setTimeout(wake, Math.max(1, deadline - Date.now()));
        }
      });
    }
  }

  // -- cancel / resume ---------------------------------------------------------

  /**
   * Cancel by the owner (any session of that owner). Atomically bumps the
   * fence and commits the one terminal `canceled` record; a repeat cancel
   * returns the existing terminal record without appending another. A late
   * worker write carrying the pre-cancel fence then fails `stale_fence`.
   */
  async cancel({ principal, jobId, reason = "canceled by owner" } = {}) {
    const before = this.#requireJob(jobId);
    requireOwner(before, principal);
    let appended = null;
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      if (TERMINAL.has(row.status)) return this.#record(row, { deduplicated: true });
      row.fencing_token += 1;
      appended = this.#commitTerminal(row, { status: "canceled", reason });
      this.#restoreCapacity(row);
      return this.#record(row, { deduplicated: false, event: appended });
    });
    if (appended) this.#notify(jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  /**
   * Resume targets only the node recorded at first claim. When there is no
   * recorded node, or that node is unknown/unavailable, fails
   * `node_unavailable` and assigns nothing — never a different node.
   */
  async resume({ principal, jobId } = {}) {
    const before = this.#requireJob(jobId);
    requireOwner(before, principal);
    if (TERMINAL.has(before.status)) {
      fail("already_terminal", `job ${jobId} is already ${before.status} and cannot be resumed`);
    }
    const target = before.original_node_id ?? null;
    if (!target) fail("node_unavailable", `job ${jobId} has no recorded node to resume on`);
    let appended = null;
    const record = this.#tx(() => {
      // Authoritative recheck on the row loaded inside the transaction: a
      // cancel that committed after the pre-check above must not be
      // resurrected back to running, and the resume target comes from this
      // transactional row, not the stale pre-transaction snapshot.
      const row = { ...this.#requireJob(jobId) };
      if (TERMINAL.has(row.status)) {
        fail("already_terminal", `job ${jobId} is already ${row.status} and cannot be resumed`);
      }
      const resumeTarget = row.original_node_id ?? null;
      if (!resumeTarget) fail("node_unavailable", `job ${jobId} has no recorded node to resume on`);
      const node = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(resumeTarget);
      if (!node || node.available !== 1) {
        fail("node_unavailable", `recorded node ${resumeTarget} is unavailable for job ${jobId}`);
      }
      row.fencing_token += 1;
      row.attempt_id = this.#generateId("attempt");
      row.lease_id = this.#generateId("lease");
      const at = this.#now();
      row.lease_acquired_at = at;
      row.lease_expires_at = at + this.#leaseMs;
      row.current_node_id = resumeTarget;
      row.status = "running";
      row.status_reason = null;
      appended = this.#insertEvent(row, {
        kind: "status", status: "running",
        attemptId: row.attempt_id, nodeId: resumeTarget, fencingToken: row.fencing_token,
      });
      this.#persistJob(row);
      return this.#record(row, { resumed: true, nodeId: resumeTarget, event: appended });
    });
    if (appended) this.#notify(jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  // -- nodes / serialized executor selection -----------------------------------

  async enrollNode({ nodeId, capabilities = [], capacity } = {}) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    const at = this.#now();
    return this.#tx(() => {
      this.#db.prepare(
        `INSERT INTO nodes (node_id, capabilities_json, available, total_weight, available_weight, enrolled_at, heartbeat_at)
         VALUES (?, ?, 1, ?, ?, ?, ?)
         ON CONFLICT(node_id) DO UPDATE SET capabilities_json = excluded.capabilities_json,
           available = 1, total_weight = excluded.total_weight,
           available_weight = excluded.available_weight, heartbeat_at = excluded.heartbeat_at`,
      ).run(nodeId, JSON.stringify(capabilities), capacity?.totalWeight ?? null,
        capacity?.availableWeight ?? capacity?.totalWeight ?? null, at, at);
      const row = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
      return {
        nodeId,
        capabilities: JSON.parse(row.capabilities_json),
        available: row.available === 1,
        capacity: row.total_weight === null ? null : { totalWeight: row.total_weight, availableWeight: row.available_weight },
      };
    });
  }

  async setNodeAvailable(nodeId, available) {
    const row = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
    if (!row) fail("not_found", `node not found: ${nodeId}`);
    this.#db.prepare("UPDATE nodes SET available = ? WHERE node_id = ?").run(available ? 1 : 0, nodeId);
    return { nodeId, available: Boolean(available) };
  }

  async heartbeatNode({ nodeId, capacity, runningJobIds = [] } = {}) {
    const row = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
    if (!row) fail("not_found", `node not found: ${nodeId}`);
    const at = this.#now();
    this.#db.prepare(
      "UPDATE nodes SET available = 1, heartbeat_at = ?, total_weight = COALESCE(?, total_weight), available_weight = COALESCE(?, available_weight) WHERE node_id = ?",
    ).run(at, capacity?.totalWeight ?? null, capacity?.availableWeight ?? null, nodeId);
    return { nodeId, available: true, ts: at, runningJobIds: [...runningJobIds] };
  }

  /**
   * Atomic claim hook: serialized on a promise chain + BEGIN IMMEDIATE.
   * Picks the oldest queued job whose required capabilities the node has
   * (and whose weight fits). Records the original node on first claim.
   */
  async claimNext({ nodeId } = {}) {
    const run = () => this.#claimNextTx(nodeId);
    const result = this.#claimChain.then(run, run);
    this.#claimChain = result.catch(() => {});
    return result;
  }

  /** Alias for claimNext. */
  async claim(options) { return this.claimNext(options); }

  #claimNextTx(nodeId) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    let appended = null;
    let claimOut = null;
    const record = this.#tx(() => {
      const node = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
      if (!node) fail("not_found", `node not found: ${nodeId}`);
      if (node.available !== 1) fail("node_unavailable", `node ${nodeId} is unavailable`);
      const capabilities = new Set(JSON.parse(node.capabilities_json));
      const candidates = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      for (const candidate of candidates) {
        const job = JSON.parse(candidate.job_json);
        const required = job.constraints?.capabilities ?? [];
        if (!required.every((cap) => capabilities.has(cap))) continue;
        if (node.available_weight !== null && job.weight > node.available_weight) continue;
        // Resume affinity: a queued job that already ran is only claimable
        // by its recorded node.
        if (candidate.original_node_id && candidate.original_node_id !== nodeId) continue;
        const row = { ...candidate };
        row.fencing_token += 1;
        row.attempt_id = this.#generateId("attempt");
        row.lease_id = this.#generateId("lease");
        const at = this.#now();
        row.lease_acquired_at = at;
        row.lease_expires_at = at + this.#leaseMs;
        row.current_node_id = nodeId;
        row.original_node_id = row.original_node_id ?? nodeId;
        row.status = "running";
        row.status_reason = null;
        appended = this.#insertEvent(row, {
          kind: "status", status: "running",
          attemptId: row.attempt_id, nodeId, fencingToken: row.fencing_token,
        });
        this.#persistJob(row);
        if (node.available_weight !== null) {
          this.#db.prepare("UPDATE nodes SET available_weight = available_weight - ? WHERE node_id = ?")
            .run(job.weight, nodeId);
        }
        const lease = createLeaseFence({
          leaseId: row.lease_id, jobId: row.job_id, nodeId,
          fencingToken: row.fencing_token,
          acquiredAt: row.lease_acquired_at, expiresAt: row.lease_expires_at,
        }, { now: this.#now });
        const enrol = {
          contractVersion: CONTRACT_VERSION, nodeId,
          capabilities: [...capabilities],
          capacity: node.total_weight === null
            ? { totalWeight: 1_000_000, availableWeight: 1_000_000 }
            : { totalWeight: node.total_weight, availableWeight: Math.max(node.available_weight, job.weight) },
          labels: {}, enrolledAt: node.enrolled_at,
        };
        claimOut = createClaim({
          claimId: this.#generateId("claim"), nodeId, jobId: row.job_id,
          weight: job.weight, lease,
        }, { job, node: enrol, now: this.#now });
        return this.#record(row);
      }
      return null;
    });
    if (!record) return null;
    if (appended) this.#notify(record.jobId);
    return { ...record, claim: claimOut, lease: claimOut.lease, snapshot: this.#statusSnapshot(this.#requireJob(record.jobId)) };
  }

  // -- worker write hooks (fenced) ----------------------------------------------

  async appendLog({ jobId, nodeId, attemptId, fencingToken, stream, text } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, (row) =>
      this.#insertEvent(row, { kind: "log", stream, text, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
  }

  async appendArtifact({ jobId, nodeId, attemptId, fencingToken, artifactRef, mediaType, sizeBytes } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, (row) =>
      this.#insertEvent(row, { kind: "artifact", artifactRef, mediaType, sizeBytes, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
  }

  #appendWorkerEvent(jobId, fence, insert) {
    let event = null;
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      this.#checkFence(row, fence);
      event = insert(row);
      this.#persistJob(row);
      return this.#record(row, { event });
    });
    this.#notify(jobId);
    return record;
  }

  /**
   * Atomic terminal hook for workers: commits the single terminal record
   * only when the presenter still holds the current fence. After a cancel
   * (or a first completion) a late write fails instead of overwriting.
   */
  async complete({ jobId, nodeId, attemptId, fencingToken, status, reason, exitCode, artifactRefs = [] } = {}) {
    if (!TERMINAL.has(status)) fail("validation", `completion status must be terminal, got ${status}`);
    if (status === "failed" && !(typeof reason === "string" && reason.length > 0)) {
      fail("validation", "reason is required for a failed completion");
    }
    let event = null;
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      this.#checkFence(row, { nodeId, attemptId, fencingToken });
      event = this.#commitTerminal(row, { status, reason: reason ?? null, exitCode });
      this.#restoreCapacity(row);
      return this.#record(row, { event, artifactRefs });
    });
    this.#notify(jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  /** Alias for complete (terminal store hook). */
  async tryComplete(options) { return this.complete(options); }

  // -- lost sweep / owner transfer / callback delivery ---------------------------

  /**
   * Mark every still-running job whose lease has expired (`now >=
   * lease_expires_at`, the fence boundary) as terminal `lost`, bumping its
   * fencing token and committing the outbox delivery in the same
   * transaction as the terminal record. System operation (no owner
   * principal): expiry is dispatcher-observed, not owner-asserted.
   * Returns the records that transitioned, oldest first.
   */
  async sweepExpiredLeases({ reason = "lease expired" } = {}) {
    const lost = [];
    const swept = [];
    this.#tx(() => {
      const at = this.#now();
      const expired = this.#db.prepare(
        `SELECT * FROM jobs WHERE status = 'running'
           AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?
         ORDER BY created_at ASC, job_id ASC`,
      ).all(at);
      for (const candidate of expired) {
        const row = { ...candidate };
        row.fencing_token += 1;
        const event = this.#commitTerminal(row, { status: "lost", reason });
        this.#restoreCapacity(row);
        lost.push(row.job_id);
        swept.push({ ...this.#record(row, { event }), snapshot: this.#statusSnapshot(row) });
      }
    });
    for (const jobId of lost) this.#notify(jobId);
    return swept;
  }

  /**
   * Authorized compare-and-swap owner transfer. Only the current owner
   * (any of its sessions) may transfer (`forbidden` otherwise); the
   * transfer additionally requires the expected current owner to still
   * match at commit time (`owner_conflict` when a competing transfer
   * already landed — `expectedOwnerId` defaults to the caller). On success
   * the old owner immediately loses status/cancel (owner-scoped reads
   * fail `forbidden`, lists exclude the job), and a supplied `wakeTarget`
   * retargets every still-pending callback delivery so the next retry
   * goes to the new target. Works in any job status, including terminal
   * with a delivery still pending. No job event is appended.
   */
  async transferOwnership({ principal, jobId, newOwnerId, expectedOwnerId, wakeTarget } = {}) {
    const callerId = requirePrincipal(principal);
    if (typeof newOwnerId !== "string" || newOwnerId.length === 0) {
      fail("validation", "newOwnerId must be a non-empty string");
    }
    if (wakeTarget !== undefined) this.#validateWakeTarget(wakeTarget);
    const expected = expectedOwnerId ?? callerId;
    if (typeof expected !== "string" || expected.length === 0) {
      fail("validation", "expectedOwnerId must be a non-empty string when present");
    }
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      if (row.owner_id !== callerId) {
        fail("forbidden", `owner ${callerId} may not transfer job ${row.job_id} owned by ${row.owner_id}`);
      }
      if (row.owner_id !== expected) {
        fail("owner_conflict", `job ${row.job_id} is owned by ${row.owner_id}, not expected owner ${expected}; transfer conflicts`);
      }
      if (newOwnerId === row.owner_id) {
        fail("validation", `newOwnerId must differ from the current owner ${row.owner_id}; use retargetCallback to change only the wake target`);
      }
      const collision = this.#db.prepare(
        "SELECT job_id FROM jobs WHERE owner_id = ? AND idempotency_key = ? AND job_id != ?",
      ).get(newOwnerId, row.idempotency_key, row.job_id);
      if (collision) {
        fail("owner_conflict", `new owner ${newOwnerId} already has job ${collision.job_id} with idempotencyKey ${row.idempotency_key}`);
      }
      const previousOwnerId = row.owner_id;
      row.owner_id = newOwnerId;
      const job = JSON.parse(row.job_json);
      job.owner = { ...job.owner, id: newOwnerId };
      row.job_json = JSON.stringify(job);
      let retargeted = 0;
      if (wakeTarget !== undefined) retargeted = this.#applyWakeTarget(row, wakeTarget);
      this.#persistJob(row);
      return this.#record(row, { previousOwnerId, newOwnerId, retargeted });
    });
    record.snapshot = this.#statusSnapshot(this.#requireJob(record.jobId));
    return record;
  }

  /**
   * Retarget a job's opaque wake target (current owner only): updates the
   * job and every still-pending callback delivery, so the next retry is
   * invoked with the new target. Acknowledged deliveries are untouched.
   * No job event is appended. Returns the record with `retargeted` count.
   */
  async retargetCallback({ principal, jobId, wakeTarget } = {}) {
    if (wakeTarget === undefined) fail("validation", "wakeTarget is required");
    this.#validateWakeTarget(wakeTarget);
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      requireOwner(row, principal);
      const retargeted = this.#applyWakeTarget(row, wakeTarget);
      this.#persistJob(row);
      return this.#record(row, { retargeted });
    });
    record.snapshot = this.#statusSnapshot(this.#requireJob(record.jobId));
    return record;
  }

  /**
   * Owner-scoped callback delivery inspection: the outbox rows for jobs
   * the principal owns (optionally one job / one status). After a
   * transfer the old owner's view is empty for the job.
   */
  async listCallbacks({ principal, jobId, status } = {}) {
    const ownerId = requirePrincipal(principal);
    if (status !== undefined && status !== "pending" && status !== "acked") {
      fail("validation", `callback status filter must be pending or acked, got ${status}`);
    }
    const clauses = ["j.owner_id = ?"];
    const params = [ownerId];
    if (jobId !== undefined) { clauses.push("o.job_id = ?"); params.push(jobId); }
    if (status !== undefined) { clauses.push("o.status = ?"); params.push(status); }
    const rows = this.#db.prepare(
      `SELECT o.* FROM callback_outbox o JOIN jobs j ON j.job_id = o.job_id
       WHERE ${clauses.join(" AND ")} ORDER BY o.created_at ASC, o.delivery_id ASC`,
    ).all(...params);
    return rows.map((row) => this.#deliveryRecord(row));
  }

  /**
   * Deliver due pending callbacks through the configured hook only.
   * Serialized per dispatcher. Each due row is invoked once per call with
   * its current wake target and run id as separate argv entries; exit 0
   * acknowledges (persisted — never redelivered, including across
   * restarts), every other outcome stays pending with exponential backoff
   * on the injected clock. Acknowledgement (and the retry bookkeeping) is
   * a compare-and-swap on the wake target read before invocation: a
   * transfer/retarget landing while the hook runs leaves the delivery
   * pending for the new target, even on a late exit 0, and the voided
   * attempt is not counted against it. With no hook configured this is a
   * no-op returning `[]` and rows remain pending. Returns one outcome per
   * attempted delivery; hook failures are outcomes, never thrown.
   */
  async dispatchCallbacks({ limit } = {}) {
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
      fail("validation", "limit must be a positive integer when present");
    }
    const run = () => this.#dispatchDue(limit);
    const result = this.#callbackChain.then(run, run);
    this.#callbackChain = result.catch(() => {});
    return result;
  }

  async #dispatchDue(limit) {
    if (!this.#callbackHook) return [];
    const outcomes = [];
    const attempted = new Set();
    for (;;) {
      if (limit !== undefined && outcomes.length >= limit) break;
      const attemptedIds = [...attempted];
      const exclusion = attemptedIds.length > 0
        ? `AND delivery_id NOT IN (${attemptedIds.map(() => "?").join(", ")})`
        : "";
      const row = this.#db.prepare(
        `SELECT * FROM callback_outbox
         WHERE status = 'pending' AND next_attempt_at <= ? ${exclusion}
         ORDER BY created_at ASC, delivery_id ASC LIMIT 1`,
      ).get(this.#now(), ...attemptedIds);
      if (!row) break;
      attempted.add(row.delivery_id);
      const attemptedWakeTargetJson = row.wake_target_json;
      const delivery = this.#deliveryRecord(row);
      // eslint-disable-next-line no-await-in-loop
      const outcome = await invokeCallbackHook({
        hook: this.#callbackHook,
        spawn: this.#callbackSpawn,
        wakeTarget: delivery.wakeTarget,
        runId: delivery.runId,
        timeoutMs: this.#callbackTimeoutMs,
      });
      const hookAcked = outcome.exitCode === 0;
      const attempts = delivery.attempts + 1;
      const settledAt = this.#now();
      const nextAttemptAt = hookAcked
        ? settledAt
        : settledAt + computeCallbackBackoffMs(attempts, { baseMs: this.#callbackBaseMs, maxMs: this.#callbackMaxMs });
      let applied = false;
      let persistedAttempts = delivery.attempts;
      let persistedNextAttemptAt = delivery.nextAttemptAt;
      this.#tx(() => {
        // Compare-and-swap on the wake target attempted above: if a
        // transfer/retarget landed while the hook ran, wake_target_json no
        // longer matches and this UPDATE applies nothing — the delivery
        // stays pending for the new target (the attempt neither
        // acknowledges it nor counts against the new target). Only the
        // delivery-state fields move here; wake_target_json itself is
        // never rewritten by an attempt.
        const info = this.#db.prepare(
          `UPDATE callback_outbox SET status = ?, attempts = ?, next_attempt_at = ?,
             last_exit_code = ?, last_error = ?, acked_at = ?, updated_at = ?
           WHERE delivery_id = ? AND status = 'pending' AND wake_target_json = ?`,
        ).run(
          hookAcked ? "acked" : "pending",
          attempts,
          nextAttemptAt,
          outcome.exitCode,
          outcome.error ?? (outcome.timedOut ? "callback hook timed out" : null),
          hookAcked ? settledAt : null,
          settledAt,
          delivery.deliveryId,
          attemptedWakeTargetJson,
        );
        applied = Number(info.changes ?? 0) > 0;
        if (!applied) {
          const current = this.#db.prepare(
            "SELECT attempts, next_attempt_at FROM callback_outbox WHERE delivery_id = ?",
          ).get(delivery.deliveryId);
          if (current) {
            persistedAttempts = current.attempts;
            persistedNextAttemptAt = current.next_attempt_at;
          }
        }
      });
      outcomes.push({
        deliveryId: delivery.deliveryId,
        jobId: delivery.jobId,
        runId: delivery.runId,
        wakeTarget: delivery.wakeTarget,
        exitCode: outcome.exitCode,
        signal: outcome.signal,
        timedOut: outcome.timedOut,
        acked: hookAcked && applied,
        attempts: applied ? attempts : persistedAttempts,
        nextAttemptAt: applied ? nextAttemptAt : persistedNextAttemptAt,
      });
    }
    return outcomes;
  }

  // -- loopback handler (no sockets) --------------------------------------------

  /**
   * In-process loopback routing for the authenticated job API:
   *   POST /jobs                    submit (body: { job, grant?, wakeTarget? })
   *   GET  /jobs                    list (query: status?)
   *   GET  /jobs/:id                status
   *   GET  /jobs/:id/events         events (query: afterSeq? | cursor? | wait=1&timeoutMs?)
   *   POST /jobs/:id/cancel         cancel (body: { reason? })
   *   POST /jobs/:id/resume         resume
   *   POST /jobs/:id/transfer       owner transfer (body: { newOwnerId, expectedOwnerId?, wakeTarget? })
   *   POST /jobs/:id/callback-retarget  retarget wake target (body: { wakeTarget })
   *   GET  /jobs/:id/callbacks      callback deliveries (query: status?)
   *   POST /callbacks/dispatch      deliver due callbacks via the configured hook (body: { limit? })
   *   POST /nodes/:id/claim         claim next queued job for that node
   * Returns `{ status, body }`; JobError codes map to HTTP-ish statuses and
   * `node_unavailable` is returned in the body, not thrown past the handler.
   */
  async handle({ method = "GET", path = "/", query = {}, body = {}, principal } = {}) {
    const verb = String(method).toUpperCase();
    const segments = String(path).split("/").filter(Boolean).map((s) => decodeURIComponent(s));
    try {
      if (verb === "POST" && segments.length === 1 && segments[0] === "jobs") {
        const out = await this.submit({ principal, job: body.job, grant: body.grant, wakeTarget: body.wakeTarget });
        return { status: out.deduplicated ? 200 : 201, body: out };
      }
      if (verb === "GET" && segments.length === 1 && segments[0] === "jobs") {
        return { status: 200, body: { jobs: await this.list({ principal, status: query.status }) } };
      }
      if (segments[0] === "jobs" && segments.length >= 2) {
        const jobId = segments[1];
        if (verb === "GET" && segments.length === 2) {
          return { status: 200, body: await this.status({ principal, jobId }) };
        }
        if (verb === "GET" && segments.length === 3 && segments[2] === "events") {
          const args = {
            principal, jobId,
            afterSeq: query.afterSeq !== undefined ? Number(query.afterSeq) : 0,
            cursor: query.cursor,
          };
          const out = query.wait === "1" || query.wait === "true"
            ? await this.wait({ ...args, timeoutMs: Number(query.timeoutMs ?? 0) })
            : await this.readEvents(args);
          return { status: 200, body: out };
        }
        if (verb === "POST" && segments.length === 3 && segments[2] === "cancel") {
          return { status: 200, body: await this.cancel({ principal, jobId, reason: body.reason }) };
        }
        if (verb === "POST" && segments.length === 3 && segments[2] === "resume") {
          return { status: 200, body: await this.resume({ principal, jobId }) };
        }
        if (verb === "POST" && segments.length === 3 && segments[2] === "transfer") {
          return {
            status: 200,
            body: await this.transferOwnership({
              principal, jobId,
              newOwnerId: body.newOwnerId,
              expectedOwnerId: body.expectedOwnerId,
              wakeTarget: body.wakeTarget,
            }),
          };
        }
        if (verb === "POST" && segments.length === 3 && segments[2] === "callback-retarget") {
          return { status: 200, body: await this.retargetCallback({ principal, jobId, wakeTarget: body.wakeTarget }) };
        }
        if (verb === "GET" && segments.length === 3 && segments[2] === "callbacks") {
          return { status: 200, body: { callbacks: await this.listCallbacks({ principal, jobId, status: query.status }) } };
        }
      }
      if (verb === "POST" && segments.length === 2 && segments[0] === "callbacks" && segments[1] === "dispatch") {
        return { status: 200, body: { deliveries: await this.dispatchCallbacks({ limit: body.limit }) } };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "claim") {
        const out = await this.claimNext({ nodeId: segments[1] });
        return { status: out ? 200 : 204, body: out };
      }
      return { status: 404, body: { error: "not_found", message: `no route for ${verb} ${path}` } };
    } catch (error) {
      if (error instanceof JobError) {
        const statusByCode = {
          unauthenticated: 401, forbidden: 403, not_found: 404, validation: 400,
          stale_fence: 409, already_terminal: 409, node_unavailable: 409, owner_conflict: 409,
        };
        return { status: statusByCode[error.code] ?? 400, body: { error: error.code, message: error.message } };
      }
      throw error;
    }
  }
}

export function createJobDispatcher(options) {
  return new JobDispatcher(options);
}

/** Alias matching the loopback-dispatcher wording of the ticket. */
export function createLoopbackDispatcher(options) {
  return new JobDispatcher(options);
}

export default JobDispatcher;
