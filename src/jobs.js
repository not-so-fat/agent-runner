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
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (owner_id, idempotency_key)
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
`;

export class JobDispatcher {
  #db;
  #now;
  #idGenerator;
  #leaseMs;
  #claimChain = Promise.resolve();
  #waiters = new Map();
  #closed = false;

  constructor({ path = ":memory:", now = Date.now, idGenerator, leaseMs = 120_000 } = {}) {
    if (typeof now !== "function") throw new TypeError("now must be a function");
    if (!Number.isFinite(leaseMs) || leaseMs <= 0) throw new TypeError("leaseMs must be a positive finite number");
    this.#now = now;
    this.#idGenerator = idGenerator;
    this.#leaseMs = leaseMs;
    this.#db = new (loadDatabaseSync())(path);
    this.#db.exec("PRAGMA journal_mode = WAL");
    this.#db.exec("PRAGMA foreign_keys = ON");
    this.#db.exec(SCHEMA);
    this.#ensureLeaseColumns();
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
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      job: JSON.parse(row.job_json),
      ...extra,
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
      `UPDATE jobs SET status = ?, status_reason = ?, original_node_id = ?,
         current_node_id = ?, attempt_id = ?, lease_id = ?,
         lease_acquired_at = ?, lease_expires_at = ?,
         fencing_token = ?, next_seq = ?, updated_at = ? WHERE job_id = ?`,
    ).run(
      row.status, row.status_reason ?? null, row.original_node_id ?? null,
      row.current_node_id ?? null, row.attempt_id ?? null, row.lease_id ?? null,
      row.lease_acquired_at ?? null, row.lease_expires_at ?? null,
      row.fencing_token, row.next_seq, row.updated_at, row.job_id,
    );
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
   * with `deduplicated: true` instead of inserting a second row.
   */
  async submit({ principal, job, grant } = {}) {
    const ownerId = requirePrincipal(principal);
    const effectiveGrant = grant ?? principal?.grant;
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
      if (existing) return this.#record(existing, { deduplicated: true });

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
        created_at: Number.isFinite(job.createdAt) ? job.createdAt : at,
        updated_at: at,
      };
      this.#db.prepare(
        `INSERT INTO jobs (job_id, owner_id, idempotency_key, job_json, status, status_reason,
           original_node_id, current_node_id, attempt_id, lease_id, lease_acquired_at, lease_expires_at,
           fencing_token, next_seq, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).run(row.job_id, row.owner_id, row.idempotency_key, row.job_json, row.status, row.status_reason,
        null, null, row.attempt_id, null, null, null, row.fencing_token, 1, row.created_at, row.updated_at);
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
      row.status = "canceled";
      row.status_reason = reason;
      appended = this.#insertEvent(row, {
        kind: "terminal", status: "canceled", reason,
        attemptId: row.attempt_id, nodeId: row.current_node_id ?? UNASSIGNED_NODE,
        fencingToken: row.fencing_token,
      });
      this.#persistJob(row);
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
      event = this.#insertEvent(row, {
        kind: "terminal", status, reason: reason ?? null, exitCode,
        attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token,
      });
      row.status = status;
      row.status_reason = reason ?? null;
      this.#persistJob(row);
      this.#restoreCapacity(row);
      return this.#record(row, { event, artifactRefs });
    });
    this.#notify(jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  /** Alias for complete (terminal store hook). */
  async tryComplete(options) { return this.complete(options); }

  // -- loopback handler (no sockets) --------------------------------------------

  /**
   * In-process loopback routing for the authenticated job API:
   *   POST /jobs                    submit (body: { job, grant? })
   *   GET  /jobs                    list (query: status?)
   *   GET  /jobs/:id                status
   *   GET  /jobs/:id/events         events (query: afterSeq? | cursor? | wait=1&timeoutMs?)
   *   POST /jobs/:id/cancel         cancel (body: { reason? })
   *   POST /jobs/:id/resume         resume
   *   POST /nodes/:id/claim         claim next queued job for that node
   * Returns `{ status, body }`; JobError codes map to HTTP-ish statuses and
   * `node_unavailable` is returned in the body, not thrown past the handler.
   */
  async handle({ method = "GET", path = "/", query = {}, body = {}, principal } = {}) {
    const verb = String(method).toUpperCase();
    const segments = String(path).split("/").filter(Boolean).map((s) => decodeURIComponent(s));
    try {
      if (verb === "POST" && segments.length === 1 && segments[0] === "jobs") {
        const out = await this.submit({ principal, job: body.job, grant: body.grant });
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
          stale_fence: 409, already_terminal: 409, node_unavailable: 409,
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
