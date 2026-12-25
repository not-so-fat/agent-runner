// In-memory fixture transport: a deterministic service double built from
// the golden consumer vectors in protocol.js.
//
// It implements the server side of the typed submit protocol (submit,
// status, list, cancel, resume, capacity, drain, event replay/stream and
// Dealer completion) behind the same transport shape the generic Client
// consumes: `send(message)` in, `onMessage(handler)` out. The golden edit
// job is preloaded — released at its queued event, with the remaining
// golden events pending — so submits of the same fixture dedupe to one job,
// event reads replay then stream, and `wait` can block on the terminal
// event. No sockets, no timers; delivery happens on microtasks.

import { createHash } from "node:crypto";
import {
  CONTRACT_VERSION,
  GOLDEN_VECTORS,
  MESSAGE_TYPES,
  PROTOCOL_NAME,
  PROTOCOL_VERSION,
  TERMINAL_JOB_STATUSES,
  grantDeckIds,
  replayEvents,
  requiredScopeForMode,
  validateAttemptCompletion,
  validateGrant,
  cleanJob,
  validateJob,
} from "./protocol.js";
import { SUBMIT_TYPES } from "./client.js";
import { expandJobV2, validateJobV2 } from "./contract.js";
import {
  FleetHealthLog,
  buildFleetSnapshot,
  validateFleetSnapshot,
} from "./fleet.js";

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const clone = (v) => structuredClone(v);

// Dedupe keys are scoped by the authorizing identity (owner plus
// the grant the job is bound to) and the job id: the same id presented
// by another owner or grant is a different job, never a dedupe hit.
// Owner and grant binding are record metadata, never job fields.
function dedupeScope(job, ownerId, grantId) {
  if (
    !isNonEmptyString(job?.id) ||
    !isNonEmptyString(ownerId) ||
    !isNonEmptyString(grantId)
  ) {
    return null;
  }
  return JSON.stringify([ownerId, grantId, job.id]);
}

const FIXTURE_NODE_ID = "node-dealer-1";

/**
 * The two-node fleet fixture: one healthy node running a job and one
 * drained node, a queued job with its reason, and one account projected
 * by both nodes (cap 10, used 2) that must be counted exactly once.
 * Built through the same `buildFleetSnapshot` projection the durable
 * dispatcher uses, so the fixture and the real snapshot agree in shape.
 */
function fixtureReport() {
  const client = (providers) => ({
    binary: true, auth: true, available: true,
    provider: providers[0], providers,
    state: "yes", reason: "yes: signed in",
  });
  return {
    clients: {
      claude: client(["anthropic"]),
      codex: client(["openai"]),
      cursor: client(["cursor"]),
      muse: client(["meta"]),
    },
    meta: { available: true, source: "env", provider: "meta" },
    ember: true,
  };
}

export function createFleetFixtureSnapshot({ now = () => 1_700_000_000_000 } = {}) {
  const base = typeof now === "function" ? now() : now;
  const account = { clientId: "client-deck-1", accountId: "acct-deck-1", status: "active" };
  return buildFleetSnapshot({
    now: base,
    nodes: [
      {
        nodeId: "node-dealer-1", state: "active", draining: false, available: true,
        kind: "local-vps", labels: { host: "vps", pool: "local-vps" },
        runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: fixtureReport(),
        capabilities: ["read", "write"],
        os: "linux/x64", freeCpu: 3, freeRamMb: 3072, freeSlots: 2, load: 0.4,
        cliLogin: "runner", cliAccount: "acct-deck-1",
        enrolledAt: base - 120_000, heartbeatAt: base - 5_000,
      },
      {
        nodeId: "node-vps-2", state: "draining", draining: true, available: false,
        kind: "local-vps", labels: { host: "vps", pool: "local-vps" },
        runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: fixtureReport(),
        capabilities: ["read", "write"],
        os: "linux/x64", freeCpu: 4, freeRamMb: 4096, freeSlots: 3, load: 0.1,
        cliLogin: "runner", cliAccount: "acct-deck-1",
        enrolledAt: base - 240_000, heartbeatAt: base - 10_000,
      },
    ],
    jobs: [
      {
        jobId: "job-fleet-running-1", status: "running", reason: null,
        nodeId: "node-dealer-1", clientId: "client-deck-1", accountId: "acct-deck-1",
      },
      {
        jobId: "job-fleet-queued-1", status: "queued", reason: "waiting: eligible on node node-dealer-1",
        originalNodeId: "node-vps-2", clientId: "client-deck-1", accountId: "acct-deck-1",
      },
    ],
    // The same account projected once per node: counted once, used 2.
    accounts: [{ ...account }, { ...account }],
  });
}

function snapshotFromEvent(event, previous) {
  if (event.kind === "status" || event.kind === "terminal") {
    return {
      contractVersion: CONTRACT_VERSION,
      jobId: event.jobId,
      status: event.payload.status,
      reason: event.payload.reason ?? null,
      seq: event.seq,
      ts: event.ts,
      ...(event.payload.failure ? { failure: event.payload.failure } : {}),
    };
  }
  return {
    contractVersion: CONTRACT_VERSION,
    jobId: event.jobId,
    status: previous?.status ?? "running",
    reason: previous?.reason ?? null,
    seq: event.seq,
    ts: event.ts,
  };
}

export class FixtureTransport {
  #now;
  #autoStream;
  #holdTerminal;
  #availableResumeNodes;
  #handlers = new Set();
  #records = new Map();
  #byDedupeKey = new Map();
  #grants = new Map();
  #counter = 0;
  #drainedNodes = new Set();
  #fleetSnapshot;
  #fleetLog;
  #inputFiles = new Map();
  sent = [];

  constructor({
    now = () => 1_700_000_000_000,
    autoStream = true,
    holdTerminal = false,
    seedGoldenJob = true,
    availableResumeNodes,
    additionalGrants,
  } = {}) {
    this.#now = now;
    this.#autoStream = autoStream;
    this.#holdTerminal = holdTerminal;
    const goldenEdit = GOLDEN_VECTORS.deckEditJob;
    this.#availableResumeNodes = new Set(
      availableResumeNodes ?? [goldenEdit.resumeSessionId, FIXTURE_NODE_ID],
    );
    // Golden grants plus any caller-supplied grants (multi-owner doubles
    // seed a second owner's grant here so list isolation is testable
    // through the authenticated submit path; leader grants provisioned
    // with createLeaderGrant are seeded the same way and are then
    // recognized by the same subject/reference/scope check).
    const extras = Array.isArray(additionalGrants) ? additionalGrants : [];
    for (const grant of [GOLDEN_VECTORS.deckReadonlyGrant, GOLDEN_VECTORS.deckEditGrant, ...extras]) {
      if (isObject(grant) && isNonEmptyString(grant.id)) {
        this.#grants.set(grant.id, clone(grant));
      }
    }
    this.#fleetSnapshot = createFleetFixtureSnapshot({ now: this.#now });
    this.#fleetLog = new FleetHealthLog({ now: this.#now });
    // Baseline observation: the healthy/drained fixture has no active
    // incident, so a fresh transport starts with an empty health log.
    this.#fleetLog.observe(clone(this.#fleetSnapshot));
    if (seedGoldenJob) {
      const events = clone(GOLDEN_VECTORS.events);
      this.#addRecord({
        job: clone(goldenEdit),
        ownerId: GOLDEN_VECTORS.deckEditGrant.subject.id,
        grantId: GOLDEN_VECTORS.deckEditGrant.id,
        wakeTarget: goldenEdit.wakeTarget,
        events: events.slice(0, 1),
        pending: events.slice(1),
        held: [],
      });
    }
  }

  get jobCount() {
    return this.#records.size;
  }

  /** Current fleet snapshot fixture (clone). Reading it observes health. */
  fleetSnapshot() {
    this.#observeFleet();
    return clone(this.#fleetSnapshot);
  }

  /**
   * Replace the fleet snapshot fixture (test injection point). Accepts a
   * built snapshot; publishing is deduplicated, so observing the same
   * unhealthy snapshot repeatedly emits one event per incident.
   */
  setFleetSnapshot(snapshot) {
    const check = validateFleetSnapshot(snapshot);
    if (!check.ok) throw new TypeError(`invalid fleet snapshot: ${check.errors.join("; ")}`);
    this.#fleetSnapshot = clone(snapshot);
    return clone(this.#fleetSnapshot);
  }

  /** Observe the current fleet snapshot; returns newly published events. */
  observeFleetHealth() {
    return this.#observeFleet();
  }

  /** Fleet health events after a cursor/afterSeq from the fixture log. */
  readFleetHealthEvents(args = {}) {
    this.#observeFleet();
    return this.#fleetLog.read(args);
  }

  #observeFleet() {
    return this.#fleetLog.observe(clone(this.#fleetSnapshot));
  }

  /**
   * Cloned jobs currently held by the fixture, in insertion order. Each
   * entry is the stored job plus its record metadata (`ownerId`,
   * `grantId`) — the bindings live on the record, never on the job.
   */
  jobs() {
    return [...this.#records.values()].map((record) => ({
      ...clone(record.job), ownerId: record.ownerId, grantId: record.grantId,
    }));
  }

  onMessage(handler) {
    this.#handlers.add(handler);
    return () => this.#handlers.delete(handler);
  }

  /** Push an inbound message to subscribers (test injection point). */
  emit(message) {
    for (const handler of [...this.#handlers]) handler(message);
  }

  async close() {
    this.#handlers.clear();
  }

  async send(message) {
    this.sent.push(message);
    queueMicrotask(() => this.#route(message));
    return message;
  }

  #addRecord(record) {
    record.snapshot = snapshotFromEvent(record.events.at(-1), null);
    this.#records.set(record.job.id, record);
    const scope = dedupeScope(record.job, record.ownerId, record.grantId);
    if (scope) this.#byDedupeKey.set(scope, record);
    return record;
  }

  #emitResponse(request, type, payload) {
    this.emit({
      protocol: PROTOCOL_NAME,
      version: PROTOCOL_VERSION,
      type,
      id: `fixture-resp-${++this.#counter}`,
      ts: this.#now(),
      payload: { ...payload, replyTo: request.id },
    });
  }

  #emitEvent(event) {
    const type = MESSAGE_TYPES[`EVENT_${event.kind.toUpperCase()}`];
    this.emit({
      protocol: PROTOCOL_NAME,
      version: PROTOCOL_VERSION,
      type,
      id: `fixture-evt-${++this.#counter}`,
      ts: this.#now(),
      payload: clone(event),
    });
  }

  #fail(request, code, message, extra = {}) {
    this.#emitResponse(request, MESSAGE_TYPES.JOB_ERROR, {
      error: { code, message, ...extra },
      ...extra,
    });
  }

  // Returns an error payload, or null when the owner authentication passes.
  // A credential is always required: grantId plus the opaque reference
  // bound to that grant, presented by the grant's subject and currently
  // valid. OwnerId alone, grantId alone and reference alone are all
  // rejected. Messages never echo the presented credential. `ownerId`
  // is the record's owning identity (for reads) — the stored job itself
  // carries no owner.
  #authError(auth, job, ownerId) {
    if (!isObject(auth) || !isNonEmptyString(auth.ownerId)) {
      return { code: "owner_unauthorized", message: "owner authentication required" };
    }
    if (ownerId !== undefined && auth.ownerId !== ownerId) {
      return { code: "owner_unauthorized", message: "authenticated owner does not match job owner" };
    }
    if (!isNonEmptyString(auth.grantId) || !isNonEmptyString(auth.reference)) {
      return { code: "owner_unauthorized", message: "owner authentication failed" };
    }
    const grant = this.#grants.get(auth.grantId);
    if (!grant) return { code: "owner_unauthorized", message: "owner authentication failed" };
    if (auth.ownerId !== grant.subject?.id) {
      return { code: "owner_unauthorized", message: "authenticated owner does not match grant subject" };
    }
    if (auth.reference !== grant.reference) {
      return { code: "owner_unauthorized", message: "owner authentication failed" };
    }
    if (!validateGrant(grant, { now: this.#now }).ok) {
      return { code: "owner_unauthorized", message: "owner authentication failed" };
    }
    if (job) {
      // The scope the job's mode needs is derived from the mode, never
      // stored on the job.
      const modeScope = requiredScopeForMode(job.mode);
      if (modeScope && !grant.scopes.includes(modeScope)) {
        return { code: "owner_unauthorized", message: "grant does not hold a required scope" };
      }
      // A deck-bound grant (every leader grant) authorizes only its
      // provisioned decks — the leader's own first, then owner-approved
      // workers (`deckIds`; a legacy `deckId` normalizes to a singleton
      // via grantDeckIds, the same membership check validateJobForGrant
      // applies). The binding is trusted Runner configuration, never
      // taken from the submitted job.
      const boundDeckIds = grantDeckIds(grant);
      if (boundDeckIds.length > 0 && !boundDeckIds.includes(job.deckId)) {
        return { code: "owner_unauthorized", message: "grant does not authorize this deck" };
      }
    }
    return null;
  }

  #withSnapshot(record) {
    return { ...clone(record.snapshot), wakeTarget: clone(record.wakeTarget) };
  }

  #releaseOne(record, event) {
    record.events.push(event);
    record.snapshot = snapshotFromEvent(event, record.snapshot);
    this.#emitEvent(event);
  }

  // Move pending golden events into the released log, streaming each one.
  // With holdTerminal, the terminal event is held back until release().
  #releasePending(record) {
    while (record.pending.length > 0) {
      const next = record.pending[0];
      if (this.#holdTerminal && next.kind === "terminal" && record.pending.length === 1) {
        record.held.push(record.pending.shift());
        break;
      }
      this.#releaseOne(record, record.pending.shift());
    }
  }

  /** Release every pending/held event for a job, streaming each in order. */
  release(jobId) {
    const record = this.#records.get(jobId);
    if (!record) return false;
    this.#releasePending(record);
    while (record.held.length > 0) this.#releaseOne(record, record.held.shift());
    while (record.pending.length > 0) this.#releaseOne(record, record.pending.shift());
    return true;
  }

  #replay(record, cursor) {
    const afterSeq = Number.isInteger(cursor?.afterSeq) && cursor.afterSeq >= 0 ? cursor.afterSeq : 0;
    return replayEvents(clone(record.events), { contractVersion: CONTRACT_VERSION, jobId: record.job.id, afterSeq });
  }

  #appendTerminal(record, event) {
    record.pending = [];
    record.held = [];
    this.#releaseOne(record, event);
  }

  #syntheticEvent(record, kind, payload) {
    const seq = (record.events.at(-1)?.seq ?? 0) + 1;
    const last = record.events.at(-1);
    return {
      contractVersion: CONTRACT_VERSION,
      eventId: `evt-${record.job.id}-${seq}`,
      jobId: record.job.id,
      attemptId: last?.attemptId ?? `attempt-${record.job.id}`,
      nodeId: last?.nodeId ?? FIXTURE_NODE_ID,
      seq,
      ts: this.#now(),
      fencingToken: last?.fencingToken ?? 1,
      kind,
      payload,
    };
  }

  #route(request) {
    const payload = request.payload ?? {};
    const ok = (extra) => this.#emitResponse(request, MESSAGE_TYPES.JOB_RESULT, extra);
    const recordFor = (jobId) => this.#records.get(jobId);
    const notFound = (jobId) =>
      this.#fail(request, "job_not_found", `job not found: ${jobId}`, { jobId });

    switch (request.type) {
      case SUBMIT_TYPES.SUBMIT: {
        const { auth, wakeTarget } = payload;
        // Only v2 jobs are accepted, through the same door validation as
        // the durable dispatcher (owner and grant binding from the
        // authenticated grant); a v1 job is rejected here by name.
        let job = payload.job;
        {
          const v2check = validateJobV2(job);
          if (!v2check.ok) return this.#fail(request, "invalid_job", `invalid_job: ${v2check.errors.join("; ")}`);
          job = expandJobV2(job, {
            ownerId: auth?.ownerId,
            grant: this.#grants.get(auth?.grantId),
            grantId: auth?.grantId,
            now: this.#now,
          });
        }
        const authError = this.#authError(auth, job);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: job.id });
        let record = this.#byDedupeKey.get(dedupeScope(job, auth.ownerId, auth.grantId));
        // Only a record owned by (and bound to a grant of) the
        // submitting identity may be returned or mutated here; any
        // other collision is treated as a miss, never a hit.
        if (
          record &&
          (record.ownerId !== auth.ownerId ||
            record.grantId !== auth.grantId ||
            record.job.id !== job.id)
        ) {
          record = undefined;
        }
        let existed = Boolean(record);
        if (!record) {
          const byId = this.#records.get(job.id);
          if (byId) {
            // Job ids are primary keys: never overwrite a record the
            // submitter is not authorized for. An authorized re-submit
            // of the same id dedupes onto the existing record instead.
            if (byId.ownerId !== auth.ownerId || byId.grantId !== auth.grantId) {
              return this.#fail(request, "owner_unauthorized", "owner authentication failed", { jobId: job.id });
            }
            record = byId;
            existed = true;
          } else {
            // Input files (NOT-1456): a job naming unstaged bytes is refused
            // `input_file_missing` naming the path, and no record is stored.
            if (Array.isArray(job.inputFiles)) {
              for (const file of job.inputFiles) {
                const staged = this.#inputFiles.get(`${auth.ownerId}\0${file.sha256}`);
                if (!staged?.complete || staged.sizeBytes !== file.sizeBytes) {
                  return this.#fail(
                    request,
                    "input_file_missing",
                    `input_file_missing: input file ${file.path} (${file.sha256}) has not been staged by owner ${auth.ownerId} with sizeBytes ${file.sizeBytes}`,
                    { jobId: job.id },
                  );
                }
              }
            }
            record = {
              job: cleanJob(job),
              ownerId: auth.ownerId,
              grantId: auth.grantId,
              wakeTarget: clone(wakeTarget ?? job.wakeTarget ?? `job-events:${job.id}`),
              events: [],
              pending: [],
              held: [],
            };
            // Synthetic queued event first; #addRecord derives the snapshot.
            const queued = {
              contractVersion: CONTRACT_VERSION,
              eventId: `evt-${job.id}-1`,
              jobId: job.id,
              attemptId: `attempt-${job.id}`,
              nodeId: FIXTURE_NODE_ID,
              seq: 1,
              ts: this.#now(),
              fencingToken: 1,
              kind: "status",
              payload: { status: "queued", reason: "waiting: eligible on node node-dealer-1" },
            };
            record.events = [queued];
            this.#addRecord(record);
          }
        }
        if (existed && wakeTarget !== undefined) {
          record.wakeTarget = clone(wakeTarget);
        }
        return ok({
          jobId: record.job.id,
          runId: record.job.id,
          status: record.snapshot.status,
          reason: record.snapshot.reason,
          seq: record.snapshot.seq,
          wakeTarget: clone(record.wakeTarget),
        });
      }
      case SUBMIT_TYPES.STATUS: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        return ok({ status: this.#withSnapshot(record), jobId: record.job.id });
      }
      case SUBMIT_TYPES.LIST: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        // Only jobs owned by the authenticated owner are visible; other
        // owners' jobs are neither returned nor hinted at.
        const jobs = [...this.#records.values()]
          .filter((r) => r.ownerId === payload.auth.ownerId)
          .map((r) => this.#withSnapshot(r));
        return ok({ jobs });
      }
      case SUBMIT_TYPES.CANCEL: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        if (!TERMINAL_JOB_STATUSES.includes(record.snapshot.status)) {
          const event = this.#syntheticEvent(record, "terminal", {
            status: "canceled",
            reason: "canceled by owner",
          });
          this.#appendTerminal(record, event);
        }
        const terminal = record.events.at(-1);
        return ok({ jobId: record.job.id, event: clone(terminal), status: this.#withSnapshot(record) });
      }
      case SUBMIT_TYPES.RESUME: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        const affinity = record.job.resumeSessionId;
        if (affinity !== null && affinity !== undefined && !this.#availableResumeNodes.has(affinity)) {
          return this.#fail(request, "resume_node_unavailable", `resume node unavailable for job ${payload.jobId}`, {
            jobId: payload.jobId,
            resumeSessionId: affinity,
          });
        }
        if (payload.wakeTarget !== undefined) record.wakeTarget = clone(payload.wakeTarget);
        if (this.#autoStream) this.#releasePending(record);
        const events = this.#replay(record, payload.cursor);
        return ok({
          jobId: record.job.id,
          events,
          afterSeq: events.at(-1)?.seq ?? payload.cursor?.afterSeq ?? 0,
          status: this.#withSnapshot(record),
        });
      }
      case SUBMIT_TYPES.EVENTS_READ: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        if (this.#autoStream) this.#releasePending(record);
        const events = this.#replay(record, payload.cursor);
        const last = record.events.at(-1);
        const atTerminal = last?.kind === "terminal" && last.seq === payload.cursor?.afterSeq;
        return ok({
          jobId: record.job.id,
          events,
          ...(atTerminal ? { terminal: clone(last) } : {}),
          afterSeq: events.at(-1)?.seq ?? payload.cursor?.afterSeq ?? 0,
        });
      }
      case SUBMIT_TYPES.CAPACITY: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        return ok({
          nodes: this.#fleetSnapshot.nodes.map((n) => ({ nodeId: n.nodeId, ...n })),
        });
      }
      case SUBMIT_TYPES.DRAIN: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        const nodeId = payload.nodeId ?? FIXTURE_NODE_ID;
        this.#drainedNodes.add(nodeId);
        return ok({
          drained: true,
          nodeId,
          runningJobIds: [...this.#records.values()]
            .filter((r) => !TERMINAL_JOB_STATUSES.includes(r.snapshot.status))
            .map((r) => r.job.id),
        });
      }
      case SUBMIT_TYPES.TRANSFER: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        if (!isNonEmptyString(payload.newOwnerId)) {
          return this.#fail(request, "invalid_job", "newOwnerId must be a non-empty string", { jobId: payload.jobId });
        }
        const expected = payload.expectedOwnerId ?? payload.auth.ownerId;
        const currentOwnerId = record.ownerId;
        if (expected !== currentOwnerId) {
          return this.#fail(request, "owner_conflict", "owner transfer conflict: expected owner no longer owns the job", {
            jobId: payload.jobId,
          });
        }
        if (payload.newOwnerId === currentOwnerId) {
          return this.#fail(request, "invalid_job", "newOwnerId must differ from the current owner", { jobId: payload.jobId });
        }
        // Re-key the dedupe scope under the new owner; a collision with a
        // different record conflicts the transfer. The collision boundary
        // is the target owner + job id only (as in the durable
        // dispatcher): the target's existing job may sit under the
        // target's own grant, so a scope keyed by this job's old grant
        // would miss it.
        const oldScope = dedupeScope(record.job, currentOwnerId, record.grantId);
        const newScope = dedupeScope(record.job, payload.newOwnerId, record.grantId);
        const collision = [...this.#records.values()].find((other) =>
          other !== record &&
          other.ownerId === payload.newOwnerId &&
          other.job.id === record.job.id);
        if (collision) {
          return this.#fail(request, "owner_conflict", "new owner already holds a job with this id", {
            jobId: payload.jobId,
          });
        }
        const previousOwnerId = currentOwnerId;
        record.ownerId = payload.newOwnerId;
        if (oldScope) this.#byDedupeKey.delete(oldScope);
        if (newScope) this.#byDedupeKey.set(newScope, record);
        if (payload.wakeTarget !== undefined) record.wakeTarget = clone(payload.wakeTarget);
        return ok({
          jobId: record.job.id,
          status: this.#withSnapshot(record),
          previousOwnerId,
          newOwnerId: payload.newOwnerId,
          wakeTarget: clone(record.wakeTarget),
          retargeted: 0,
        });
      }
      case SUBMIT_TYPES.RETARGET_CALLBACK: {
        const record = recordFor(payload.jobId);
        if (!record) return notFound(payload.jobId);
        const authError = this.#authError(payload.auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: payload.jobId });
        if (payload.wakeTarget === undefined) {
          return this.#fail(request, "invalid_job", "wakeTarget is required", { jobId: payload.jobId });
        }
        record.wakeTarget = clone(payload.wakeTarget);
        return ok({
          jobId: record.job.id,
          status: this.#withSnapshot(record),
          wakeTarget: clone(record.wakeTarget),
          retargeted: 0,
        });
      }
      case SUBMIT_TYPES.STAGE_INPUT_FILE: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        const { sha256, sizeBytes, offset, dataBase64 } = payload;
        const bad = (code, message) => this.#fail(request, code, message, {});
        if (typeof sha256 !== "string" || !/^[0-9a-f]{64}$/.test(sha256)) return bad("invalid_job", "sha256 must be 64 lower-case hex characters");
        if (!Number.isInteger(sizeBytes) || sizeBytes < 1) return bad("invalid_job", "sizeBytes must be a positive integer");
        if (!Number.isInteger(offset) || offset < 0) return bad("invalid_job", "offset must be a non-negative integer");
        if (typeof dataBase64 !== "string") return bad("invalid_job", "dataBase64 must be a string");
        const bytes = Buffer.from(dataBase64, "base64");
        if (bytes.length > 4194304) return bad("invalid_job", "input file piece exceeds the 4194304-byte per-call limit");
        const key = `${payload.auth.ownerId}\0${sha256}`;
        let staged = this.#inputFiles.get(key);
        if (staged?.complete) {
          if (staged.sizeBytes !== sizeBytes) return bad("invalid_job", `input file ${sha256} is already staged with sizeBytes ${staged.sizeBytes}`);
          return ok({ sha256, sizeBytes, heldBytes: sizeBytes, offset: sizeBytes, complete: true, eof: true, deduplicated: true });
        }
        if (!staged) {
          if (offset !== 0) return bad("input_file_offset_mismatch", `input_file_offset_mismatch: expected offset 0 for input file ${sha256}, got ${offset}`);
          staged = { sizeBytes, bytes: Buffer.alloc(0), complete: false, lastOffset: null, lastLength: null, lastSha256: null };
          this.#inputFiles.set(key, staged);
        }
        if (staged.sizeBytes !== sizeBytes) return bad("invalid_job", `input file ${sha256} is being staged with sizeBytes ${staged.sizeBytes}`);
        const pieceSha = createHash("sha256").update(bytes).digest("hex");
        if (offset === staged.bytes.length) {
          if (bytes.length === 0 || staged.bytes.length + bytes.length > sizeBytes) return bad("invalid_job", "input file piece exceeds the declared sizeBytes");
          staged.bytes = Buffer.concat([staged.bytes, bytes]);
          staged.lastOffset = offset;
          staged.lastLength = bytes.length;
          staged.lastSha256 = pieceSha;
        } else if (offset === staged.lastOffset && bytes.length === staged.lastLength && pieceSha === staged.lastSha256) {
          return ok({ sha256, sizeBytes, heldBytes: staged.bytes.length, offset: staged.bytes.length, complete: false, eof: false, deduplicated: true });
        } else {
          return bad("input_file_offset_mismatch", `input_file_offset_mismatch: expected offset ${staged.bytes.length} for input file ${sha256}, got ${offset}`);
        }
        if (staged.bytes.length === sizeBytes) {
          const actual = createHash("sha256").update(staged.bytes).digest("hex");
          if (actual !== sha256) {
            this.#inputFiles.delete(key);
            return bad("input_file_integrity_mismatch", `input_file_integrity_mismatch: staged bytes for input file ${sha256} do not match the declared sha256; the file was discarded`);
          }
          staged.complete = true;
          return ok({ sha256, sizeBytes, heldBytes: sizeBytes, offset: sizeBytes, complete: true, eof: true, deduplicated: false });
        }
        return ok({ sha256, sizeBytes, heldBytes: staged.bytes.length, offset: staged.bytes.length, complete: false, eof: false, deduplicated: false });
      }
      case SUBMIT_TYPES.FLEET_SNAPSHOT: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        return ok({ snapshot: this.fleetSnapshot() });
      }
      case SUBMIT_TYPES.FLEET_HEALTH: {
        const authError = this.#authError(payload.auth);
        if (authError) return this.#fail(request, authError.code, authError.message, {});
        return ok(this.readFleetHealthEvents({ cursor: payload.cursor, afterSeq: payload.afterSeq }));
      }
      case SUBMIT_TYPES.COMPLETE_ATTEMPT: {
        const { completion, auth } = payload;
        const record = recordFor(completion?.jobId);
        if (!record) return notFound(completion?.jobId);
        const authError = this.#authError(auth, record.job, record.ownerId);
        if (authError) return this.#fail(request, authError.code, authError.message, { jobId: completion.jobId });
        const check = validateAttemptCompletion(completion);
        if (!check.ok) {
          return this.#fail(request, "invalid_job", `invalid attempt completion: ${check.errors.join("; ")}`, {
            jobId: completion.jobId,
          });
        }
        if (TERMINAL_JOB_STATUSES.includes(record.snapshot.status)) {
          return this.#fail(request, "job_terminal", "job is already terminal", { jobId: completion.jobId });
        }
        const seq = (record.events.at(-1)?.seq ?? 0) + 1;
        const event = {
          contractVersion: CONTRACT_VERSION,
          eventId: `evt-${record.job.id}-${seq}`,
          jobId: record.job.id,
          attemptId: completion.attemptId,
          nodeId: completion.nodeId,
          seq,
          ts: this.#now(),
          fencingToken: completion.fencingToken,
          kind: "terminal",
          payload: {
            status: completion.status,
            reason: completion.reason ?? null,
            exitCode: completion.exitCode ?? null,
            ...(completion.failure ? { failure: completion.failure } : {}),
          },
        };
        this.#appendTerminal(record, event);
        return ok({ jobId: record.job.id, event: clone(event), status: this.#withSnapshot(record) });
      }
      default:
        return this.#fail(request, "unsupported_type", `unsupported message type: ${request.type}`, {});
    }
  }
}

export function createFixtureTransport(options) {
  return new FixtureTransport(options);
}
