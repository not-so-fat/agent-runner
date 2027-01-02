// Durable, fenced job queue with a resumable event stream (loopback dispatcher).
//
// Jobs and sequenced events persist in SQLite (node:sqlite), so a repeat
// submit across a restart yields the one queued job for its owner and job id. This module opens no sockets: the "loopback" dispatcher is an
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
// v2 job contract at the door (and, when a grant is supplied, the job against it).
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
//
// Finished-job retention (NOT-1995): `pruneFinishedJobs` deletes terminal
// jobs that finished longer ago than the retention limit (default 8 days,
// `0` off) with their events and per-job rows in small batches that yield
// to the event loop, skipping jobs with a pending/held callback or an
// outstanding deferred publication — so `dispatcher.db` stays bounded.
//
// Pull-node registration and leases (see also src/leases.js): enrolment is
// single-use — an operator-issued enrolment token is consumed exactly once
// and exchanged for an identity-bound node credential (only its SHA-256
// hash is stored; the raw credential is returned once). Heartbeats report
// OS, labels, free CPU/RAM/slots, load and CLI login/account every
// HEARTBEAT_INTERVAL_MS (15s) and renew the 180s leases of the jobs the
// node reports running. Nodes claim work outbound (`claimNext`); no work
// is pushed to them. `expireStaleNodes` marks a node offline and its
// running jobs `lost` (exactly one terminal record, partial logs kept)
// once 180s pass without a heartbeat, and likewise expires running jobs
// whose lease has lapsed; lost work is never auto-retried or requeued.
// One exception: a claim the holding worker releases because admission
// refused it solely for insufficient measured memory returns to
// `queued` with an awaiting-memory reason (`releaseClaim`) — a wait,
// never a terminal record, so `lost`/`failed` keep meaning real
// failures.
// `drainNode` stops new claims while letting the current fence finish;
// the drain is a separate persistent flag, so it survives the node going
// offline (180s silence) and heartbeating back — it clears only via an
// explicit undrain/reactivation, removal, or re-enrolment. `removeNode`
// revokes the credential so later heartbeat/claim calls fail. Issuing an
// enrolment token requires an authenticated principal at the `handle`
// route (the direct method is a trusted in-process operation that
// validates a supplied principal when one is given).
//
// Remote tailnet Mac pull nodes (`kind: "tailnet-mac"`, see
// private/tailnet.js) are opt-in: they enrol and claim only when the
// dispatcher was constructed with an explicit `tailnet` bind config
// (`{ bind, serverId, allowRemote: true }` — partial config fails
// construction closed, before any socket). Enrolment tokens may bind
// an expected verified Tailscale peer identity, and a `tailnet-mac`
// enrolment must present a peer-bound token (an unbound token is
// refused for remote enrolment; local enrolment retains unbound
// tokens) plus that peer and a configured worker MCP endpoint, both
// stored on the node row. Remote claims enforce explicit opt-in, and
// every claim enforces explicit job label matching for every node kind
// (the eligibility host/remote checks): unlabelled work defaults to
// the dispatcher's host, explicit labels always pin. Every
// later credential call (heartbeat, claim, fenced writes, drain) must
// present the same
// verified peer (`peerId`) as the enrolment — a replay from another
// identity fails `unauthorized` even with the right credential, and
// `removeNode` revokes credential and peer binding together. Local
// VPS nodes keep the legacy credential-only behaviour unchanged.
//
// Fenced-outbox publication (private/outbox.js) is opt-in — pass
// `preTerminalHook`, e.g. `createOutboxPreTerminalHook(outbox)`. The
// portable-node staging receiver is likewise opt-in: pass `outbox`
// (a FencedOutbox on this host) and nodes on hosts without this
// filesystem upload artifact bytes through `stageOutboxArtifact`
// under their claim fence + node credential, staged here on the VPS
// (leader and destination derived from the job row, never from node
// input); supplying `outbox` without explicit hooks wires the gated
// publication hook/recoverer (jobs declaring `outboxReturn` only).
// A completed completion for an `outboxReturn` job fails
// `outbox_unavailable` when no outbox is configured, so success is
// never reported without delivery. The
// hook runs inside worker `complete()` after the fence/credential
// check and before the terminal transaction commits (and therefore
// before the callback outbox row is enqueued): a hook that publishes
// the job's staged result bundle makes the published files visible
// strictly before any success callback can be dispatched, and a hook
// rejection withholds the terminal record entirely (no terminal
// event, no callback row; the job stays running under its lease).
// Publication is deferred, not direct: the hook prepares its bundle
// and registers a commit/abort pair (`ctx.deferPublication`, or a
// returned `{ commit, abort }` handle), and the dispatcher runs the
// commit only after the terminal transaction has committed under the
// same owner and fence snapshotted before the hook ran — the
// transaction re-checks both, so an owner transfer, cancel, lease
// loss or lease expiry landing while an async hook runs fails the
// compare-and-swap (`owner_conflict`/`stale_fence`), the registered
// abort deletes the prepared bundle, and nothing externally visible
// survives a failed or owner-changed commit. When publications are
// registered the commit's callback row starts `held` (never
// dispatchable) with their descriptors persisted in the same
// transaction; only a successful commit run activates it to `pending`.
// A deferred-commit failure therefore surfaces from `complete()` with
// the job terminal but no dispatchable callback — never a success
// callback ahead of a missing bundle. The failed commits are retained
// in-process and retried by the next recovery (`recoverHeldCallbacks`,
// also run at the head of every dispatch) once the destination is
// repaired; a crash between the filesystem publication and activation
// is recovered from the durable descriptors by the configured
// `recoverDeferredPublication` recoverer.
// Owner cancel and the lease-expiry `lost` sweep do not run the hook —
// they are not worker successes, and their staged partials stay
// inspectable in the outbox.
//
// Eligibility (src/eligibility.js) is the one rule for submit, claim and
// the sweep-maintained queued reason: `eligibility(job, node)` checks,
// in order, node compatibility
// (capability report + runnerVersion), host placement, remote opt-in,
// runtime sign-in state, the Ember Meta key, resume affinity, node
// online/draining state, and memory headroom. A submit every enrolled
// node answers `never` is rejected `unschedulable` with per-node reasons
// and stores nothing; a queued job no node can run yet shows
// `waiting: <not_now reasons>`, one every node answers `never` for shows
// `blocked: <never reasons>` (the stored reason the periodic sweep
// refreshes; pure `status`/`list` reads never compute verdicts) and ends
// `failed: unschedulable` after BLOCKED_EXPIRY_MS blocked. The former
// Placement engine and its separate placed claim path are gone.

import { createRequire } from "node:module";
import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { appendFileSync, chmodSync, closeSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, readSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";

import {
  CONTRACT_VERSION,
  DEFAULT_NODE_KIND,
  NODE_KINDS,
  TAILNET_NODE_KIND,
  TERMINAL_JOB_STATUSES,
  PROTOCOL_VERSION,
  createArtifactEvent,
  createClaim,
  createCursor,
  createLeaseFence,
  createLogEvent,
  createStatusEvent,
  createTerminalEvent,
  encodeCursor,
  parseCursor,
  validateGrant,
  validateNodeEnrol,
  INPUT_FILE_CHUNK_BYTES,
  INPUT_FILE_MAX_BYTES,
  INPUT_FILE_TTL_MS,
  OUTBOX_ARTIFACT_CHUNK_BYTES,
} from "./protocol.js";
import { computeCallbackBackoffMs, invokeCallbackHook } from "./callback.js";
import { resolveTailnetConfig } from "./private-features.js";
import {
  buildFleetSnapshot as projectFleetSnapshot,
  createFleetCursor,
  encodeFleetCursor,
  fleetIncidentConditions,
  fleetIncidentKey,
  parseFleetCursor,
} from "./fleet.js";
import {
  DEFAULT_NODE_PROFILE,
  normalizeNodeProfile,
  sanitizeNodeProfileReport,
} from "./node-profile.js";
import { USAGE_LIMIT_DEFAULT_BACKOFF_MS, USAGE_LIMIT_FAILURE_CODE, normalizeFailure, normalizeFailureResultLink, parseUsageLimitReset } from "./failure.js";
import {
  sanitizeRuntimeCapabilities,
  activeCappedUntil,
  clientCapApplies,
} from "./adapters.js";
import {
  resolveHeadroomConfig,
  validateHeadroomSample,
  projectHeadroomSample,
  compareHeadroomRank,
  headroomRankKeys,
} from "./headroom.js";
import {
  BLOCKED_EXPIRY_MS,
  MIN_RUNNER_VERSION,
  DISPATCHER_DEFAULT_HOST,
  eligibility,
  eligibilityAcrossNodes,
  nodeCompatibility,
  pinnedNodeIdOf,
  runtimeOfJob,
} from "./eligibility.js";

export { eligibility, eligibilityAcrossNodes, nodeCompatibility, pinnedNodeIdOf, runtimeOfJob };
import {
  RESULT_KIND,
  TRANSCRIPT_KIND,
  DeckKeyStore,
  assertOutboxLeaderSegment,
  createOutboxPreTerminalHook,
  createOutboxPublicationRecoverer,
  sha256Hex,
} from "./private-features.js";
import { prepareJobSubmission } from "./contract.js";
import { DECK_UUID_PATTERN } from "./grants.js";
import { RepositoryCredentialStore } from "./repository-credentials.js";
import {
  WORKER_DECK_SCHEMA,
  WorkerDeckStore,
  normalizeDeckId,
  readWorkerDeckPolicy,
  scopedWorkerDecks,
  workerDeckMigrationComplete,
  workerDeckPolicyVerdict,
} from "./worker-decks.js";
import { grantDeckIds } from "./protocol.js";

/** Refusal code when Runner holds no standing Deck key for a job's deck. */
export const DECK_KEY_MISSING_CODE = "deck_key_missing";

/** The one `deck_key_missing` message: names the deck UUID and the fix. */
export function deckKeyMissingMessage(deckId) {
  return `Runner holds no Deck key for deck ${deckId}; run box setup or: agent-runner deck-key set --deck ${deckId}`;
}

/** Pull-node heartbeat cadence in milliseconds (15s). */
export const HEARTBEAT_INTERVAL_MS = 15_000;
/** Silence after which a node is offline and its jobs are lost (180s). */
export const STALE_AFTER_MS = 180_000;
/** Default fenced lease duration in milliseconds (180s). */
export const LEASE_MS = 180_000;
/**
 * Default finished-job retention in days (NOT-1995): the dispatcher
 * daemon deletes terminal jobs that finished longer ago than this
 * (8 days — a weekly client usage cap plus a day to pick the work up),
 * with their events and per-job rows, so `dispatcher.db` stays bounded.
 * `0` turns deletion off.
 */
export const DEFAULT_RETENTION_DAYS = 8;
/** Jobs deleted per retention batch; batches yield to the event loop. */
export const RETENTION_BATCH_SIZE = 100;
const RETENTION_DAY_MS = 86_400_000;
/** Default single-use enrolment token lifetime in milliseconds (10m). */
export const ENROLMENT_TOKEN_TTL_MS = 600_000;
/**
 * How long a node whose immediately preceding linked attempt ended in
 * an infrastructure failure (NOT-1318) yields to every other eligible
 * node (30s), then may claim again. This window bounds only that
 * retry-safety yield: the headroom placement ordering in
 * `#claimNextTx` always applies, at any queue age — there is no
 * elapsed-time bypass for load ranking (NOT-1728 removed it).
 */
export const CLAIM_YIELD_WINDOW_MS = 30_000;

/**
 * Terminal `lost` reasons that count as an infrastructure failure of the
 * holding node (NOT-1318): the exact reason strings the removal and
 * sweep producers in this module commit. Any other `lost` reason (a
 * caller-supplied sweep reason) does not steer ranking.
 */
const INFRA_LOST_REASONS = new Set([
  "node removed",
  "node heartbeat expired",
  "lease expired",
]);

/**
 * Adapter signals that count as a confirmed crash/OOM of the holding
 * node (NOT-1318), matched only under the structured `adapter_exit`
 * failure code the node producers mint: the core-dump crash signals
 * an adapter close reports (`SIGSEGV` and kin), plus `SIGKILL` — the
 * kernel/systemd OOM kill shape. A canceled run's SIGTERM/SIGKILL
 * escalation ends `canceled`, never `failed`/`adapter_exit`, so it
 * cannot reach this set; a bare `SIGTERM` is ambiguous (timeout,
 * manual stop) and never counts, nor does a numeric exit alone.
 */
const INFRA_ADAPTER_SIGNALS = new Set([
  "SIGABRT", "SIGBUS", "SIGFPE", "SIGILL", "SIGKILL", "SIGSEGV", "SIGSYS", "SIGTRAP",
]);

export class JobError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "JobError";
    this.code = code;
  }
}

const TERMINAL = new Set(TERMINAL_JOB_STATUSES);
export { BLOCKED_EXPIRY_MS, MIN_RUNNER_VERSION };
const UNASSIGNED_NODE = "unassigned";

// Bound on one events read (NOT-1843): a seq-0 read on a job with thousands
// of events used to materialise and JSON.parse every event after the cursor
// on every call (~3.4 MB of live objects per read at VPS volume). At
// ~2.6 reads/s that churn ballooned the V8 heap pages the allocator retained
// (RSS 1.2 GB within ~20 minutes of a restart). A read now returns at most
// this many events (and at most EVENT_PAGE_MAX_JSON_BYTES of event_json,
// always at least one event); the returned cursor/afterSeq point at the last
// event returned, so callers page forward exactly as before. The byte
// bound is enforced by the query itself (see #eventsAfter), not by a JS
// check after materialisation: log text is uncapped, so 200 large events
// must never become 200 large JS strings on a single read.
const EVENT_PAGE_SIZE = 200;
const EVENT_PAGE_MAX_JSON_BYTES = 512 * 1024;

function fail(code, message) {
  throw new JobError(code, message);
}

// A deferred-publication descriptor is persisted in the terminal
// transaction so crash recovery can finish (or verify) the publication
// after a restart, when the in-memory commit handle is gone. Only
// JSON-serializable descriptors are durable; anything else degrades to
// null (the callback still activates on in-process commit success, it
// just cannot be recovered across a crash).
function durableDescriptor(descriptor) {
  if (descriptor === null || descriptor === undefined) return null;
  try {
    return JSON.parse(JSON.stringify(descriptor));
  } catch {
    return null;
  }
}

function isPlainLabelObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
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
  grant_id TEXT,
  account_id TEXT,
  client_id TEXT,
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
  caller_deck_id TEXT,
  next_seq INTEGER NOT NULL DEFAULT 1,
  wake_target_json TEXT,
  failure_json TEXT,
  blocked_since INTEGER,
  pinned_wait_since INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (owner_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS callback_outbox (
  delivery_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL UNIQUE,
  run_id TEXT NOT NULL,
  wake_target_json TEXT NOT NULL,
  target_version INTEGER NOT NULL DEFAULT 0,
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
CREATE TABLE IF NOT EXISTS deferred_publications (
  job_id TEXT PRIMARY KEY,
  descriptors_json TEXT NOT NULL,
  created_at INTEGER NOT NULL,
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
  enrolled_at INTEGER NOT NULL,
  heartbeat_at INTEGER,
  credential_hash TEXT,
  draining INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL DEFAULT 'active',
  kind TEXT NOT NULL DEFAULT 'local-vps',
  labels_json TEXT NOT NULL DEFAULT '{}',
  os TEXT,
  free_cpu REAL,
  free_ram_mb REAL,
  free_slots INTEGER,
  load REAL,
  cli_login TEXT,
  cli_account TEXT,
  peer_id TEXT,
  mcp_endpoint TEXT,
  runtime_capabilities_json TEXT,
  runner_version TEXT,
  headroom_json TEXT,
  node_profile_json TEXT
);
CREATE TABLE IF NOT EXISTS enrolment_tokens (
  token_hash TEXT PRIMARY KEY,
  token_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  used_at INTEGER,
  created_at INTEGER NOT NULL,
  peer_id TEXT
);
CREATE TABLE IF NOT EXISTS fleet_health_events (
  seq INTEGER PRIMARY KEY,
  event_id TEXT NOT NULL UNIQUE,
  type TEXT NOT NULL,
  incident_key TEXT NOT NULL,
  node_id TEXT,
  client_id TEXT,
  account_id TEXT,
  reason TEXT NOT NULL,
  ts INTEGER NOT NULL,
  event_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fleet_incidents (
  incident_key TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  node_id TEXT,
  client_id TEXT,
  account_id TEXT,
  since INTEGER NOT NULL,
  seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS fleet_login_state (
  node_id TEXT PRIMARY KEY,
  signed_in INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS admin_audit_events (
  seq INTEGER PRIMARY KEY,
  event_id TEXT NOT NULL UNIQUE,
  ts INTEGER NOT NULL,
  action TEXT NOT NULL,
  node_id TEXT NOT NULL,
  force INTEGER NOT NULL DEFAULT 0,
  outcome TEXT NOT NULL,
  lost_job_count INTEGER NOT NULL DEFAULT 0,
  event_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_owner_status ON jobs (owner_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_status_created ON jobs (status, created_at);
CREATE INDEX IF NOT EXISTS idx_events_job_seq ON events (job_id, seq);
CREATE INDEX IF NOT EXISTS idx_outbox_status_due ON callback_outbox (status, next_attempt_at, created_at);
CREATE TABLE IF NOT EXISTS staged_input_files (
  owner_id TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  held_bytes INTEGER NOT NULL DEFAULT 0,
  complete INTEGER NOT NULL DEFAULT 0,
  staged_at INTEGER NOT NULL,
  last_offset INTEGER,
  last_length INTEGER,
  last_sha256 TEXT,
  PRIMARY KEY (owner_id, sha256)
);
CREATE TABLE IF NOT EXISTS job_input_files (
  job_id TEXT NOT NULL,
  path TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  owner_id TEXT NOT NULL,
  PRIMARY KEY (job_id, path)
);
CREATE INDEX IF NOT EXISTS idx_job_input_files_sha ON job_input_files (sha256);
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
  // Construction time on the injected clock (NOT-1844 restart grace):
  // a lease whose current term began before this instant was live
  // across a previous dispatcher process's downtime, when its node
  // could not renew it. For one stale window after start that
  // downtime does not count against such leases or their nodes (see
  // `#graceLease`); leases whose current term began at or after
  // start — every lease of a fresh dispatcher — are never covered by
  // the restart anchor, so behaviour without a restart is unchanged
  // there.
  #startedAt;
  // NOT-1973 stall grace: the injected-clock time of the previous
  // `expireStaleNodes` sweep, and of the first sweep after a gap
  // longer than one stale window. A running dispatcher that stalls
  // (frozen event loop, stopped process) cannot heartbeat-sweep its
  // nodes during the pause, so its next sweep must not count that
  // pause as node silence: the post-gap sweep anchors one fresh
  // stale window during which no node goes stale and no lease that
  // began before the anchor loses its job (see `#graceLease`).
  // `#lastSweepAt` starts null: before the first sweep there is no
  // observed gap — the restart anchor above already covers the
  // downtime before a new dispatcher's first sweep.
  #lastSweepAt = null;
  #stallGraceAt = null;
  #closed = false;
  #quotaRegistry = null;
  #retentionDays = DEFAULT_RETENTION_DAYS;
  #headroomLimits = null;
  #headroomFreshAfterMs = null;
  // Headroom admission is *required* (a node with no sample waits)
  // when the caller explicitly configured headroom here, when
  // `headroomRequired: true` was passed, or — computed per verdict —
  // when any enrolled peer reports a sample. A bare legacy
  // dispatcher over a fleet with no samples at all keeps the legacy
  // unmeasured pass. Production dispatchers (service/bin) always
  // pass explicit limits, so they always require samples.
  #headroomExplicit = false;
  #headroomRequiredOption = undefined;
  #dispatcherHost = DISPATCHER_DEFAULT_HOST;
  #minRunnerVersion = MIN_RUNNER_VERSION;
  // The one node profile this dispatcher serves (NOT-1835): the
  // standalone `node-profile/1` default unless one is configured.
  // Nodes fetch it at startup and every five minutes and check
  // themselves against it; the served value is configuration, never
  // node input, so it is validated once at construction.
  #nodeProfile = DEFAULT_NODE_PROFILE;
  #preTerminalHook = null;
  #onPlacementEvaluation = null;
  #recoverDeferredPublication = null;
  // Deferred publications whose commit failed after the terminal
  // commit (callback held), retained in-process so the next dispatch
  // recovery retries the exact commits once the destination is
  // repaired — even without a configured recoverer or a durable
  // descriptor. Restart recovery uses the persisted descriptors.
  #heldDeferred = new Map();
  #tailnet = null;
  #outbox = null;
  #outboxDestination = "briefs";
  #deckKeyStore = null;
  #repositoryCredentialStore = null;
  #workerDecks = null;
  #log = null;
  #inputFilesDir = null;
  #inputFilesDirIsTemp = false;
  #inputCleanupJobs = new Set();

  constructor({
    path = ":memory:",
    now = Date.now,
    idGenerator,
    leaseMs = LEASE_MS,
    callbackHook = null,
    callbackSpawn,
    callbackBaseMs = 1_000,
    callbackMaxMs = 30_000,
    callbackTimeoutMs = 0,
    preTerminalHook = null,
    onPlacementEvaluation = null,
    recoverDeferredPublication = null,
    dispatcherHost = DISPATCHER_DEFAULT_HOST,
    minRunnerVersion = MIN_RUNNER_VERSION,
    nodeProfile = null,
    quotaRegistry = null,
    headroomLimits = null,
    headroomProfile = undefined,
    headroomFreshAfterMs = undefined,
    headroomRequired = undefined,
    retentionDays = DEFAULT_RETENTION_DAYS,
    tailnet = null,
    outbox = null,
    outboxDestination = "briefs",
    deckKeyStore = null,
    repositoryCredentialStore = null,
    log = null,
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
    if (!Number.isFinite(retentionDays) || retentionDays < 0) {
      throw new TypeError("retentionDays must be a finite number >= 0 (0 disables finished-job deletion)");
    }
    this.#retentionDays = retentionDays;
    if (preTerminalHook !== null && typeof preTerminalHook !== "function") {
      throw new TypeError("preTerminalHook must be a function or null (disabled)");
    }
    if (onPlacementEvaluation !== null && typeof onPlacementEvaluation !== "function") {
      throw new TypeError("onPlacementEvaluation must be a function or null (disabled)");
    }
    if (recoverDeferredPublication !== null && typeof recoverDeferredPublication !== "function") {
      throw new TypeError("recoverDeferredPublication must be a function or null (disabled)");
    }
    // Remote tailnet access is explicit opt-in: a supplied `tailnet`
    // config must resolve fully (bind + serverId + allowRemote) or
    // construction fails here, before the database — let alone any
    // socket — is touched. Absent config simply keeps remote kinds
    // refused; local VPS behaviour is unchanged.
    this.#tailnet = tailnet === null || tailnet === undefined
      ? null
      : resolveTailnetConfig(tailnet);
    this.#now = now;
    this.#startedAt = now();
    this.#idGenerator = idGenerator;
    this.#leaseMs = leaseMs;
    this.#callbackHook = callbackHook;
    this.#callbackSpawn = callbackSpawn;
    this.#callbackBaseMs = callbackBaseMs;
    this.#callbackMaxMs = callbackMaxMs;
    this.#callbackTimeoutMs = callbackTimeoutMs;
    this.#preTerminalHook = preTerminalHook;
    this.#onPlacementEvaluation = onPlacementEvaluation;
    this.#recoverDeferredPublication = recoverDeferredPublication;
    // Portable outbox return (private/outbox.js): passing `outbox` (a
    // FencedOutbox rooted on this VPS) enables the node staging RPC
    // (`stageOutboxArtifact`): a remote node uploads artifact bytes
    // over the authenticated node transport under its claim fence,
    // and the bytes are staged into the VPS outbox here — final
    // destination resolution (`<briefsRoot>/<leaderSegment>/<jobId>/`,
    // leader segment derived from the job-row owner, e.g.
    // `leader:personal` -> `personal`) never leaves the VPS.
    // Supplying `outbox` without explicit hooks wires the standard
    // gated publication hook/recoverer: they act only for jobs that
    // declare `outboxReturn`, so ordinary jobs keep the legacy
    // completion path even on an outbox-enabled dispatcher. A
    // caller-supplied hook/recoverer is used as-is.
    if (outbox !== null && outbox !== undefined) {
      if (
        typeof outbox.stage !== "function" ||
        typeof outbox.publish !== "function" ||
        typeof outbox.root !== "string" ||
        outbox.root.length === 0
      ) {
        throw new TypeError("outbox must be a FencedOutbox (stage/publish with a root)");
      }
      if (typeof outboxDestination !== "string" || outboxDestination.length === 0) {
        throw new TypeError("outboxDestination must be a non-empty string");
      }
      this.#outbox = outbox;
      this.#outboxDestination = outboxDestination;
      if (this.#preTerminalHook === null) {
        const innerHook = createOutboxPreTerminalHook(outbox);
        this.#preTerminalHook = async (ctx) => (ctx?.job?.outboxReturn ? innerHook(ctx) : null);
      }
      if (this.#recoverDeferredPublication === null) {
        this.#recoverDeferredPublication = createOutboxPublicationRecoverer(outbox);
      }
    }
    this.#db = new (loadDatabaseSync())(path);
    // Input files (NOT-1456): staged bytes live in `input-files/` beside
    // the dispatcher database (mode 0700, no new setting). An in-memory
    // database has no beside-the-database home, so its files live in a
    // private temp directory removed on close.
    if (path === ":memory:") {
      this.#inputFilesDir = mkdtempSync(join(tmpdir(), "agent-runner-input-files-"));
      this.#inputFilesDirIsTemp = true;
    } else {
      this.#inputFilesDir = join(dirname(resolve(path)), "input-files");
    }
    mkdirSync(this.#inputFilesDir, { recursive: true, mode: 0o700 });
    try { chmodSync(this.#inputFilesDir, 0o700); } catch { /* best effort */ }
    mkdirSync(join(this.#inputFilesDir, ".staging"), { recursive: true, mode: 0o700 });
    this.#db.exec("PRAGMA journal_mode = WAL");
    this.#db.exec("PRAGMA busy_timeout = 5000");
    this.#db.exec("PRAGMA foreign_keys = ON");
    this.#db.exec(SCHEMA);
    this.#db.exec(WORKER_DECK_SCHEMA);
    // Shared worker-deck approvals (NOT-1485) live in this dispatcher's
    // own database so admission/claim policy checks run inside the same
    // transactions as the job writes. The CLI opens its own store on the
    // same file; both connections share these tables.
    this.#workerDecks = new WorkerDeckStore({ db: this.#db, now });
    this.#ensureLeaseColumns();
    this.#ensureCallbackArtifacts();
    this.#ensureJobBindingColumns();
    this.#ensureNodeColumns();
    // One standing Deck key per deck UUID (private/standing-keys.js), read at
    // submit after the grant/deck authorization passes: a submit whose
    // deck has no stored key is refused `deck_key_missing` and stores
    // nothing. By default the store is the `deck_keys` table in this
    // dispatcher's own database — the same database `agent-runner
    // deck-key set --db <file>` writes — so a dispatcher that starts
    // with an empty key store refuses every submit until its keys are
    // set. There is no default key and no switch that turns the refusal
    // off; a caller may supply its own store (same `get({ deckId })`
    // shape), which is then the store consulted. The claim path reads
    // the same store fresh on every claim (see #deckKeyFor), so a
    // `deck-key set` replacement applies to the next claimed job with
    // no restart.
    if (deckKeyStore !== null && deckKeyStore !== undefined) {
      if (typeof deckKeyStore.get !== "function") {
        throw new TypeError("deckKeyStore must provide get({ deckId }) (see DeckKeyStore)");
      }
      this.#deckKeyStore = deckKeyStore;
    } else {
      this.#deckKeyStore = new DeckKeyStore({ db: this.#db, now });
    }
    // Operator-supplied repository credentials (NOT-1936), stored
    // separately from job data in this dispatcher's own database (the
    // `repository_credentials` table, see repository-credentials.js).
    // By default the store is that table — the same database
    // `agent-runner repository-credential set --db <file>` writes — so
    // a `repository-credential set` replacement applies to the next
    // claim with no restart. A caller may supply its own store (same
    // `resolveForRepository(repository)` shape), which is then the
    // store consulted at claim. Unlike Deck keys, absence is not a
    // submit refusal: a job whose repository matches nothing simply
    // claims without a repository credential and the node keeps its
    // own login.
    if (repositoryCredentialStore !== null && repositoryCredentialStore !== undefined) {
      if (typeof repositoryCredentialStore.resolveForRepository !== "function") {
        throw new TypeError("repositoryCredentialStore must provide resolveForRepository(repository) (see RepositoryCredentialStore)");
      }
      this.#repositoryCredentialStore = repositoryCredentialStore;
    } else {
      this.#repositoryCredentialStore = new RepositoryCredentialStore({ db: this.#db, now });
    }

    // Centralized live quota (src/quota.js) is optional: when supplied
    // it feeds the fleet snapshot's per-account status. Eligibility
    // does not gate on quota (see src/eligibility.js).
    if (quotaRegistry !== null && quotaRegistry !== undefined) {
      if (typeof quotaRegistry.accountProvider !== "function" || typeof quotaRegistry.diagnostics !== "function") {
        throw new TypeError("quotaRegistry must provide accountProvider()/diagnostics() (see AccountQuotaRegistry)");
      }
      this.#quotaRegistry = quotaRegistry;
    }
    // Dispatcher-default headroom admission limits (NOT-1728): a node
    // sample may carry its own per-node limits; samples without them
    // are judged against these. Invalid config fails construction.
    const headroomConfig = resolveHeadroomConfig({
      profile: headroomProfile,
      ...(headroomLimits !== null && headroomLimits !== undefined ? { limits: headroomLimits } : {}),
      ...(headroomFreshAfterMs !== undefined ? { freshAfterMs: headroomFreshAfterMs } : {}),
    });
    this.#headroomLimits = headroomConfig.limits;
    this.#headroomFreshAfterMs = headroomConfig.freshAfterMs;
    if (headroomRequired !== undefined && typeof headroomRequired !== "boolean") {
      throw new TypeError("headroomRequired must be a boolean when present");
    }
    this.#headroomRequiredOption = headroomRequired;
    this.#headroomExplicit = (headroomLimits !== null && headroomLimits !== undefined)
      || headroomProfile !== undefined
      || headroomFreshAfterMs !== undefined
      || headroomRequired === true;
    if (typeof dispatcherHost !== "string" || dispatcherHost.length === 0) {
      throw new TypeError("dispatcherHost must be a non-empty string");
    }
    this.#dispatcherHost = dispatcherHost;
    this.#nodeProfile = nodeProfile === null || nodeProfile === undefined
      ? DEFAULT_NODE_PROFILE
      : normalizeNodeProfile(nodeProfile);
    this.#minRunnerVersion = minRunnerVersion;
    if (log !== null && log !== undefined && typeof log !== "function") {
      throw new TypeError("log must be a function or null (disabled)");
    }
    this.#log = typeof log === "function" ? log : null;
  }

  /** The dispatcher host new work defaults to (the only default host). */
  get dispatcherHost() { return this.#dispatcherHost; }

  /** Minimum runnerVersion accepted for runtime work. */
  get minRunnerVersion() { return this.#minRunnerVersion; }

  /** The centralized quota registry feeding the fleet snapshot, or null. */
  get quotaRegistry() { return this.#quotaRegistry; }

  /** Finished-job retention in days (`0` disables deletion). */
  get retentionDays() { return this.#retentionDays; }

  /** Dispatcher-default headroom limits for samples without their own. */
  get headroomLimits() { return this.#headroomLimits; }

  /** Headroom sample freshness window in ms. */
  get headroomFreshAfterMs() { return this.#headroomFreshAfterMs; }

  /** The configured pre-terminal hook, or null when none is configured. */
  get preTerminalHook() { return this.#preTerminalHook; }

  /** The configured deferred-publication recoverer, or null when none. */
  get recoverDeferredPublication() { return this.#recoverDeferredPublication; }

  /** The configured VPS fenced outbox (portable staging receiver), or null. */
  get outbox() { return this.#outbox; }

  /** The shared worker-deck policy store on this dispatcher's database. */
  get workerDecks() { return this.#workerDecks; }

  /** Resolved tailnet listener config, or null when remote access is off. */
  get tailnet() { return this.#tailnet; }

  // True when the store holds a standing Deck key for `deckId`. Presence
  // only — the key itself never leaves the store here, and its validity
  // against Deck is Deck's own pre-launch bind check, not a submit check.
  // This (and setDeckKey below) is the dispatcher's public seam for key
  // presence/writes; the raw store — and its key-returning get() — stays
  // private so key material is not handed to every dispatcher holder.
  hasDeckKey(deckId) {
    const key = this.#deckKeyStore.get({ deckId });
    return key !== null && key !== undefined;
  }

  /** Store `key` as the standing Deck key for `deckId` (see DeckKeyStore.set). */
  setDeckKey({ deckId, key } = {}) {
    if (typeof this.#deckKeyStore.set !== "function") {
      throw new TypeError("the configured deckKeyStore does not support set({ deckId, key })");
    }
    return this.#deckKeyStore.set({ deckId, key });
  }

  /**
   * Store `token` as the operator repository credential for `pattern`
   * (exact `owner/repo` or wildcard `owner/*`; see
   * RepositoryCredentialStore.set). The token is stored separately
   * from job data and reaches a node only on that repository's claim.
   */
  setRepositoryCredential({ pattern, repository, token, credential, canPush } = {}) {
    if (typeof this.#repositoryCredentialStore.set !== "function") {
      throw new TypeError("the configured repositoryCredentialStore does not support set({ pattern, token })");
    }
    return this.#repositoryCredentialStore.set({ pattern, repository, token, credential, canPush });
  }

  /** True when an operator repository credential matches `repository` (exact, then owner wildcard). Presence only; no token leaves here. A failed lookup throws `repository_credential_lookup_failed` (sanitized, owner named) rather than reporting false. */
  hasRepositoryCredential(repository) {
    return this.#repositoryCredentialForRepository(repository) !== null;
  }

  // Refuse (throw) when no standing Deck key is stored for `deckId`.
  // Callers invoke this only after the submit door's grant/deck
  // authorization has passed, so a submitter whose grant does not list
  // the deck gets the grant refusal and learns nothing about keys.
  #requireDeckKey(deckId) {
    if (!this.hasDeckKey(deckId)) {
      fail(DECK_KEY_MISSING_CODE, deckKeyMissingMessage(deckId));
    }
  }

  // Shared worker-deck policy context for a submission (NOT-1485). The
  // caller is derived from the grant registration: a managed grant's
  // bound `callerDeckId` first; otherwise, for a leader grant, the
  // grant's first provisioned deck when a policy row exists for it (or
  // migration has completed, in which case a missing row fails closed).
  // Standalone grants and pre-activation legacy grants (no row, no
  // migration, no binding) are not policy-enforced and keep the legacy
  // grant-membership behaviour exactly.
  #workerDeckContext(grant, ownerId) {
    const bound = normalizeDeckId(grant?.callerDeckId);
    if (bound) return { callerId: bound, bound: true, enforced: true };
    const isLeader = grant?.subject?.kind === "leader"
      || (typeof ownerId === "string" && ownerId.startsWith("leader:"));
    const derived = grantDeckIds(grant).length > 0 ? normalizeDeckId(grantDeckIds(grant)[0]) : null;
    if (!isLeader || !derived) return { callerId: null, bound: false, enforced: false };
    if (readWorkerDeckPolicy(this.#db, derived) || workerDeckMigrationComplete(this.#db)) {
      return { callerId: derived, bound: false, enforced: true };
    }
    return { callerId: derived, bound: false, enforced: false };
  }

  // Throwing current-policy check for a caller/target pair. Call inside
  // the admission transaction so the verdict and the job write commit
  // (or roll back) together: a removal committed by the admin CLI is
  // visible to the very next admission even with a stale grant.
  #requireWorkerDeckApproved(callerId, targetDeckId) {
    const verdict = workerDeckPolicyVerdict(this.#db, callerId, targetDeckId);
    if (!verdict.ok) fail(verdict.code, verdict.message);
    return verdict;
  }

  /**
   * Authenticated scoped read of the caller-first worker-deck array for
   * the presenting grant (NOT-1485): the caller is derived from the
   * grant registration, and only the intersection of the caller's
   * current policy and the grant's provisioned decks is returned, in
   * policy order. Workers approved for the caller but not provisioned
   * on this grant are excluded. A bound caller (or any leader caller
   * after migration) with no policy row fails
   * `worker_deck_policy_missing`.
   */
  async listWorkerDecks({ principal, grant } = {}) {
    const ownerId = requirePrincipal(principal);
    const effectiveGrant = grant ?? principal?.grant;
    if (!effectiveGrant || typeof effectiveGrant !== "object") {
      fail("unauthenticated", "an authenticated leader grant is required to list worker decks");
    }
    try {
      return scopedWorkerDecks(this.#db, effectiveGrant);
    } catch (error) {
      if (error && typeof error.code === "string") fail(error.code, error.message);
      throw error;
    }
  }

  /**
   * The standing Deck key stored for `deckId`, read fresh on every
   * claim (so `deck-key set` replacements apply to the next job), or
   * null when none is stored. Reads go through DeckKeyStore, which
   * normalizes deck UUIDs to lowercase. A non-UUID deck id simply has
   * no stored key. A lookup failure also yields null — the claim
   * carries no key and the node falls back — but leaves one sanitized
   * log line (error code only; never the deck id, key or error message,
   * which an injected store could have polluted).
   */
  #deckKeyFor(deckId) {
    if (typeof deckId !== "string" || !DECK_UUID_PATTERN.test(deckId)) return null;
    try {
      const key = this.#deckKeyStore.get({ deckId });
      return typeof key === "string" && key.length > 0 ? key : null;
    } catch (error) {
      const code = typeof error?.code === "string" && /^[a-z_]+$/.test(error.code) ? error.code : "error";
      try {
        this.#log?.(`agent-runner dispatcher: deck key lookup failed (${code}); claim carries no key`);
      } catch { /* logging must never fail a claim */ }
      return null;
    }
  }

  // The operator repository credential matching `repository`, read
  // fresh on every claim (so a `repository-credential set`
  // replacement applies to the next job), or null when nothing
  // matches (the node then keeps its own login). Only the one match
  // is ever returned. A lookup failure is NOT "no match": it throws
  // a sanitized `repository_credential_lookup_failed` naming only
  // the repository owner and the store error's code (never its
  // message, which an injected store could have polluted with a
  // token), so the claim fails loudly inside its transaction —
  // rolled back, no attempt burned, no repository credential
  // omitted — instead of silently sending the node to its own
  // login as if the operator had matched nothing.
  #repositoryCredentialForRepository(repository) {
    if (typeof repository !== "string" || repository.length === 0) return null;
    try {
      const match = this.#repositoryCredentialStore.resolveForRepository(repository);
      if (!match || typeof match !== "object") return null;
      const token = match.token;
      return {
        pattern: typeof match.pattern === "string" && match.pattern.length > 0 ? match.pattern : null,
        token: typeof token === "string" && token.length > 0 ? token : null,
        // A present match with no usable token still rides the claim
        // as a refusal marker (token: null): the node must fail once
        // naming the owner, never fall back to its login. The
        // default store never produces one (it stores only usable
        // tokens); an injected store may.
        ...(typeof token === "string" && token.length > 0 ? {} : { refused: true }),
        ...(match.canPush === false ? { canPush: false } : {}),
      };
    } catch (error) {
      const code = typeof error?.code === "string" && /^[a-z_]+$/.test(error.code) ? error.code : "error";
      try {
        this.#log?.(`agent-runner dispatcher: repository credential lookup failed (${code}); failing the claim`);
      } catch { /* logging must never mask the claim failure */ }
      const rawOwner = typeof repository === "string" ? repository.split("/")[0].trim().toLowerCase() : "";
      const owner = /^[a-z0-9_.-]+$/.test(rawOwner) ? rawOwner : "unknown";
      fail(
        "repository_credential_lookup_failed",
        `repository credential lookup for owner ${owner} failed (${code}); refusing to fall back to the node login`,
      );
    }
  }

  #repositoryCredentialFor(job) {
    return this.#repositoryCredentialForRepository(job?.workspace?.repository);
  }

  #inputFinalPath(sha256) {
    return join(this.#inputFilesDir, sha256);
  }

  #inputStagingPath(ownerId, sha256) {
    const ownerHash = createHash("sha256").update(String(ownerId)).digest("hex");
    return join(this.#inputFilesDir, ".staging", `${ownerHash}-${sha256}.part`);
  }

  // Delete staged-but-unbound input files once 24h have passed since
  // staging (virtual clock). A file bound to a live job is kept; its
  // deletion rides the job's terminal transition. Runs from the
  // periodic service sweep and the heads of the operations that
  // observe staging state — never from `status`/`list` reads.
  #sweepStaleInputFiles() {
    try {
      const at = this.#now();
      const stale = this.#db.prepare(
        "SELECT * FROM staged_input_files WHERE staged_at <= ?",
      ).all(at - INPUT_FILE_TTL_MS);
      for (const row of stale) {
        const bound = this.#db.prepare(
          "SELECT job_id FROM job_input_files WHERE sha256 = ? LIMIT 1",
        ).get(row.sha256);
        if (bound) continue;
        this.#db.prepare(
          "DELETE FROM staged_input_files WHERE owner_id = ? AND sha256 = ?",
        ).run(row.owner_id, row.sha256);
        try { rmSync(this.#inputStagingPath(row.owner_id, row.sha256), { force: true }); } catch { /* best effort */ }
        if (row.complete === 1) {
          const remainingComplete = this.#db.prepare(
            "SELECT owner_id FROM staged_input_files WHERE sha256 = ? AND complete = 1 LIMIT 1",
          ).get(row.sha256);
          const remainingBound = this.#db.prepare(
            "SELECT job_id FROM job_input_files WHERE sha256 = ? LIMIT 1",
          ).get(row.sha256);
          if (!remainingComplete && !remainingBound) {
            try { rmSync(this.#inputFinalPath(row.sha256), { force: true }); } catch { /* best effort */ }
          }
        }
      }
    } catch { /* a failed sweep never masks the caller's operation */ }
  }

  // A job reached a terminal status: drop its input-file bindings and,
  // when no other live job still references the same bytes, the staged
  // rows and the files themselves. Runs after the terminal transaction
  // commits (jobs queued by #commitTerminal/#markJobLostTx).
  #deleteInputFilesForJob(jobId) {
    const refs = this.#db.prepare(
      "SELECT sha256 FROM job_input_files WHERE job_id = ?",
    ).all(jobId);
    if (refs.length === 0) return;
    const shas = [...new Set(refs.map((r) => r.sha256))];
    this.#tx(() => {
      this.#db.prepare("DELETE FROM job_input_files WHERE job_id = ?").run(jobId);
    });
    for (const sha256 of shas) {
      const stillBound = this.#db.prepare(
        "SELECT job_id FROM job_input_files WHERE sha256 = ? LIMIT 1",
      ).get(sha256);
      if (stillBound) continue;
      this.#db.prepare("DELETE FROM staged_input_files WHERE sha256 = ? AND complete = 1").run(sha256);
      try { rmSync(this.#inputFinalPath(sha256), { force: true }); } catch { /* best effort */ }
    }
  }

  #flushInputCleanup() {
    if (this.#inputCleanupJobs.size === 0) return;
    const jobIds = [...this.#inputCleanupJobs];
    this.#inputCleanupJobs.clear();
    for (const jobId of jobIds) {
      try { this.#deleteInputFilesForJob(jobId); } catch { /* best effort; a retry sweep can redo it */ }
      // A terminal job takes no further uploads: drop any unfinished
      // outbox pieces it left behind.
      this.#dropOutboxUploads(jobId);
    }
  }

  #dropOutboxUploads(jobId) {
    if (!this.#outbox?.root) return;
    if (typeof jobId !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]*$/.test(jobId) || jobId.includes("..") || jobId.includes("/")) return;
    try { rmSync(join(this.#outbox.root, "uploads", jobId), { recursive: true, force: true }); } catch { /* best effort */ }
  }

  #stagedInputFile(ownerId, sha256) {
    return this.#db.prepare(
      "SELECT * FROM staged_input_files WHERE owner_id = ? AND sha256 = ?",
    ).get(ownerId, sha256) ?? null;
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
    if (columns.has("slot_reserved")) this.#db.exec("ALTER TABLE jobs DROP COLUMN slot_reserved");
    // Failed adapter runs persist their structured failure (exit code /
    // signal plus capped, scrubbed stdout/stderr tails) so a later
    // status read can explain the failure. Legacy rows keep null.
    if (!columns.has("failure_json")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN failure_json TEXT");
    }
    if (!columns.has("blocked_since")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN blocked_since INTEGER");
    }
    if (!columns.has("pinned_wait_since")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN pinned_wait_since INTEGER");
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
    const outboxColumns = new Set(
      this.#db.prepare("PRAGMA table_info(callback_outbox)").all().map((row) => row.name),
    );
    if (!outboxColumns.has("target_version")) {
      this.#db.exec("ALTER TABLE callback_outbox ADD COLUMN target_version INTEGER NOT NULL DEFAULT 0");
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

  // Databases whose stored jobs still carry the retired v1 job fields
  // (owner/grant binding, account, submission time, wake handle, mode
  // scopes, resume affinity — all now record columns or v2 fields):
  // backfill the grant/account columns and the wake-target column from
  // the legacy fields, fold the legacy resume affinity into the v2
  // `resumeSessionId`, then strip every retired field from `job_json`
  // so no stored job reintroduces them. Runs after the callback
  // backfill, which still reads the legacy wake handle on old rows.
  #ensureJobBindingColumns() {
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(jobs)").all().map((row) => row.name),
    );
    if (!columns.has("grant_id")) this.#db.exec("ALTER TABLE jobs ADD COLUMN grant_id TEXT");
    if (!columns.has("account_id")) this.#db.exec("ALTER TABLE jobs ADD COLUMN account_id TEXT");
    // The job's client, as a column (NOT-1972): the fleet snapshot pairs
    // every stored job's (client, account) for its account list, and
    // reading that pair out of `job_json` forced a full-history scan and
    // JSON.parse of every job on each heartbeat/sweep. The column is set
    // at submit and backfilled once here for rows stored before it
    // existed; the pair index below lets the snapshot resolve the
    // distinct pairs from the index alone, touching no `job_json`.
    if (!columns.has("client_id")) this.#db.exec("ALTER TABLE jobs ADD COLUMN client_id TEXT");
    // Backfill any row still missing the column (stored before it
    // existed): only null-client rows are touched, so steady-state
    // startups pay nothing once every row carries its client.
    this.#db.exec(
      `UPDATE jobs SET client_id = json_extract(job_json, '$.clientId')
       WHERE client_id IS NULL AND json_valid(job_json)
         AND json_extract(job_json, '$.clientId') IS NOT NULL`,
    );
    this.#db.exec(
      "CREATE INDEX IF NOT EXISTS idx_jobs_client_account ON jobs (client_id, account_id)",
    );
    // The caller deck whose shared worker-deck policy governed admission
    // (NOT-1485); null for legacy/standalone admissions. The claim path
    // rechecks current policy for jobs admitted under a caller.
    if (!columns.has("caller_deck_id")) this.#db.exec("ALTER TABLE jobs ADD COLUMN caller_deck_id TEXT");
    const retired = [
      "idempotencyKey", "owner", "accountId", "profileId", "requiredScopes",
      "constraints", "outbox", "callback", "createdAt", "resumeAffinity", "grantId",
    ];
    const rows = this.#db.prepare("SELECT job_id, job_json, wake_target_json FROM jobs").all();
    const update = this.#db.prepare(
      "UPDATE jobs SET job_json = ?, grant_id = COALESCE(grant_id, ?), account_id = COALESCE(account_id, ?), wake_target_json = COALESCE(wake_target_json, ?) WHERE job_id = ?",
    );
    for (const row of rows) {
      let job;
      try { job = JSON.parse(row.job_json); } catch { continue; }
      if (!job || typeof job !== "object" || Array.isArray(job)) continue;
      const legacyWake = isPlainLabelObject(job.callback) && typeof job.callback.ref === "string" && job.callback.ref.length > 0
        ? job.callback.ref
        : null;
      const legacyResume = typeof job.resumeAffinity === "string" && job.resumeAffinity.length > 0
        ? job.resumeAffinity
        : null;
      const legacyGrant = typeof job.grantId === "string" && job.grantId.length > 0 ? job.grantId : null;
      const legacyAccount = typeof job.accountId === "string" && job.accountId.length > 0 ? job.accountId : null;
      const hasRetired = retired.some((field) => field in job);
      if (!hasRetired && legacyResume === null) continue;
      if (legacyResume !== null && job.resumeSessionId === undefined) job.resumeSessionId = legacyResume;
      for (const field of retired) delete job[field];
      update.run(
        JSON.stringify(job),
        legacyGrant,
        legacyAccount,
        legacyWake === null ? null : JSON.stringify(legacyWake),
        row.job_id,
      );
    }
  }

  // Databases created before pull-node registration lack the node
  // snapshot/credential columns and the enrolment token table; add them
  // in place so reopening an existing file keeps every node row. Legacy
  // rows keep a null credential hash (unbound) and state 'active'.
  #ensureNodeColumns() {
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(nodes)").all().map((row) => row.name),
    );
    // Upgrade legacy databases atomically, including queued jobs that
    // will be claimed without passing through submit again.
    const obsolete = ["total_weight", "available_weight"].filter((key) => columns.has(key));
    if (obsolete.length) {
      this.#tx(() => {
        for (const column of obsolete) this.#db.exec(`ALTER TABLE nodes DROP COLUMN ${column}`);
        this.#db.exec(`UPDATE jobs
          SET job_json = json_remove(job_json, '$.weight', '$.constraints.maxDurationMs')
          WHERE json_valid(job_json) AND (json_type(job_json, '$.weight') IS NOT NULL
            OR json_type(job_json, '$.constraints.maxDurationMs') IS NOT NULL)`);
      });
    }
    const additions = [
      ["credential_hash", "TEXT"],
      ["draining", "INTEGER NOT NULL DEFAULT 0"],
      ["state", "TEXT NOT NULL DEFAULT 'active'"],
      ["kind", "TEXT NOT NULL DEFAULT 'local-vps'"],
      ["labels_json", "TEXT NOT NULL DEFAULT '{}'"],
      ["os", "TEXT"],
      ["free_cpu", "REAL"],
      ["free_ram_mb", "REAL"],
      ["free_slots", "INTEGER"],
      ["load", "REAL"],
      ["cli_login", "TEXT"],
      ["cli_account", "TEXT"],
      ["peer_id", "TEXT"],
      ["mcp_endpoint", "TEXT"],
      ["runtime_capabilities_json", "TEXT"],
      ["runner_version", "TEXT"],
      ["headroom_json", "TEXT"],
      ["node_profile_json", "TEXT"],
    ];
    for (const [name, type] of additions) {
      if (!columns.has(name)) this.#db.exec(`ALTER TABLE nodes ADD COLUMN ${name} ${type}`);
    }
    // Rows predating the draining flag carry the drain only in `state`;
    // backfill the flag so it survives later offline transitions.
    this.#db.exec("UPDATE nodes SET draining = 1 WHERE state = 'draining'");
    this.#db.exec(
      `CREATE TABLE IF NOT EXISTS enrolment_tokens (
         token_hash TEXT PRIMARY KEY,
         token_id TEXT NOT NULL,
         node_id TEXT NOT NULL,
         expires_at INTEGER NOT NULL,
         used_at INTEGER,
         created_at INTEGER NOT NULL,
         peer_id TEXT
       )`,
    );
    const tokenColumns = new Set(
      this.#db.prepare("PRAGMA table_info(enrolment_tokens)").all().map((row) => row.name),
    );
    if (!tokenColumns.has("peer_id")) {
      this.#db.exec("ALTER TABLE enrolment_tokens ADD COLUMN peer_id TEXT");
    }
  }

  // Dispatcher-unavailable grace (NOT-1844 restart, NOT-1973 stall):
  // the latest instant at which this dispatcher resumed observing
  // its fleet after time it could not sweep — its construction, or
  // the first sweep after a gap longer than one stale window. For
  // one stale window after that anchor, dispatcher-unavailable time
  // does not count against nodes or leases: a lease whose current
  // term began before the anchor was live across the unavailability
  // (restart downtime, or a stall during which its node could not
  // renew it through a frozen dispatcher), so the sweep does not
  // mark its job lost — whether its expiry fell during the
  // unavailability or shortly after resumption, before the node's
  // next heartbeat — a heartbeat in the window renews it, and a
  // fenced write in the window is current. At or after
  // `anchor + STALE_AFTER_MS` a lease is treated exactly as before,
  // so a node that stays silent still loses its job at that first
  // sweep. Leases whose current term began at or after the anchor
  // (issued or renewed by this dispatcher while it was observing)
  // are never covered by that anchor.
  #graceAnchorAt() {
    return this.#stallGraceAt != null && this.#stallGraceAt > this.#startedAt
      ? this.#stallGraceAt
      : this.#startedAt;
  }

  #graceLease(expiresAt, at) {
    if (expiresAt == null) return false;
    const anchor = this.#graceAnchorAt();
    return expiresAt - this.#leaseMs < anchor
      && at < anchor + STALE_AFTER_MS;
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    // Wake every parked `wait` before closing the database: each wake
    // clears its (deliberately ref'd) timer, and the wait loop observes
    // `#closed` and settles from its last-read snapshot instead of
    // touching the closed database, so shutdown leaves no timer holding
    // the process alive and logs no closed-database error (NOT-1844).
    // In-flight callback deliveries are guarded the same way: a hook
    // resolving after this point finds `#closed` in `#dispatchDue` /
    // `#recoverHeld` and abandons the attempt (the delivery stays
    // pending for redelivery) instead of entering `#tx` on the closed
    // database. The service close path additionally settles the
    // callback chain (bounded) before calling `close()`, so a callback
    // that resolves during an orderly shutdown still persists its
    // acknowledgement — see `callbacksSettled`.
    for (const jobId of [...this.#waiters.keys()]) this.#notify(jobId);
    this.#db.close();
    if (this.#inputFilesDirIsTemp && this.#inputFilesDir) {
      try { rmSync(this.#inputFilesDir, { recursive: true, force: true }); } catch { /* temp cleanup is best effort */ }
    }
  }

  /** Directory holding staged input-file bytes (`input-files/` beside the database). */
  get inputFilesDir() { return this.#inputFilesDir; }

  #generateId(hint) {
    if (typeof this.#idGenerator === "function") return String(this.#idGenerator(hint));
    return randomUUID();
  }

  #hashSecret(secret) {
    return createHash("sha256").update(String(secret)).digest("hex");
  }

  // Raw enrolment tokens and node credentials: unguessable by default,
  // deterministic under an injected id generator (tests/doubles). Only
  // the SHA-256 hash is ever persisted.
  #generateSecret(prefix) {
    if (typeof this.#idGenerator === "function") return String(this.#idGenerator(prefix));
    return `${prefix}-${randomBytes(24).toString("hex")}`;
  }

  #secretMatches(presented, storedHash) {
    if (typeof presented !== "string" || presented.length === 0 || typeof storedHash !== "string") {
      return false;
    }
    const presentedHash = Buffer.from(this.#hashSecret(presented), "hex");
    const boundHash = Buffer.from(storedHash, "hex");
    return presentedHash.length === boundHash.length && timingSafeEqual(presentedHash, boundHash);
  }

  // Identity-bound credential gate for a node row. A removed node fails
  // here even with its former credential. A bound node requires the exact
  // credential issued for that nodeId; a legacy unbound node (enrolled
  // before credentials existed) only passes with no credential presented.
  // A peer-bound (tailnet) node additionally requires the verified peer
  // identity bound at enrolment: the right credential replayed from any
  // other identity, or with no verified peer at all, fails here.
  #checkNodeCredential(row, credential, peerId) {
    if ((row.state ?? "active") === "removed") {
      fail("unauthorized", `node ${row.node_id} has been removed; its credential no longer authorizes any call`);
    }
    if (row.credential_hash != null) {
      if (!this.#secretMatches(credential, row.credential_hash)) {
        fail("unauthorized", `invalid or missing credential for node ${row.node_id}`);
      }
    } else if (credential !== undefined) {
      fail("unauthorized", `node ${row.node_id} has no credential bound; a presented credential is rejected`);
    }
    if (row.peer_id != null) {
      if (typeof peerId !== "string" || peerId.length === 0) {
        fail("unauthorized", `verified tailnet peer identity is required for node ${row.node_id}`);
      }
      if (peerId !== row.peer_id) {
        fail("unauthorized", `tailnet peer identity mismatch for node ${row.node_id}; the credential is bound to a different verified peer`);
      }
    }
  }

  #nodeRow(nodeId) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    return this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId) ?? null;
  }

  #requireNodeRow(nodeId) {
    const row = this.#nodeRow(nodeId);
    if (!row) fail("not_found", `node not found: ${nodeId}`);
    return row;
  }

  // A drain outlives the derived `state`: the sweep can take a draining
  // node `offline`, and a heartbeat revives it — the persistent flag (or
  // a legacy row carrying the drain only in `state`) keeps it draining
  // until an explicit undrain, removal, or re-enrolment clears it.
  #isDraining(row) {
    return row.draining === 1 || (row.state ?? "active") === "draining";
  }

  #runtimeCapabilitiesOf(row) {
    if (!row?.runtime_capabilities_json) return null;
    try {
      return sanitizeRuntimeCapabilities(JSON.parse(row.runtime_capabilities_json));
    } catch {
      return null;
    }
  }

  #nodeProfileOf(row) {
    if (!row?.node_profile_json) return null;
    try {
      return sanitizeNodeProfileReport(JSON.parse(row.node_profile_json));
    } catch {
      return null;
    }
  }

  #nodeRecord(row) {
    const labels = JSON.parse(row.labels_json ?? "{}");
    return {
      nodeId: row.node_id,
      id: row.node_id,
      runnerVersion: row.runner_version ?? null,
      host: typeof labels?.host === "string" ? labels.host : null,
      capabilities: JSON.parse(row.capabilities_json ?? "[]"),
      labels,
      kind: row.kind ?? DEFAULT_NODE_KIND,
      state: row.state ?? "active",
      draining: this.#isDraining(row),
      available: row.available === 1,
      os: row.os ?? null,
      freeCpu: row.free_cpu ?? null,
      freeRamMb: row.free_ram_mb ?? null,
      freeSlots: row.free_slots ?? null,
      load: row.load ?? null,
      cliLogin: row.cli_login ?? null,
      cliAccount: row.cli_account ?? null,
      enrolledAt: row.enrolled_at,
      heartbeatAt: row.heartbeat_at ?? null,
      lastHeartbeatAt: row.heartbeat_at ?? null,
      credentialBound: row.credential_hash != null,
      peerId: row.peer_id ?? null,
      peerBound: row.peer_id != null,
      mcpEndpoint: row.mcp_endpoint ?? null,
      runtimeCapabilities: this.#runtimeCapabilitiesOf(row),
      nodeProfile: this.#nodeProfileOf(row),
      headroom: (() => {
        try {
          return row.headroom_json ? projectHeadroomSample(JSON.parse(row.headroom_json)) : null;
        } catch {
          return null;
        }
      })(),
    };
  }

  // Optional heartbeat/enrol snapshot fields, validated with the same
  // rules as the protocol contract when present.
  #validateSnapshotFields(fields) {
    const errors = [];
    const bad = (cond, message) => { if (cond) errors.push(message); };
    bad(fields.os !== undefined && !(typeof fields.os === "string" && fields.os.length > 0), "os must be a non-empty string when present");
    if (fields.labels !== undefined) {
      bad(fields.labels === null || typeof fields.labels !== "object" || Array.isArray(fields.labels), "labels must be an object");
      if (fields.labels && typeof fields.labels === "object" && !Array.isArray(fields.labels)) {
        bad(Object.values(fields.labels).some((v) => typeof v !== "string"), "labels values must be strings");
      }
    }
    bad(fields.freeCpu !== undefined && (!Number.isFinite(fields.freeCpu) || fields.freeCpu < 0), "freeCpu must be a non-negative finite number when present");
    bad(fields.freeRamMb !== undefined && (!Number.isFinite(fields.freeRamMb) || fields.freeRamMb < 0), "freeRamMb must be a non-negative finite number when present");
    bad(fields.freeSlots !== undefined && (!Number.isInteger(fields.freeSlots) || fields.freeSlots < 0), "freeSlots must be a non-negative integer when present");
    bad(fields.load !== undefined && (!Number.isFinite(fields.load) || fields.load < 0), "load must be a non-negative finite number when present");
    // A null cliLogin/cliAccount clears the stored login (an expired
    // login reported by heartbeat); any other non-string still fails.
    bad(fields.cliLogin !== undefined && fields.cliLogin !== null && !(typeof fields.cliLogin === "string" && fields.cliLogin.length > 0), "cliLogin must be a non-empty string or null when present");
    bad(fields.cliAccount !== undefined && fields.cliAccount !== null && !(typeof fields.cliAccount === "string" && fields.cliAccount.length > 0), "cliAccount must be a non-empty string or null when present");
    if (fields.kind !== undefined && !NODE_KINDS.includes(fields.kind)) {
      errors.push(`kind must be one of ${NODE_KINDS.join(", ")} (local VPS and tailnet Mac pull nodes are supported)`);
    }
    // The runtime capability view is booleans/provider names only; it is
    // sanitized (allowlisted) before storage, so no credential value a
    // caller smuggles in can be persisted, listed or echoed in an error.
    if (fields.runtimeCapabilities !== undefined && fields.runtimeCapabilities !== null
      && !isPlainLabelObject(fields.runtimeCapabilities)) {
      errors.push("runtimeCapabilities must be an object when present");
    }
    bad(fields.runnerVersion !== undefined && fields.runnerVersion !== null
      && !(typeof fields.runnerVersion === "string" && fields.runnerVersion.length > 0),
    "runnerVersion must be a non-empty string or null when present");
    // Headroom (runner.fleet.headroom.v1): a present sample must be a
    // valid contract sample — an invalid reading is refused here so
    // it can never be stored as implied spare capacity.
    if (fields.headroom !== undefined && fields.headroom !== null) {
      const verdict = validateHeadroomSample(fields.headroom);
      if (!verdict.ok) errors.push(...verdict.errors);
    }
    // Node-profile report (NOT-1835): sanitized to the allowlisted
    // check-report shape before storage; a malformed report is
    // refused rather than stored as implied conformance evidence.
    if (fields.nodeProfile !== undefined && fields.nodeProfile !== null
      && sanitizeNodeProfileReport(fields.nodeProfile) === null) {
      errors.push("nodeProfile must be a node-profile/1 check report when present");
    }
    if (errors.length > 0) fail("validation", errors.join("; "));
  }

  #snapshotColumns(fields) {
    return {
      os: fields.os ?? null,
      labelsJson: fields.labels !== undefined ? JSON.stringify(fields.labels) : undefined,
      freeCpu: fields.freeCpu ?? null,
      freeRamMb: fields.freeRamMb ?? null,
      freeSlots: fields.freeSlots ?? null,
      load: fields.load ?? null,
      cliLogin: fields.cliLogin ?? null,
      cliAccount: fields.cliAccount ?? null,
      kind: fields.kind ?? DEFAULT_NODE_KIND,
    };
  }

  // Remote enrolment gate: a tailnet-mac node may enrol only on a
  // dispatcher with an explicit tailnet bind configured, presenting the
  // verified peer identity that will bind the credential and a
  // configured worker MCP endpoint. Every missing piece fails closed
  // before any token is consumed or row written.
  #requireRemoteEnrolment(kind, peerId, mcpEndpoint) {
    if (kind !== TAILNET_NODE_KIND) return;
    if (!this.#tailnet) {
      fail("node_unavailable", "remote tailnet enrolment requires an explicitly configured tailnet dispatcher bind (allowRemote)");
    }
    if (typeof peerId !== "string" || peerId.length === 0) {
      fail("validation", "tailnet-mac enrolment requires the verified tailnet peer identity (peerId)");
    }
    if (typeof mcpEndpoint !== "string" || mcpEndpoint.length === 0) {
      fail("validation", "tailnet-mac enrolment requires a configured worker MCP endpoint (mcpEndpoint)");
    }
  }

  // Commit the single `lost` terminal record for a running job row inside
  // an open transaction: bump the fence so late worker writes fail, keep
  // every prior event (partial logs retained), never requeue, and insert
  // the one pending callback outbox delivery in the same transaction
  // (terminal callbacks are durable for `lost` too). Returns the appended
  // terminal event, or null when the job is already terminal.
  #markJobLostTx(row, reason) {
    if (TERMINAL.has(row.status)) return null;
    row.fencing_token += 1;
    row.status = "lost";
    row.status_reason = reason;
    const event = this.#insertEvent(row, {
      kind: "terminal", status: "lost", reason,
      attemptId: row.attempt_id, nodeId: row.current_node_id ?? UNASSIGNED_NODE,
      fencingToken: row.fencing_token,
    });
    this.#persistJob(row);
    this.#insertOutboxRow(row, { seq: event.seq, status: "lost" });
    this.#inputCleanupJobs.add(row.job_id);
    return event;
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

  // The structured adapter failure persisted for a failed job (exit
  // code/signal plus capped, scrubbed tails), or null when the job has
  // none — successful jobs carry no failure field anywhere.
  #failureOf(row) {
    if (!row?.failure_json) return null;
    try {
      const failure = JSON.parse(row.failure_json);
      return failure && typeof failure === "object" ? failure : null;
    } catch {
      return null;
    }
  }

  // Whether a terminal predecessor row ended in an infrastructure
  // failure of its holding node (NOT-1318), from Runner's own records
  // only: a `lost` terminal with one of the sweep/removal reasons, or a
  // `failed` terminal whose structured failure (read via `#failureOf`
  // and re-normalized through src/failure.js) carries the explicit
  // `deck_bind_failed` code or an `adapter_exit` code with a confirmed
  // crash/OOM signal. Task failures, usage caps, generic nonzero exits
  // and log substrings never count.
  #isInfrastructureFailure(row, terminalEvent) {
    if (row.status === "lost") {
      const reason = typeof terminalEvent?.payload?.reason === "string"
        ? terminalEvent.payload.reason
        : row.status_reason;
      return INFRA_LOST_REASONS.has(reason);
    }
    if (row.status !== "failed") return false;
    const failure = normalizeFailure(this.#failureOf(row));
    if (!failure) return false;
    if (failure.code === "deck_bind_failed") return true;
    return failure.code === "adapter_exit" && INFRA_ADAPTER_SIGNALS.has(failure.signal);
  }

  // The node a fresh linked attempt must yield to (NOT-1318), or null
  // for normal scheduling. Linkage is read only from the stored audit
  // correlation (`audit.issueId`, `audit.role`, `audit.attemptId` —
  // complete non-empty strings on the candidate; the audit's own node
  // hints, if any, are never read): the immediately preceding
  // submission by the same authenticated owner for the same issue and
  // role, in insertion (rowid) order before this job. The search never
  // continues past that predecessor — a newer attempt with a different
  // outcome clears the preference. Missing/ambiguous linkage (no
  // predecessor, a predecessor without a distinct attempt id, a
  // predecessor that was not terminal before this job was submitted)
  // means normal scheduling. The yielded node is Runner's own recorded
  // holding node for the predecessor, and only an infrastructure
  // failure outcome (see `#isInfrastructureFailure`) yields.
  #linkedYieldNodeId(candidate, job) {
    const audit = isPlainLabelObject(job?.audit) ? job.audit : null;
    const { issueId, role, attemptId } = audit ?? {};
    const complete = (v) => typeof v === "string" && v.length > 0;
    if (!complete(issueId) || !complete(role) || !complete(attemptId)) return null;
    let rows;
    try {
      rows = this.#db.prepare(
        "SELECT rowid AS _insertion_seq, * FROM jobs WHERE owner_id = ? ORDER BY _insertion_seq ASC",
      ).all(candidate.owner_id);
    } catch {
      return null;
    }
    const index = rows.findIndex((row) => row.job_id === candidate.job_id);
    if (index <= 0) return null;
    let predecessor = null;
    for (let i = index - 1; i >= 0; i -= 1) {
      let prevJob;
      try { prevJob = JSON.parse(rows[i].job_json); } catch { continue; }
      const prevAudit = isPlainLabelObject(prevJob?.audit) ? prevJob.audit : null;
      if (prevAudit?.issueId !== issueId || prevAudit?.role !== role) continue;
      predecessor = { row: rows[i], audit: prevAudit };
      break;
    }
    if (predecessor === null) return null;
    if (!complete(predecessor.audit.attemptId) || predecessor.audit.attemptId === attemptId) return null;
    if (!TERMINAL.has(predecessor.row.status)) return null;
    let terminalEvent = null;
    const eventRow = this.#db.prepare(
      "SELECT event_json FROM events WHERE job_id = ? AND kind = 'terminal' ORDER BY seq DESC LIMIT 1",
    ).get(predecessor.row.job_id);
    if (!eventRow) return null;
    try { terminalEvent = JSON.parse(eventRow.event_json); } catch { return null; }
    if (!Number.isFinite(terminalEvent?.ts) || terminalEvent.ts > candidate.created_at) return null;
    const recorded = predecessor.row.current_node_id;
    const nodeId = complete(recorded) ? recorded
      : (complete(terminalEvent?.nodeId) && terminalEvent.nodeId !== UNASSIGNED_NODE
        ? terminalEvent.nodeId
        : null);
    if (nodeId === null) return null;
    return this.#isInfrastructureFailure(predecessor.row, terminalEvent) ? nodeId : null;
  }

  // True when a session for this job really ran on its recorded node:
  // any streamed log/artifact event, or a resume (a `running` status
  // that follows another `running` with no release in between). A
  // claim that was released before spawn (awaiting memory/headroom/
  // usage limit) is never evidence, however many times it repeats, so
  // repeated pressure refusals on one node never pin a job there.
  // Only such evidence keeps `original_node_id` as resume affinity
  // across a pre-spawn release (NOT-1728).
  #jobHasSessionEvidence(jobId) {
    let rows;
    try {
      rows = this.#db.prepare(
        "SELECT kind, event_json FROM events WHERE job_id = ? ORDER BY seq ASC",
      ).all(jobId);
    } catch {
      return true;
    }
    let lastStatus = null;
    for (const eventRow of rows) {
      if (eventRow.kind === "log" || eventRow.kind === "artifact") return true;
      if (eventRow.kind !== "status") continue;
      let status = null;
      try {
        const event = JSON.parse(eventRow.event_json);
        status = event?.payload?.status ?? event?.status ?? null;
      } catch { status = null; }
      if (status === "running" && lastStatus === "running") return true;
      if (status !== null) lastStatus = status;
    }
    return false;
  }

  #record(row, extra = {}, options = {}) {
    const lastSeq = row.next_seq - 1;
    const failure = this.#failureOf(row);
    return {
      id: row.job_id,
      jobId: row.job_id,
      ownerId: row.owner_id,
      grantId: row.grant_id ?? null,
      accountId: row.account_id ?? null,
      status: row.status,
      // Pure read paths (`status`/`list`) pass `storedReason`: their
      // queued reason is the stored, sweep-maintained `status_reason`,
      // never a placement verdict computed during the read (NOT-1839).
      reason: row.status === "queued"
        ? (options.storedReason ? this.#storedQueuedReason(row) : this.#effectiveQueuedReason(row))
        : (row.status_reason ?? null),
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
      ...(failure ? { failure } : {}),
      ...extra,
    };
  }

  // The job's opaque wake target: the persisted record column only
  // (legacy rows are backfilled from their old job field at startup —
  // see #ensureJobBindingColumns). Returned parsed — a string handle
  // stays a string, an object handle stays an object.
  #wakeTargetOf(row) {
    if (row.wake_target_json !== null && row.wake_target_json !== undefined) {
      return JSON.parse(row.wake_target_json);
    }
    return null;
  }

  #validateWakeTarget(wakeTarget) {
    const ok = (typeof wakeTarget === "string" && wakeTarget.length > 0)
      || (wakeTarget !== null && typeof wakeTarget === "object");
    if (!ok) fail("validation", "wakeTarget must be a non-empty string or an opaque object when present");
  }

  // Insert the one outbox delivery for a terminal commit. Must run
  // inside the same transaction as the terminal record so a callback can
  // never be lost (or duplicated) across a crash between the two writes.
  // `UNIQUE(job_id)` enforces exactly one delivery per terminal job. The
  // initial status is `pending`, except for a completion that registered
  // deferred publications: its row starts `held` (never selected for
  // dispatch) and is activated to `pending` only after every deferred
  // publication commits — see complete()/recoverHeldCallbacks().
  #insertOutboxRow(row, terminalEvent, at = this.#now(), status = "pending") {
    const wakeTarget = this.#wakeTargetOf(row);
    const delivery = {
      deliveryId: this.#generateId("delivery"),
      jobId: row.job_id,
      runId: row.job_id,
      wakeTarget,
      terminalStatus: terminalEvent.status,
      terminalSeq: terminalEvent.seq,
      status,
      attempts: 0,
      nextAttemptAt: at,
      lastExitCode: null,
      lastError: null,
      createdAt: at,
      ackedAt: null,
      updatedAt: at,
    };
    this.#db.prepare(
      `INSERT INTO callback_outbox (delivery_id, job_id, run_id, wake_target_json, target_version,
         terminal_status, terminal_seq, status, attempts, next_attempt_at,
         last_exit_code, last_error, created_at, acked_at, updated_at)
       VALUES (?, ?, ?, ?, 0, ?, ?, ?, 0, ?, NULL, NULL, ?, NULL, ?)`,
    ).run(
      delivery.deliveryId, delivery.jobId, delivery.runId, JSON.stringify(wakeTarget),
      delivery.terminalStatus, delivery.terminalSeq, delivery.status, at, at, at,
    );
    return delivery;
  }

  // Point the job (and every still-pending delivery for it) at a new wake
  // target. Acknowledged deliveries are historical and never rewritten.
  // Each retarget bumps `target_version`, so an acknowledgement CAS keyed
  // on the version read before invoking the hook cannot match a delivery
  // that was retargeted (even back to the same target value) meanwhile.
  // Runs inside the caller's transaction; returns the pending count moved.
  #applyWakeTarget(row, wakeTarget) {
    row.wake_target_json = JSON.stringify(wakeTarget);
    const at = this.#now();
    const info = this.#db.prepare(
      `UPDATE callback_outbox SET wake_target_json = ?, target_version = target_version + 1,
         updated_at = ? WHERE job_id = ? AND status IN ('pending', 'held')`,
    ).run(JSON.stringify(wakeTarget), at, row.job_id);
    return Number(info.changes ?? 0);
  }

  #deliveryRecord(row) {
    return {
      deliveryId: row.delivery_id,
      jobId: row.job_id,
      runId: row.run_id,
      wakeTarget: JSON.parse(row.wake_target_json),
      targetVersion: row.target_version ?? 0,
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

  #statusSnapshot(row, options = {}) {
    const failure = this.#failureOf(row);
    return {
      contractVersion: CONTRACT_VERSION,
      jobId: row.job_id,
      status: row.status,
      // validateJobStatus requires a reason for queued. Write paths use
      // the eligibility verdict computed now; pure read paths
      // (`status`/`list`, `storedReason`) use the stored reason the
      // periodic sweep maintains, so a read computes no verdict.
      reason: row.status === "queued"
        ? (options.storedReason ? this.#storedQueuedReason(row) : this.#effectiveQueuedReason(row))
        : (row.status_reason ?? null),
      // Dispatcher placement (jobs.current_node_id): null when unassigned,
      // never an invented node for a queued job.
      currentNodeId: row.current_node_id ?? null,
      seq: Math.max(1, row.next_seq - 1),
      ts: row.updated_at,
      ...(failure ? { failure } : {}),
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
    else if (fields.kind === "terminal") {
      const terminalFields = { ...base, status: fields.status, reason: fields.reason ?? null, exitCode: fields.exitCode };
      if (fields.failure) terminalFields.failure = fields.failure;
      event = createTerminalEvent(terminalFields);
    }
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
      `UPDATE jobs SET owner_id = ?, grant_id = ?, account_id = ?, caller_deck_id = ?, job_json = ?, status = ?, status_reason = ?, original_node_id = ?,
         current_node_id = ?, attempt_id = ?, lease_id = ?,
         lease_acquired_at = ?, lease_expires_at = ?,
         fencing_token = ?, next_seq = ?, wake_target_json = ?, failure_json = ?, updated_at = ?, blocked_since = ?, pinned_wait_since = ? WHERE job_id = ?`,
    ).run(
      row.owner_id, row.grant_id ?? null, row.account_id ?? null, row.caller_deck_id ?? null, row.job_json,
      row.status, row.status_reason ?? null, row.original_node_id ?? null,
      row.current_node_id ?? null, row.attempt_id ?? null, row.lease_id ?? null,
      row.lease_acquired_at ?? null, row.lease_expires_at ?? null,
      row.fencing_token, row.next_seq, row.wake_target_json ?? null, row.failure_json ?? null, row.updated_at, row.blocked_since ?? null, row.pinned_wait_since ?? null, row.job_id,
    );
  }

  // Commit the single terminal record for a job row inside an open
  // transaction: terminal event, status fields and the one outbox
  // delivery land atomically (the transactional outbox). Callers set the
  // final fencing token on the row first (complete keeps the holder's,
  // cancel and the lost sweep bump it) and persist the job afterwards.
  // `callbackStatus`/`descriptors` are complete()'s deferred-publication
  // gate: with descriptors the delivery starts `held` and the durable
  // descriptors land in the same transaction, so a crash after the
  // filesystem rename but before activation is recoverable from the
  // persisted descriptors alone.
  #commitTerminal(row, { status, reason = null, exitCode, failure = null, resultLink = null, callbackStatus = "pending", descriptors = null } = {}) {
    // Defense in depth: the worker already scrubbed and capped the
    // tails, but a completion arriving over the wire is re-normalized
    // here (pattern scrub + cap) before anything is persisted, and a
    // failure is only ever stored on a failed terminal record.
    let storedFailure = null;
    if (status === "failed") {
      // A result link is only ever the dispatcher's own (see
      // complete()): whatever a completion carried in is dropped.
      const { result: _nodeSuppliedLink, ...nodeFailure } = failure && typeof failure === "object" ? failure : {};
      storedFailure = normalizeFailure(failure && typeof failure === "object" ? nodeFailure : failure);
      if (storedFailure && storedFailure.exitCode === null && Number.isInteger(exitCode)) {
        storedFailure = { ...storedFailure, exitCode };
      }
      if (storedFailure && storedFailure.exitCode === 0 && storedFailure.signal === null && !storedFailure.code && !storedFailure.reason) {
        storedFailure = null;
      }
      if (storedFailure && (!storedFailure.code || !storedFailure.reason)) {
        const reasonText = typeof reason === "string" && reason.length > 0 ? reason : "failed";
        const prefix = /^([a-z][a-z0-9_]*):\s*/.exec(reasonText)?.[1];
        storedFailure = {
          ...storedFailure,
          code: storedFailure.code ?? prefix ?? "worker_failed",
          reason: storedFailure.reason ?? reasonText,
        };
      }
      // Every failed terminal job carries the one shape
      // `{ status, failure: { code, reason } }` in status and in the
      // terminal event, even when the completion arrived without a
      // structured failure (setup/workspace refusals, direct completes).
      if (!storedFailure) {
        const reasonText = typeof reason === "string" && reason.length > 0 ? reason : "failed";
        const prefix = /^([a-z][a-z0-9_]*):\s*/.exec(reasonText)?.[1];
        storedFailure = normalizeFailure({
          code: prefix ?? "worker_failed",
          reason: reasonText,
          exitCode: Number.isInteger(exitCode) ? exitCode : null,
          stderrTail: "",
          stdoutTail: "",
        });
      }
      const link = normalizeFailureResultLink(resultLink);
      if (storedFailure && link) storedFailure = { ...storedFailure, result: link };
    }
    const event = this.#insertEvent(row, {
      kind: "terminal", status, reason, exitCode,
      ...(storedFailure ? { failure: storedFailure } : {}),
      attemptId: row.attempt_id, nodeId: row.current_node_id ?? UNASSIGNED_NODE,
      fencingToken: row.fencing_token,
    });
    row.status = status;
    row.status_reason = reason ?? null;
    row.failure_json = storedFailure ? JSON.stringify(storedFailure) : null;
    this.#persistJob(row);
    this.#insertOutboxRow(row, { seq: event.seq, status }, this.#now(), callbackStatus);
    this.#inputCleanupJobs.add(row.job_id);
    if (descriptors !== null) {
      const at = this.#now();
      this.#db.prepare(
        `INSERT INTO deferred_publications (job_id, descriptors_json, created_at, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(job_id) DO UPDATE SET descriptors_json = excluded.descriptors_json,
           updated_at = excluded.updated_at`,
      ).run(row.job_id, JSON.stringify(descriptors), at, at);
    }
    return event;
  }

  // Activate a held delivery (`held` -> `pending`, due immediately) and
  // drop its durable publication descriptors, in one transaction. Only
  // ever called after every deferred publication for the job is durable
  // at its destination (in-process commit, or verified recovery).
  #activateHeld(jobId) {
    this.#heldDeferred.delete(jobId);
    this.#tx(() => {
      const at = this.#now();
      this.#db.prepare(
        `UPDATE callback_outbox SET status = 'pending', next_attempt_at = ?,
           last_error = NULL, updated_at = ? WHERE job_id = ? AND status = 'held'`,
      ).run(at, at, jobId);
      this.#db.prepare("DELETE FROM deferred_publications WHERE job_id = ?").run(jobId);
    });
  }

  // Record why a held delivery has not activated yet (publication
  // failure), so the gate is inspectable instead of silent. Best-effort:
  // the original publication error is what complete() surfaces.
  #recordHeldError(jobId, message) {
    try {
      const at = this.#now();
      this.#db.prepare(
        `UPDATE callback_outbox SET last_error = ?, updated_at = ?
         WHERE job_id = ? AND status = 'held'`,
      ).run(String(message).slice(0, 500), at, jobId);
    } catch { /* bookkeeping never masks the publication failure */ }
  }

  // One bounded page of events after the cursor, oldest first. The byte
  // bound is applied inside SQLite, before any event_json string reaches
  // JS: the inner query takes at most EVENT_PAGE_SIZE rows, the window
  // functions compute each row's encoded byte length
  // (LENGTH(CAST(... AS BLOB)) — bytes, not UTF-16 code units, so
  // multibyte text is charged its true size) and the cumulative bytes
  // before it, and the outer filter keeps only rows that fit the
  // EVENT_PAGE_MAX_JSON_BYTES budget (always at least one row, so a
  // single oversized event still makes progress). Log text has no size
  // cap, so bounding in JS after `.all()` would still materialise up to
  // EVENT_PAGE_SIZE arbitrarily large strings on one read; with the bound
  // in the query, `.all()` only ever hands over one bounded page.
  // Callers advance by the returned afterSeq/cursor, which points at the
  // last event of the page.
  #eventsAfter(jobId, afterSeq) {
    const rows = this.#db.prepare(
      `SELECT event_json FROM (
         SELECT seq, event_json, byte_len,
           SUM(byte_len) OVER (
             ORDER BY seq ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) - byte_len AS prev_bytes,
           ROW_NUMBER() OVER (ORDER BY seq ASC) AS rn
         FROM (
           SELECT seq, event_json, length(CAST(event_json AS BLOB)) AS byte_len
           FROM events WHERE job_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?
         )
       ) WHERE rn = 1 OR prev_bytes + byte_len <= ?
       ORDER BY seq ASC`,
    ).all(jobId, afterSeq, EVENT_PAGE_SIZE, EVENT_PAGE_MAX_JSON_BYTES);
    return rows.map((row) => JSON.parse(row.event_json));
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
    if (now >= row.lease_expires_at && !this.#graceLease(row.lease_expires_at, now)) {
      fail("stale_fence", `lease ${row.lease_id} for job ${row.job_id} expired at ${row.lease_expires_at} (now ${now}); the fence is no longer current`);
    }
  }


  // -- eligibility (the one rule for submit, claim and status) ---------

  #eligibilityOptions(nodes) {
    // Required-sample computation (NOT-1728): an explicit
    // `headroomRequired` option wins; otherwise admission is
    // required when this dispatcher was explicitly configured with
    // headroom (production service/bin always are) or when any node
    // in the evaluated set already reports a sample — so in a mixed
    // fleet an unmeasured node can never claim while its measured
    // peers are full or stale. A bare dispatcher over a fleet with
    // no samples anywhere stays legacy.
    const evaluated = nodes ?? this.#nodeRecords();
    const headroomRequired = this.#headroomRequiredOption
      ?? (this.#headroomExplicit
        || evaluated.some((record) => record?.headroom !== null && record?.headroom !== undefined));
    return {
      dispatcherHost: this.#dispatcherHost,
      minRunnerVersion: this.#minRunnerVersion,
      now: this.#now,
      headroomLimits: this.#headroomLimits,
      headroomFreshAfterMs: this.#headroomFreshAfterMs,
      headroomRequired,
    };
  }

  // Enrolled, non-removed node records, oldest enrolment first.
  #nodeRecords() {
    return this.#allNodeRecords().filter((record) => (record.state ?? "active") !== "removed");
  }

  // Every node record including retained removed rows (fleet counting).
  #allNodeRecords() {
    return this.#db.prepare("SELECT * FROM nodes ORDER BY enrolled_at ASC, node_id ASC")
      .all()
      .map((row) => this.#nodeRecord(row));
  }

  // Verdicts for one stored job row across every enrolled node, with the
  // row's recorded claiming node carried as resume affinity.
  #verdictsForRow(row, job) {
    const parsed = job ?? JSON.parse(row.job_json);
    const nodes = this.#nodeRecords();
    // Direct placement-evaluation instrumentation (NOT-1839): every
    // verdict computation for a stored job row funnels through here —
    // the periodic sweep, submit/claim support paths, and any live
    // read-time reason. The pure `status`/`list` reads must never
    // reach this line; tests count it to prove that directly rather
    // than inferring evaluations from side effects.
    if (this.#onPlacementEvaluation !== null) {
      this.#onPlacementEvaluation({
        jobId: row.job_id ?? parsed?.id ?? null,
        nodeCount: nodes.length,
      });
    }
    return eligibilityAcrossNodes(
      { ...parsed, originalNodeId: row.original_node_id ?? parsed.originalNodeId ?? undefined },
      nodes,
      this.#eligibilityOptions(nodes),
    );
  }

  // A release-to-queued reason the dispatcher must display (and the
  // sweep must not overwrite with a verdict): a memory/headroom/usage/
  // sign-in wait, or a worker-deck block. A pinned job's wait reason
  // names its one node (NOT-1806), even for a release-to-queued reason
  // stored on the row. Returns null for any other stored reason.
  // Pure stored-row work (one pin lookup in the job JSON): computing
  // this is not a placement evaluation.
  #awaitingQueuedReason(row) {
    if (typeof row.status_reason !== "string" || !(row.status_reason.startsWith("awaiting memory") || row.status_reason.startsWith("awaiting headroom") || row.status_reason.startsWith("awaiting usage limit") || row.status_reason.startsWith("awaiting sign-in") || row.status_reason.startsWith("blocked: worker_deck_"))) {
      return null;
    }
    let pinnedId = null;
    try { pinnedId = pinnedNodeIdOf(JSON.parse(row.job_json)); } catch { pinnedId = null; }
    if (pinnedId !== null && !row.status_reason.includes(pinnedId)) {
      return `${row.status_reason} (pinned node ${pinnedId})`;
    }
    return row.status_reason;
  }

  // Display reason for a queued job, computed at read time from the
  // current node records: `waiting: ...`, `blocked: ...`, or eligible.
  // A memory-released claim keeps its awaiting-memory reason (the node
  // budget, not the dispatcher snapshot, owns that wait). Write paths
  // use this live form; the pure read paths (`status`/`list`) use
  // `#storedQueuedReason` instead and never pay for verdicts.
  #effectiveQueuedReason(row) {
    const awaiting = this.#awaitingQueuedReason(row);
    if (awaiting !== null) return awaiting;
    try {
      return this.#verdictsForRow(row).reason;
    } catch {
      return row.status_reason ?? "waiting: queued for an eligible node";
    }
  }

  // Queued reason for the pure read paths: the stored `status_reason`
  // alone — the verdict aggregate at submit/release, refreshed into the
  // row by every sweep pass (`#sweepBlockedJobs`) — with no node
  // records read and no placement verdict computed. A legacy queued
  // row with no stored reason falls back to the generic waiting text
  // the next sweep replaces with a real verdict.
  #storedQueuedReason(row) {
    const awaiting = this.#awaitingQueuedReason(row);
    if (awaiting !== null) return awaiting;
    return (typeof row.status_reason === "string" && row.status_reason.length > 0)
      ? row.status_reason
      : "waiting: queued for an eligible node";
  }

  // The blocked-expiry timer: a queued job every enrolled node answers
  // `never` for, continuously for BLOCKED_EXPIRY_MS, ends
  // `failed: unschedulable` with the per-node reasons — the terminal
  // commit inserts the one outbox delivery that wakes the owner.
  // The same pass refreshes each queued job's stored `status_reason`
  // from its verdict aggregate (awaiting reasons preserved), which is
  // what pure `status`/`list` reads display — reads never evaluate.
  // `blocked_since` starts null for every queued job (submit and
  // release-to-queued), is stamped by the first sweep that observes
  // the job blocked, and is cleared when a sweep observes the job
  // unblocked. Expiry is therefore measured from the transition to
  // blocked, never from submission. Returns expired job ids; callers
  // notify waiters. Runs inside its own transaction.
  //
  // Pinned jobs (NOT-1806) carry a second, parallel timer in
  // `pinned_wait_since`: a job pinned to one node whose node stays
  // offline or draining — continuously, for the same
  // BLOCKED_EXPIRY_MS — ends `failed: unschedulable: node <id>
  // offline|draining` through the same terminal path (one outbox
  // wake), because a job tied to one node has no other node to rescue
  // it. Any other pinned wait (usage cap with its reset time,
  // headroom, an eligible node) is not offline/draining, so it never
  // starts — and clears — this timer. A pinned node removed while
  // queued is simply `blocked` in the aggregate verdict and follows
  // the blocked path above, with the pinned node's reason only.
  #sweepBlockedJobs() {
    const expired = [];
    this.#tx(() => {
      const at = this.#now();
      const queued = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      for (const candidate of queued) {
        let verdicts;
        try { verdicts = this.#verdictsForRow(candidate); } catch { continue; }
        // Refresh the stored queued reason from this sweep's verdict
        // aggregate, so pure reads (`status`/`list`) display a current
        // `waiting:`/`blocked:` reason from the row alone (NOT-1839):
        // reads compute no verdicts, the sweep that already evaluates
        // every queued job maintains the display state. Awaiting-memory
        // and worker-deck reasons are preserved (the node budget / deck
        // gate owns those waits). Written only on change.
        if (this.#awaitingQueuedReason(candidate) === null
          && typeof verdicts.reason === "string" && verdicts.reason.length > 0
          && verdicts.reason !== candidate.status_reason) {
          this.#db.prepare("UPDATE jobs SET status_reason = ? WHERE job_id = ?").run(verdicts.reason, candidate.job_id);
          candidate.status_reason = verdicts.reason;
        }
        let pinnedId = null;
        try { pinnedId = pinnedNodeIdOf(JSON.parse(candidate.job_json)); } catch { pinnedId = null; }
        const pinnedVerdict = pinnedId !== null
          ? verdicts.verdicts.find((v) => v.nodeId === pinnedId) ?? null
          : null;
        const pinnedWaitingOffline = pinnedVerdict !== null
          && pinnedVerdict.ok === false
          && pinnedVerdict.kind === "not_now"
          && /\b(offline|draining)\b/.test(pinnedVerdict.reason ?? "");
        if (pinnedWaitingOffline) {
          if (candidate.blocked_since != null) {
            this.#db.prepare("UPDATE jobs SET blocked_since = NULL WHERE job_id = ?").run(candidate.job_id);
          }
          if (candidate.pinned_wait_since == null) {
            this.#db.prepare("UPDATE jobs SET pinned_wait_since = ? WHERE job_id = ?").run(at, candidate.job_id);
            continue;
          }
          if (at - candidate.pinned_wait_since >= BLOCKED_EXPIRY_MS) {
            const row = { ...candidate };
            row.fencing_token += 1;
            const reason = `unschedulable: ${pinnedVerdict.reason}`;
            this.#commitTerminal(row, { status: "failed", reason });
            expired.push(row.job_id);
          }
          continue;
        }
        if (candidate.pinned_wait_since != null) {
          this.#db.prepare("UPDATE jobs SET pinned_wait_since = NULL WHERE job_id = ?").run(candidate.job_id);
        }
        const blocked = verdicts.state === "blocked";
        if (!blocked) {
          if (candidate.blocked_since != null) {
            this.#db.prepare("UPDATE jobs SET blocked_since = NULL WHERE job_id = ?").run(candidate.job_id);
          }
          continue;
        }
        if (candidate.blocked_since == null) {
          this.#db.prepare("UPDATE jobs SET blocked_since = ? WHERE job_id = ?").run(at, candidate.job_id);
          continue;
        }
        if (at - candidate.blocked_since >= BLOCKED_EXPIRY_MS) {
          const row = { ...candidate };
          row.fencing_token += 1;
          const reason = pinnedId !== null
            ? (pinnedVerdict
              ? `unschedulable: ${pinnedVerdict.nodeId}: ${pinnedVerdict.reason}`
              : `unschedulable: node ${pinnedId} removed`)
            : `unschedulable: ${verdicts.verdicts.map((v) => `${v.nodeId}: ${v.reason}`).join("; ")}`;
          this.#commitTerminal(row, { status: "failed", reason });
          expired.push(row.job_id);
        }
      }
    });
    return expired;
  }

  // Sweep blocked jobs, then notify their waiters. Safe to call after
  // any node/job change and from the periodic service sweep; reads
  // (`status`/`list`) deliberately never call it.
  #expireBlockedJobs() {
    let expired = [];
    try { expired = this.#sweepBlockedJobs(); } catch { return []; }
    this.#flushInputCleanup();
    for (const jobId of expired) this.#notify(jobId);
    return expired;
  }

  // A launch that failed on sign-in marks that runtime `no` on the
  // holding node, effective immediately (until the node's next
  // heartbeat). The mark (reason `no: auth failed at launch`, with
  // the login fingerprint the client carried when it was marked) is
  // stronger than a later status probe: the still-running node
  // re-reports the mark on every heartbeat for the same login (the
  // node service's applyAuthFailures), so eligibility keeps seeing
  // `no`; it lifts when the login fingerprint changes (or a login
  // appears where none was readable) or when the node process
  // restarts and its fresh probe reports `yes` — the heartbeat path
  // deliberately does not resurrect this stored mark. Runs inside a
  // transaction (the terminal commit, or a sign-in release back to
  // queued).
  #markRuntimeAuthFailedTx(row) {
    let job;
    try { job = JSON.parse(row.job_json); } catch { return; }
    const runtime = runtimeOfJob(job);
    if (!runtime || !row.current_node_id) return;
    const nodeRow = this.#nodeRow(row.current_node_id);
    if (!nodeRow) return;
    const report = this.#runtimeCapabilitiesOf(nodeRow);
    if (!report || !report.clients?.[runtime]) return;
    const client = report.clients[runtime];
    report.clients[runtime] = {
      ...client,
      auth: false,
      available: false,
      providers: runtime === "claude" ? client.providers.filter((name) => name === "meta") : [],
      provider: runtime === "claude" ? (client.providers.includes("meta") ? "meta" : null) : null,
      state: "no",
      reason: "no: auth failed at launch",
    };
    report.ember = report.clients.claude.binary === true && report.meta?.available === true;
    this.#db.prepare("UPDATE nodes SET runtime_capabilities_json = ? WHERE node_id = ?")
      .run(JSON.stringify(sanitizeRuntimeCapabilities(report)), nodeRow.node_id);
  }

  // A launch that ended on the provider's usage limit marks that
  // runtime capped on the holding node until the reset: eligibility
  // then answers `not_now` for it (the job waits or runs elsewhere)
  // instead of repeatedly claiming into the same exhausted quota.
  // The reset comes from the structured failure when present, else
  // is parsed from the reason text, else the default backoff applies.
  // Runs inside the terminal transaction. The node's own heartbeat
  // report carries the same cap (see runNodeService) until the reset
  // passes, so a heartbeat cannot lift it early.
  #markRuntimeUsageLimitedTx(row, failure, reason) {
    let job;
    try { job = JSON.parse(row.job_json); } catch { return; }
    const runtime = runtimeOfJob(job);
    if (!runtime || !row.current_node_id) return;
    const nodeRow = this.#nodeRow(row.current_node_id);
    if (!nodeRow) return;
    const report = this.#runtimeCapabilitiesOf(nodeRow);
    if (!report || !report.clients?.[runtime]) return;
    const at = this.#now();
    const resetAt = Number.isFinite(failure?.resetAt) && failure.resetAt > at
      ? failure.resetAt
      : (parseUsageLimitReset(typeof reason === "string" ? reason : "", at) ?? at + USAGE_LIMIT_DEFAULT_BACKOFF_MS);
    const client = report.clients[runtime];
    // The cap is bound to the login/node it was observed on
    // (NOT-1541): the worker's failure carries that login, else the
    // node's currently reported fingerprint stands in. Eligibility
    // ignores the cap once the node's login fingerprint moves on, and
    // a `capNodeId` from another node never blocks this one.
    const capLogin = (typeof failure?.capLogin === "string" && failure.capLogin)
      ? failure.capLogin
      : (typeof client.loginFingerprint === "string" && client.loginFingerprint
        ? client.loginFingerprint
        : null);
    report.clients[runtime] = {
      ...client,
      state: "unknown",
      reason: `unknown: capped until ${new Date(resetAt).toISOString()}`,
      cappedUntil: resetAt,
      ...(capLogin !== null ? { capLogin } : {}),
      capNodeId: nodeRow.node_id,
    };
    report.ember = report.clients.claude.binary === true && report.meta?.available === true;
    this.#db.prepare("UPDATE nodes SET runtime_capabilities_json = ? WHERE node_id = ?")
      .run(JSON.stringify(sanitizeRuntimeCapabilities(report)), nodeRow.node_id);
  }

  /**
   * Capacity read in eligibility terms: `capacity(client, account,
   * labels)`, `capacity({ clientId, accountId, labels })`, or
   * `capacity({ job })` — per-node eligibility verdicts against the
   * enrolled nodes. `status` is `ok` when some node can take the work,
   * `refused` when every node answers never, and `waiting` otherwise;
   * the account status comes from the optional quota registry
   * (`unknown` when none is configured).
   */
  async capacity(...args) {
    let raw = {};
    if (args.length === 1 && isPlainLabelObject(args[0])) {
      raw = { ...args[0] };
    } else if (args.length >= 2) {
      const idOf = (v) => (typeof v === "string" ? v : v?.id ?? null);
      let rest = args.slice(2);
      if (typeof rest[0] === "number") rest = rest.slice(1);
      raw = {
        clientId: idOf(args[0]),
        accountId: idOf(args[1]),
        labels: isPlainLabelObject(rest[0]) ? rest[0] : {},
        ...(isPlainLabelObject(args[args.length - 1]) && args.length > 3 ? args[args.length - 1] : {}),
      };
    }
    const job = isPlainLabelObject(raw.job) ? raw.job : {
      clientId: raw.clientId ?? null,
      ...(isPlainLabelObject(raw.labels) && typeof raw.labels.host === "string"
        ? { placement: { host: raw.labels.host } }
        : {}),
      ...(isPlainLabelObject(raw.labels) ? { labels: { ...raw.labels } } : {}),
    };
    const nodes = this.#nodeRecords();
    const verdicts = nodes.map((node) => {
      const verdict = eligibility(job, node, this.#eligibilityOptions(nodes));
      return {
        nodeId: node.nodeId,
        eligible: verdict.ok === true,
        ok: verdict.ok === true,
        ...(verdict.ok === true ? { reasons: [] } : { kind: verdict.kind, reasons: [verdict.reason], reason: verdict.reason }),
        labels: { ...node.labels },
        capabilities: [...(node.capabilities ?? [])],
        runtimeCapabilities: node.runtimeCapabilities ?? null,
      };
    });
    const chosen = verdicts.find((v) => v.eligible) ?? null;
    let accountStatus = "unknown";
    if (this.#quotaRegistry) {
      try {
        accountStatus = this.#quotaRegistry.accountProvider(job.clientId ?? null, raw.accountId ?? null)?.status ?? "unknown";
      } catch { accountStatus = "unknown"; }
    }
    return {
      status: chosen ? "ok" : verdicts.length > 0 && verdicts.every((v) => v.kind === "never") ? "refused" : "waiting",
      admissible: chosen !== null,
      chosenNodeId: chosen?.nodeId ?? null,
      labels: isPlainLabelObject(job.labels) ? { ...job.labels } : (isPlainLabelObject(job.placement) && typeof job.placement.host === "string" ? { host: job.placement.host } : {}),
      nodes: verdicts,
      account: {
        clientId: job.clientId ?? null,
        accountId: raw.accountId ?? null,
        status: accountStatus,
      },
    };
  }

  // -- node profile (NOT-1835) ---------------------------------------------------

  /**
   * The one node profile this dispatcher serves: the configured
   * profile, else the standalone `node-profile/1` default. A node
   * fetching under its identity (`nodeId` + `credential`) is checked
   * like every other node call; an unauthenticated fetch simply
   * serves the same non-secret profile (doctor's standalone path).
   * The returned copy is detached from the stored configuration.
   */
  async getNodeProfile({ nodeId, credential, peerId } = {}) {
    if (nodeId !== undefined) {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
    }
    return structuredClone(this.#nodeProfile);
  }

  // -- fleet snapshot / health events -------------------------------------------
  //
  // The fleet projection reads only ids, statuses, reasons and
  // account status from the stored rows: job JSON is narrowed to
  // client/account before it reaches the builder, so prompts,
  // wake targets and grant references never enter a snapshot. Accounts
  // are resolved once per (client, account) through the quota registry.
  //
  // Only live rows are read (NOT-1972): the snapshot projects running
  // and queued jobs, so finished rows contribute nothing but their
  // (client, account) pair — read from the pair index over the
  // `client_id`/`account_id` columns, never from `job_json`. Queued
  // rows still carry `job_json` because their displayed reason is a
  // live placement verdict over the stored job; running rows do not
  // (their reason is the stored one), so a heartbeat or sweep parses
  // no finished job's JSON and transfers no finished row at all.

  #buildFleetSnapshot() {
    const at = this.#now();
    // Removed rows are retained for counting: the builder excludes
    // them from `nodes`/health counts and reports them only in
    // `summary.removed`, with no node_lost incident.
    const nodes = this.#allNodeRecords();
    const jobRows = this.#db.prepare(
      `SELECT job_id, status, status_reason, current_node_id, original_node_id,
              account_id, client_id,
              CASE WHEN status = 'queued' THEN job_json END AS job_json
         FROM jobs WHERE status IN ('queued', 'running')
        ORDER BY created_at ASC, job_id ASC`,
    ).all();
    const jobs = jobRows.map((row) => ({
      jobId: row.job_id,
      status: row.status,
      // Queued reasons are the eligibility verdict computed now.
      reason: row.status === "queued" ? this.#effectiveQueuedReason(row) : (row.status_reason ?? null),
      nodeId: row.current_node_id ?? null,
      originalNodeId: row.original_node_id ?? null,
      clientId: row.client_id ?? null,
      accountId: row.account_id ?? null,
    }));
    const pairs = new Map();
    const addPair = (clientId, accountId) => {
      if (!clientId && !accountId) return;
      pairs.set(JSON.stringify([clientId ?? null, accountId ?? null]), [clientId ?? null, accountId ?? null]);
    };
    for (const entry of jobs) addPair(entry.clientId, entry.accountId);
    // Pairs named only by finished jobs keep their account in the
    // snapshot (as before), resolved from the pair index alone.
    for (const row of this.#db.prepare(
      "SELECT DISTINCT client_id, account_id FROM jobs WHERE client_id IS NOT NULL OR account_id IS NOT NULL",
    ).all()) {
      addPair(row.client_id ?? null, row.account_id ?? null);
    }
    // Accounts known only to the quota registry (probed/observed, with
    // no job naming them yet) still project once.
    if (this.#quotaRegistry) {
      for (const entry of this.#quotaRegistry.diagnostics().accounts) {
        addPair(entry.clientId, entry.accountId);
      }
    }
    const accounts = [];
    // Quota evidence outranks capability evidence; capability
    // evidence (the nodes' own runtime reports: signed-in `yes`, or a
    // login-bound usage cap with its reset) fills pairs the quota
    // registry has never probed, so a valid login with confirmed
    // availability reads `active` instead of `unknown` (NOT-1728,
    // preserving NOT-1721's active/capped semantics). Pairs with
    // neither stay explicitly `unknown`. A registry entry that has
    // gone stale also reads `unknown` — unless fresh capability
    // evidence on a live node confirms availability/cap, which is
    // reported as its own evidence source.
    const registryViews = new Map();
    if (this.#quotaRegistry) {
      try {
        for (const entry of this.#quotaRegistry.diagnostics().accounts ?? []) {
          registryViews.set(JSON.stringify([entry.clientId ?? null, entry.accountId ?? null]), entry);
        }
      } catch { /* diagnostics are best-effort evidence */ }
    }
    // Distinct non-null accounts per runtime among the pairs: an
    // unattributed node login (no cliAccount) proves availability for
    // the shared-login case only while every pair for that runtime
    // names the one account it could be; with several distinct
    // accounts it must not mark them all active/capped.
    const accountsByRuntime = new Map();
    for (const [clientId, accountId] of pairs.values()) {
      if (!clientId || !accountId) continue;
      if (!accountsByRuntime.has(clientId)) accountsByRuntime.set(clientId, new Set());
      accountsByRuntime.get(clientId).add(accountId);
    }
    const capabilityEvidence = new Map();
    for (const node of nodes) {
      // Only a live node's report is evidence: a removed, offline,
      // unavailable or heartbeat-stale node's old signed-in/capped
      // report must not keep an account reading active/fresh after
      // its real evidence expires — it reads explicitly `unknown`
      // until the node heartbeats again (NOT-1728).
      const nodeState = typeof node.state === "string" ? node.state.toLowerCase() : null;
      if (nodeState === "removed" || nodeState === "offline" || node.available === false) continue;
      const heartbeatAt = node.heartbeatAt ?? node.lastHeartbeatAt ?? null;
      if (heartbeatAt === null || at - heartbeatAt >= STALE_AFTER_MS) continue;
      const report = node.runtimeCapabilities;
      if (!report || typeof report !== "object") continue;
      for (const [runtime, client] of Object.entries(report.clients ?? {})) {
        const cappedUntil = activeCappedUntil(client, at);
        const capApplies = cappedUntil !== null && clientCapApplies(client)
          && (typeof client?.capNodeId !== "string" || client.capNodeId.length === 0
            || client.capNodeId === node.nodeId);
        const evidence = capApplies
          ? { status: "capped", resetAt: cappedUntil, probedAt: node.heartbeatAt ?? null }
          : client?.state === "yes"
            ? { status: "active", resetAt: null, probedAt: node.heartbeatAt ?? null }
            : null;
        if (!evidence) continue;
        // Attribute the evidence to the account this node names
        // (cliAccount) when it does; unattributed evidence is keyed
        // under a null account and only fills a pair per the
        // shared-login rule at lookup time below.
        const evidenceKey = JSON.stringify([
          runtime,
          typeof node.cliAccount === "string" && node.cliAccount.length > 0 ? node.cliAccount : null,
        ]);
        const existing = capabilityEvidence.get(evidenceKey);
        if (!existing || (existing.status !== "capped" && evidence.status === "capped")
          || (existing.status === "capped" && evidence.status === "capped"
            && evidence.resetAt < existing.resetAt)) {
          capabilityEvidence.set(evidenceKey, evidence);
        }
      }
    }
    for (const [clientId, accountId] of pairs.values()) {
      const key = JSON.stringify([clientId ?? null, accountId ?? null]);
      const registryView = registryViews.get(key) ?? null;
      let view = null;
      if (this.#quotaRegistry) {
        let provided = null;
        try {
          provided = typeof this.#quotaRegistry.observation === "function"
            ? this.#quotaRegistry.observation(clientId, accountId)
            : this.#quotaRegistry.accountProvider(clientId, accountId);
        } catch { provided = null; }
        if (provided && (registryView !== null || provided.fresh === true)) {
          view = {
            status: provided.status ?? "unknown",
            resetAt: provided.resetAt ?? registryView?.resetAt ?? null,
            probedAt: provided.probedAt ?? registryView?.probedAt ?? null,
            fresh: provided.fresh ?? registryView?.fresh ?? false,
            evidence: "quota",
          };
        }
      }
      if (view === null || (view.fresh !== true && view.status === "unknown")) {
        let capability = null;
        if (clientId) {
          capability = capabilityEvidence.get(JSON.stringify([clientId, accountId ?? null])) ?? null;
          if (capability === null && accountId) {
            const unattributed = capabilityEvidence.get(JSON.stringify([clientId, null])) ?? null;
            const namedAccounts = accountsByRuntime.get(clientId);
            if (unattributed !== null && namedAccounts !== undefined && namedAccounts.size === 1) {
              capability = unattributed;
            }
          }
        }
        if (capability) {
          view = { ...capability, fresh: capability.probedAt !== null, evidence: "capability" };
        }
      }
      if (view === null) {
        view = {
          status: "unknown", resetAt: null, probedAt: null, fresh: false, evidence: "unknown",
        };
      }
      accounts.push({ clientId, accountId, ...view });
    }
    return projectFleetSnapshot({
      nodes, jobs, accounts, now: at, minRunnerVersion: this.#minRunnerVersion,
      headroomLimits: this.#headroomLimits, headroomFreshAfterMs: this.#headroomFreshAfterMs,
    });
  }

  // Publish newly active fleet incidents (node_lost / login_expired /
  // account_capped) into the durable log and rearm recovered ones, in one
  // transaction. Repeating the observation while a condition holds
  // publishes nothing; the incident and login-state rows persist across
  // restarts, so dedup survives a reconnect.
  #observeFleet(snapshot) {
    return this.#tx(() => {
      const previousSignedIn = {};
      for (const row of this.#db.prepare("SELECT node_id, signed_in FROM fleet_login_state").all()) {
        previousSignedIn[row.node_id] = row.signed_in === 1;
      }
      const { conditions, signedInByNode } = fleetIncidentConditions(snapshot, previousSignedIn);
      const currentKeys = new Set(conditions.map((c) => fleetIncidentKey(c)));
      const activeKeys = new Set(
        this.#db.prepare("SELECT incident_key FROM fleet_incidents").all().map((r) => r.incident_key),
      );
      for (const key of activeKeys) {
        if (!currentKeys.has(key)) {
          this.#db.prepare("DELETE FROM fleet_incidents WHERE incident_key = ?").run(key);
          activeKeys.delete(key);
        }
      }
      const at = Number.isFinite(snapshot?.ts) ? snapshot.ts : this.#now();
      let seq = this.#db.prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM fleet_health_events").get().max_seq + 1;
      const published = [];
      for (const condition of conditions) {
        const key = fleetIncidentKey(condition);
        if (activeKeys.has(key)) continue;
        const event = {
          contractVersion: CONTRACT_VERSION,
          eventId: this.#generateId("fleet-event"),
          seq,
          ts: at,
          type: condition.type,
          reason: condition.reason,
        };
        if (condition.nodeId != null) event.nodeId = condition.nodeId;
        if (condition.clientId != null) event.clientId = condition.clientId;
        if (condition.accountId != null) event.accountId = condition.accountId;
        this.#db.prepare(
          `INSERT INTO fleet_health_events
             (seq, event_id, type, incident_key, node_id, client_id, account_id, reason, ts, event_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(
          seq, event.eventId, event.type, key,
          condition.nodeId ?? null, condition.clientId ?? null, condition.accountId ?? null,
          condition.reason, at, JSON.stringify(event),
        );
        this.#db.prepare(
          `INSERT INTO fleet_incidents (incident_key, type, node_id, client_id, account_id, since, seq)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        ).run(key, condition.type, condition.nodeId ?? null, condition.clientId ?? null, condition.accountId ?? null, at, seq);
        activeKeys.add(key);
        published.push(event);
        seq += 1;
      }
      for (const [nodeId, signedIn] of Object.entries(signedInByNode)) {
        this.#db.prepare(
          `INSERT INTO fleet_login_state (node_id, signed_in) VALUES (?, ?)
           ON CONFLICT(node_id) DO UPDATE SET signed_in = excluded.signed_in`,
        ).run(nodeId, signedIn ? 1 : 0);
      }
      return published;
    });
  }

  #publishFleetHealth() {
    return this.#observeFleet(this.#buildFleetSnapshot());
  }

  /**
   * Fleet snapshot: healthy/drained/offline nodes with running jobs,
   * queued jobs with their reasons, and per-account quota counted once
   * per account. Reading a snapshot also observes fleet health, so a
   * transition that no heartbeat/sweep observed yet is still published
   * exactly once. No prompt, wake target, grant reference or credential
   * ever appears in the result.
   */
  async fleetSnapshot({ principal } = {}) {
    if (principal !== undefined) requirePrincipal(principal);
    const snapshot = this.#buildFleetSnapshot();
    this.#observeFleet(snapshot);
    return snapshot;
  }

  /** Alias for fleetSnapshot. */
  async getFleetSnapshot(options) { return this.fleetSnapshot(options); }

  /**
   * Deduplicated fleet health events after a cursor (`cursor` encoded
   * fleet cursor, a cursor object, or `afterSeq`). A reconnecting reader
   * resumes from its last cursor and loses no transition. Returns
   * `{ events, afterSeq, cursor }` with events ascending by seq.
   */
  async readFleetHealthEvents({ principal, cursor, afterSeq, limit } = {}) {
    if (principal !== undefined) requirePrincipal(principal);
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
      fail("validation", "limit must be a positive integer when present");
    }
    let from;
    if (cursor !== undefined && cursor !== null) {
      try {
        from = (typeof cursor === "string" ? parseFleetCursor(cursor) : createFleetCursor(cursor)).afterSeq;
      } catch (error) {
        if (error instanceof TypeError) fail("validation", error.message);
        throw error;
      }
    } else if (afterSeq !== undefined && afterSeq !== null) {
      if (!Number.isInteger(afterSeq) || afterSeq < 0) fail("validation", "afterSeq must be a non-negative integer");
      from = afterSeq;
    } else {
      from = 0;
    }
    const sql = limit !== undefined
      ? "SELECT event_json FROM fleet_health_events WHERE seq > ? ORDER BY seq ASC LIMIT ?"
      : "SELECT event_json FROM fleet_health_events WHERE seq > ? ORDER BY seq ASC";
    const rows = limit !== undefined
      ? this.#db.prepare(sql).all(from, limit)
      : this.#db.prepare(sql).all(from);
    const events = rows.map((r) => JSON.parse(r.event_json));
    const last = events.at(-1)?.seq ?? from;
    return {
      events,
      afterSeq: last,
      cursor: encodeFleetCursor(createFleetCursor({ afterSeq: last })),
    };
  }

  /** Alias for readFleetHealthEvents. */
  async fleetHealthEvents(options) { return this.readFleetHealthEvents(options); }

  // -- submit / status / list --------------------------------------------------

  /**
   * Submit a job through the one submit door (src/contract.js): only a
   * v2 job (`contractVersion "2.0.0"`) is accepted — validated against
   * the published v2 contract and expanded to the stored job, with the
   * owner/grant/account bindings carried on the record columns (never
   * on the job); a v1 job is rejected `invalid_job` naming the retired
   * contract version and nothing is stored. After the grant/deck check
   * passes, a job whose deck has no stored standing Deck key is refused
   * `deck_key_missing` and nothing is stored. Idempotent by
   * (owner, job id) — a repeat submit with the same owner and id returns
   * the first job with no second row. An optional opaque `wakeTarget`
   * is persisted as the record's wake-target column (default: the job's
   * `wakeTarget`, else `job-events:<id>`); supplying one on a
   * deduplicated submit retargets the job and any still-pending delivery.
   */
  async submit({ principal, job, grant, wakeTarget } = {}) {
    this.#sweepStaleInputFiles();
    const ownerId = requirePrincipal(principal);
    const effectiveGrant = grant ?? principal?.grant;
    if (wakeTarget !== undefined) this.#validateWakeTarget(wakeTarget);
    if (job === null || typeof job !== "object") fail("validation", "job must be an object");
    // The submit door: v2 validation/expansion (v1 is rejected there),
    // then the grant/deck check with today's messages. Everything after
    // this point reads the expanded internal job only.
    const door = prepareJobSubmission(job, {
      ownerId,
      grant: effectiveGrant ?? undefined,
      wakeTarget,
      now: this.#now,
      host: this.#dispatcherHost,
    });
    if (!door.ok) fail(door.code, door.message);
    // Grant/deck authorization has passed (the door above). Runner must
    // hold a standing Deck key for the job's deck before anything is
    // stored: a new deck, or one whose key was never issued, fails here
    // with `deck_key_missing` instead of starting a job that would die
    // at Deck's pre-launch bind check. Presence only — no check of the
    // key against Deck happens at submit.
    this.#requireDeckKey(door.job.deckId);
    job = door.job;
    wakeTarget = door.wakeTarget;
    const grantId = door.grantId ?? null;
    const accountId = door.accountId ?? ownerId;
    // Shared worker-deck policy (NOT-1485): the caller is derived from
    // the grant registration (bound caller first) inside the admission
    // transaction below, so the enforcement decision and the job write
    // read the same policy state and commit together; the caller id is
    // persisted on the record so the claim path can recheck current
    // policy for queued work.
    let createdEvent = null;
    const record = this.#tx(() => {
      const existing = this.#db.prepare(
        "SELECT * FROM jobs WHERE owner_id = ? AND idempotency_key = ?",
      ).get(ownerId, job.id);
      if (existing) {
        if (wakeTarget !== undefined) {
          const row = { ...existing };
          this.#applyWakeTarget(row, wakeTarget);
          this.#persistJob(row);
          return this.#record(row, { deduplicated: true });
        }
        return this.#record(existing, { deduplicated: true });
      }

      // Shared worker-deck policy, checked in this admission transaction
      // against the *current* policy (NOT-1485): a stale grant that still
      // lists the target deck cannot admit work the caller no longer
      // approves, and a missing row for an enforced caller fails closed.
      // Grant membership was already checked by the submit door; this is
      // the intersection with current caller policy. The context itself
      // is derived here, inside the transaction: deciding enforcement
      // from row/migration state read before the transaction could admit
      // a job unenforced (caller_deck_id null, never rechecked at claim)
      // when a policy row lands in between.
      const policyContext = this.#workerDeckContext(effectiveGrant, ownerId);
      const admittedCallerId = policyContext.enforced ? policyContext.callerId : null;
      if (policyContext.enforced) {
        this.#requireWorkerDeckApproved(policyContext.callerId, job.deckId);
      }

      // Input files (NOT-1456): every declared file must already be held
      // complete for this same owner with the same sha256 and sizeBytes,
      // or the submit is refused `input_file_missing` naming the path and
      // no job row is written (the transaction rolls back).
      if (Array.isArray(job.inputFiles) && job.inputFiles.length > 0) {
        for (const file of job.inputFiles) {
          const staged = this.#stagedInputFile(ownerId, file.sha256);
          if (!staged || staged.complete !== 1 || staged.size_bytes !== file.sizeBytes
            || !existsSync(this.#inputFinalPath(file.sha256))) {
            fail(
              "input_file_missing",
              `input_file_missing: input file ${file.path} (${file.sha256}) has not been staged by owner ${ownerId} with sizeBytes ${file.sizeBytes}`,
            );
          }
        }
      }

      // The one eligibility rule at submit: verdicts against every
      // enrolled (non-removed) node. When every node answers `never`
      // the submit is rejected `unschedulable` with per-node reasons
      // and nothing is stored (a deduplicated resubmit above returns
      // the existing job regardless of later changes). With no enrolled
      // nodes an unqualified (or legacy tool:browser) job queues as
      // waiting for enrolment, but a job declaring measured
      // requirements is `blocked` on the missing capability alone and
      // refuses immediately naming it (NOT-1834).
      const nodes = this.#nodeRecords();
      const pinnedId = pinnedNodeIdOf(job);
      if (pinnedId !== null) {
        // Runner is the only authority on node names (NOT-1806): a pin
        // naming no enrolled node (never enrolled, or removed) is
        // refused by name, listing the enrolled ids, and stores nothing.
        const enrolledIds = nodes.map((n) => n.nodeId);
        if (!enrolledIds.includes(pinnedId)) {
          fail(
            "unschedulable",
            `unschedulable: node ${pinnedId} is not an enrolled node (enrolled nodes: ${enrolledIds.join(", ") || "none"})`,
          );
        }
      }
      const aggregate = eligibilityAcrossNodes(job, nodes, this.#eligibilityOptions(nodes));
      if (aggregate.state === "blocked") {
        const pinnedVerdict = pinnedId !== null
          ? aggregate.verdicts.find((v) => v.nodeId === pinnedId) ?? null
          : null;
        fail(
          "unschedulable",
          pinnedId !== null && pinnedVerdict
            ? `unschedulable: ${pinnedVerdict.nodeId}: ${pinnedVerdict.reason}`
            : aggregate.verdicts.length > 0
              ? `unschedulable: ${aggregate.verdicts.map((v) => `${v.nodeId}: ${v.reason}`).join("; ")}`
              : `unschedulable: ${aggregate.reason.replace(/^blocked:\s*/, "")}`,
        );
      }
      const queuedReason = aggregate.reason;
      // A pin whose node is already offline/draining at submit starts
      // its 10-minute clock at submission (the sweep restarts it from
      // any later continuous drop it first observes).
      const pinnedVerdictAtSubmit = pinnedId !== null
        ? aggregate.verdicts.find((v) => v.nodeId === pinnedId) ?? null
        : null;
      const pinnedWaitSinceAtSubmit = pinnedVerdictAtSubmit !== null
        && pinnedVerdictAtSubmit.ok === false
        && pinnedVerdictAtSubmit.kind === "not_now"
        && /\b(offline|draining)\b/.test(pinnedVerdictAtSubmit.reason ?? "")
        ? this.#now()
        : null;

      const jobId = typeof job.id === "string" && job.id.length > 0 ? job.id : this.#generateId("job");
      if (this.#jobRow(jobId)) {
        fail("validation", `job id already exists under a different owner/key: ${jobId}`);
      }
      const at = this.#now();
      const row = {
        job_id: jobId,
        owner_id: ownerId,
        idempotency_key: job.id,
        grant_id: grantId,
        account_id: accountId,
        client_id: typeof job.clientId === "string" ? job.clientId : null,
        caller_deck_id: admittedCallerId,
        job_json: JSON.stringify(job),
        status: "queued",
        status_reason: queuedReason,
        // Null at submit: an accepted job is eligible or waiting, never
        // blocked (all-never submits are rejected above). The first
        // sweep that observes it blocked stamps blocked_since, so the
        // 10-minute expiry is measured from the transition to blocked,
        // not from submission.
        blocked_since: null,
        pinned_wait_since: pinnedWaitSinceAtSubmit,
        original_node_id: null,
        current_node_id: null,
        attempt_id: this.#generateId("attempt"),
        lease_id: null,
        lease_acquired_at: null,
        lease_expires_at: null,
        fencing_token: 1,
        next_seq: 1,
        wake_target_json: JSON.stringify(wakeTarget ?? job.wakeTarget ?? `job-events:${job.id}`),
        created_at: at,
        updated_at: at,
      };
      this.#db.prepare(
        `INSERT INTO jobs (job_id, owner_id, idempotency_key, grant_id, account_id, client_id, caller_deck_id, job_json, status, status_reason,
           original_node_id, current_node_id, attempt_id, lease_id, lease_acquired_at, lease_expires_at,
           fencing_token, next_seq, wake_target_json, created_at, updated_at, blocked_since, pinned_wait_since)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).run(row.job_id, row.owner_id, row.idempotency_key, row.grant_id, row.account_id, row.client_id, row.caller_deck_id, row.job_json, row.status, row.status_reason,
        null, null, row.attempt_id, null, null, null, row.fencing_token, 1, row.wake_target_json,
        row.created_at, row.updated_at, row.blocked_since, row.pinned_wait_since);
      createdEvent = this.#insertEvent(row, {
        kind: "status",
        status: "queued",
        reason: queuedReason,
        attemptId: row.attempt_id,
        nodeId: UNASSIGNED_NODE,
        fencingToken: row.fencing_token,
      });
      this.#persistJob(row);
      // Bind the verified staged files to the job in the same transaction.
      if (Array.isArray(job.inputFiles)) {
        const bind = this.#db.prepare(
          "INSERT INTO job_input_files (job_id, path, sha256, size_bytes, owner_id) VALUES (?, ?, ?, ?, ?)",
        );
        for (const file of job.inputFiles) {
          bind.run(jobId, file.path, file.sha256, file.sizeBytes, ownerId);
        }
      }
      return this.#record(row, { deduplicated: false, event: createdEvent });
    });
    if (createdEvent) this.#notify(record.jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(record.jobId));
    return record;
  }

  /**
   * Dry-run a submit through the same door as `submit` — validation, the
   * grant check and the deck check — without storing anything. Resolves
   * with `{ accept: true, jobId, contractVersion, eligibility }` or
   * `{ accept: false, code, message }` (the rejection `submit` would
   * throw with). `eligibility` is the same verdict submit applies:
   * `{ ok, state, reason, verdicts }` over every enrolled node.
   */
  async dryRunSubmit({ principal, job, grant, wakeTarget } = {}) {
    const ownerId = requirePrincipal(principal);
    const effectiveGrant = grant ?? principal?.grant;
    if (job === null || typeof job !== "object") {
      return { accept: false, code: "validation", message: "invalid job: job must be an object" };
    }
    const door = prepareJobSubmission(job, {
      ownerId,
      grant: effectiveGrant ?? undefined,
      wakeTarget,
      now: this.#now,
      host: this.#dispatcherHost,
    });
    if (!door.ok) return { accept: false, code: door.code, message: door.message };
    // Same order as submit: grant/deck authorization first (the door),
    // then the standing Deck key presence check — the dry-run verdict is
    // the verdict a real submit would get, and still stores nothing.
    if (!this.hasDeckKey(door.job.deckId)) {
      return { accept: false, code: DECK_KEY_MISSING_CODE, message: deckKeyMissingMessage(door.job.deckId) };
    }
    // Same shared worker-deck policy verdict a real admission applies in
    // its transaction (NOT-1485), read-only here.
    const policyContext = this.#workerDeckContext(effectiveGrant, ownerId);
    if (policyContext.enforced) {
      const verdict = workerDeckPolicyVerdict(this.#db, policyContext.callerId, door.job.deckId);
      if (!verdict.ok) return { accept: false, code: verdict.code, message: verdict.message };
    }
    if (Array.isArray(door.job.inputFiles)) {
      for (const file of door.job.inputFiles) {
        const staged = this.#stagedInputFile(ownerId, file.sha256);
        if (!staged || staged.complete !== 1 || staged.size_bytes !== file.sizeBytes
          || !existsSync(this.#inputFinalPath(file.sha256))) {
          return {
            accept: false,
            code: "input_file_missing",
            message: `input_file_missing: input file ${file.path} (${file.sha256}) has not been staged by owner ${ownerId} with sizeBytes ${file.sizeBytes}`,
          };
        }
      }
    }
    const dryRunNodes = this.#nodeRecords();
    const dryRunPinnedId = pinnedNodeIdOf(door.job);
    if (dryRunPinnedId !== null) {
      const enrolledIds = dryRunNodes.map((n) => n.nodeId);
      if (!enrolledIds.includes(dryRunPinnedId)) {
        return {
          accept: false,
          code: "unschedulable",
          message: `unschedulable: node ${dryRunPinnedId} is not an enrolled node (enrolled nodes: ${enrolledIds.join(", ") || "none"})`,
        };
      }
    }
    const aggregate = eligibilityAcrossNodes(door.job, dryRunNodes, this.#eligibilityOptions(dryRunNodes));
    return {
      accept: true,
      jobId: door.job.id,
      contractVersion: job.contractVersion ?? CONTRACT_VERSION,
      ownerId,
      grantId: door.grantId ?? null,
      eligibility: {
        ok: aggregate.state === "eligible",
        state: aggregate.state,
        reason: aggregate.reason,
        verdicts: aggregate.verdicts,
      },
    };
  }

  /**
   * Job + status snapshot for the owner; a different owner fails `forbidden`.
   * Pure read: no stale-input sweep, no blocked-expiry pass, and no
   * placement verdict computation — the queued reason comes from the
   * stored row the periodic sweep maintains (`expireStaleNodes`), so a
   * chatty poller cannot make a read re-evaluate the queue (NOT-1839).
   */
  async status({ principal, jobId } = {}) {
    const row = this.#requireJob(jobId);
    requireOwner(row, principal);
    return {
      ...this.#record(row, {}, { storedReason: true }),
      snapshot: this.#statusSnapshot(row, { storedReason: true }),
    };
  }

  /**
   * Owner-scoped list, oldest first; other owners' jobs are never included.
   * Pure read, like `status`: no sweep, no expiry pass and no placement
   * verdict computation; queued reasons are the stored sweep-maintained
   * `status_reason` values (NOT-1839).
   */
  async list({ principal, status } = {}) {
    const ownerId = requirePrincipal(principal);
    const sql = status
      ? "SELECT * FROM jobs WHERE owner_id = ? AND status = ? ORDER BY created_at ASC, job_id ASC"
      : "SELECT * FROM jobs WHERE owner_id = ? ORDER BY created_at ASC, job_id ASC";
    const rows = status ? this.#db.prepare(sql).all(ownerId, status) : this.#db.prepare(sql).all(ownerId);
    return rows.map((row) => ({
      ...this.#record(row, {}, { storedReason: true }),
      snapshot: this.#statusSnapshot(row, { storedReason: true }),
    }));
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
    let lastStatus = row0.status;
    for (;;) {
      // Shutdown woke this wait (see `close`): settle from the last
      // snapshot read instead of touching the closing database.
      if (this.#closed) {
        return { jobId, events: [], status: lastStatus, afterSeq: from, cursor: encodeCursor(createCursor({ jobId, afterSeq: from })) };
      }
      const row = this.#requireJob(jobId);
      lastStatus = row.status;
      // Re-check ownership on every iteration: an owner transfer landing
      // while this wait is parked wakes it (see transferOwnership), and
      // the former owner must fail here instead of reading the events or
      // terminal snapshot that woke the wait.
      requireOwner(row, principal);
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
        return this.#record(row, { deduplicated: false, event: appended });
    });
    this.#flushInputCleanup();
    if (appended) {
      this.#publishFleetHealth();
      this.#notify(jobId);
    }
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

  /**
   * Issue a single-use enrolment token bound to `nodeId`. The raw token is
   * returned exactly once; only its hash is stored. The token is consumed
   * by the first successful `enrolNodeWithToken` call and can never be
   * replayed (`enrolment_reused`), nor used after `expiresAt`
   * (`enrolment_expired`) or for a different node. Issuance is an
   * operator/trusted operation: the `handle` route requires an
   * authenticated principal, and a direct in-process caller that supplies
   * a `principal` is validated the same way (`unauthenticated`).
   */
  async createEnrolmentToken({ principal, nodeId, ttlMs = ENROLMENT_TOKEN_TTL_MS, peerId, expectedPeerId } = {}) {
    if (principal !== undefined) requirePrincipal(principal);
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) fail("validation", "ttlMs must be a positive finite number");
    const boundPeerId = peerId ?? expectedPeerId ?? null;
    if (boundPeerId !== null && (typeof boundPeerId !== "string" || boundPeerId.length === 0)) {
      fail("validation", "expected tailnet peer identity (peerId) must be a non-empty string when present");
    }
    const at = this.#now();
    const enrolmentToken = this.#generateSecret("enrol-token");
    const tokenId = this.#generateId("enrolment");
    const expiresAt = at + ttlMs;
    this.#tx(() => {
      this.#db.prepare(
        "INSERT INTO enrolment_tokens (token_hash, token_id, node_id, expires_at, used_at, created_at, peer_id) VALUES (?, ?, ?, ?, NULL, ?, ?)",
      ).run(this.#hashSecret(enrolmentToken), tokenId, nodeId, expiresAt, at, boundPeerId);
    });
    return { tokenId, nodeId, enrolmentToken, expiresAt, createdAt: at, peerId: boundPeerId };
  }

  /**
   * Consume a single-use enrolment token and register the pull node,
   * issuing an identity-bound credential (returned once, stored hashed).
   * Reusing the token, using an expired/wrong-node token, or enrolling a
   * nodeId that is already enrolled all fail without consuming anything
   * beyond the one successful consumption. A removed node may enrol
   * again under a fresh token.
   */
  async enrolNodeWithToken({
    enrolmentToken, nodeId, capabilities = [], labels = {}, os, kind,
    freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, peerId, mcpEndpoint,
    runtimeCapabilities, runnerVersion, headroom, nodeProfile,
  } = {}) {
    if (typeof enrolmentToken !== "string" || enrolmentToken.length === 0) {
      fail("validation", "enrolmentToken must be a non-empty string");
    }
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind, runtimeCapabilities, runnerVersion, headroom, nodeProfile });
    this.#requireRemoteEnrolment(kind, peerId, mcpEndpoint);
    const boundPeerId = kind === TAILNET_NODE_KIND ? peerId : null;
    const boundMcpEndpoint = kind === TAILNET_NODE_KIND ? mcpEndpoint : null;
    const safeRuntimeCapabilities = sanitizeRuntimeCapabilities(runtimeCapabilities);
    const safeNodeProfile = sanitizeNodeProfileReport(nodeProfile);
    const headroomJson = headroom ? JSON.stringify(projectHeadroomSample(headroom)) : null;
    const at = this.#now();
    const enrolCheck = validateNodeEnrol({
      contractVersion: CONTRACT_VERSION, nodeId, capabilities, labels, enrolledAt: at,
      ...(kind !== undefined ? { kind } : {}),
      ...(os !== undefined ? { os } : {}),
      ...(safeRuntimeCapabilities !== null ? { runtimeCapabilities: safeRuntimeCapabilities } : {}),
    });
    if (!enrolCheck.ok) fail("validation", `invalid enrol: ${enrolCheck.errors.join("; ")}`);
    const credential = this.#generateSecret("node-credential");
    const credentialHash = this.#hashSecret(credential);
    const snap = this.#snapshotColumns({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind });
    const enrolled = this.#tx(() => {
      const tokenHash = this.#hashSecret(enrolmentToken);
      const token = this.#db.prepare("SELECT * FROM enrolment_tokens WHERE token_hash = ?").get(tokenHash);
      if (!token) fail("enrolment_invalid", "unknown enrolment token");
      if (token.used_at !== null) fail("enrolment_reused", `enrolment token ${token.token_id} was already used; enrolment is single-use`);
      if (at >= token.expires_at) fail("enrolment_expired", `enrolment token ${token.token_id} expired at ${token.expires_at}`);
      if (token.node_id !== nodeId) {
        fail("enrolment_invalid", `enrolment token is bound to node ${token.node_id}, not ${nodeId}`);
      }
      // Remote enrolment requires a peer-bound token: an unbound token
      // (issued without `peerId`) must never enrol a tailnet-mac node,
      // or any peer holding it could bind the new credential to itself.
      // Local enrolment retains unbound tokens.
      if (kind === TAILNET_NODE_KIND && token.peer_id == null) {
        fail("enrolment_invalid", "tailnet-mac enrolment requires a peer-bound enrolment token (issued with the verified peer identity); an unbound token is refused");
      }
      if (token.peer_id != null && boundPeerId !== token.peer_id) {
        fail("enrolment_invalid", "enrolment token is bound to a different verified tailnet peer identity; replay from another identity is refused");
      }
      const existing = this.#nodeRow(nodeId);
      if (existing && (existing.state ?? "active") !== "removed") {
        fail("already_enrolled", `node ${nodeId} is already enrolled; remove it before enrolling again`);
      }
      const consumed = this.#db.prepare(
        "UPDATE enrolment_tokens SET used_at = ? WHERE token_hash = ? AND used_at IS NULL",
      ).run(at, tokenHash);
      if (consumed.changes !== 1) fail("enrolment_reused", `enrolment token ${token.token_id} was already used; enrolment is single-use`);
      if (existing) {
        this.#db.prepare(
          `UPDATE nodes SET capabilities_json = ?, labels_json = ?, kind = ?, os = ?,
             free_cpu = ?, free_ram_mb = ?, free_slots = ?, load = ?, cli_login = ?, cli_account = ?,
             credential_hash = ?, peer_id = ?, mcp_endpoint = ?, runtime_capabilities_json = ?, runner_version = ?,
             headroom_json = ?, node_profile_json = ?,
             state = 'active', draining = 0, available = 1,
             enrolled_at = ?, heartbeat_at = ?
           WHERE node_id = ?`,
        ).run(JSON.stringify(capabilities), snap.labelsJson, snap.kind, snap.os,
          snap.freeCpu, snap.freeRamMb, snap.freeSlots, snap.load, snap.cliLogin, snap.cliAccount,
          credentialHash, boundPeerId, boundMcpEndpoint,
          safeRuntimeCapabilities ? JSON.stringify(safeRuntimeCapabilities) : null, runnerVersion ?? null, headroomJson,
          safeNodeProfile ? JSON.stringify(safeNodeProfile) : null, at, at, nodeId);
      } else {
        this.#db.prepare(
          `INSERT INTO nodes (node_id, capabilities_json, available,
             enrolled_at, heartbeat_at, credential_hash, state, kind, labels_json, os,
             free_cpu, free_ram_mb, free_slots, load, cli_login, cli_account, peer_id, mcp_endpoint,
             runtime_capabilities_json, runner_version, headroom_json, node_profile_json)
           VALUES (?, ?, 1, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(nodeId, JSON.stringify(capabilities), at, at, credentialHash, snap.kind,
          snap.labelsJson, snap.os, snap.freeCpu, snap.freeRamMb, snap.freeSlots, snap.load,
          snap.cliLogin, snap.cliAccount, boundPeerId, boundMcpEndpoint,
          safeRuntimeCapabilities ? JSON.stringify(safeRuntimeCapabilities) : null, runnerVersion ?? null, headroomJson,
          safeNodeProfile ? JSON.stringify(safeNodeProfile) : null);
      }
      return { ...this.#nodeRecord(this.#requireNodeRow(nodeId)), credential };
    });
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return enrolled;
  }

  /**
   * Legacy credential-less enrolment (pre-registration callers). Upserts
   * the node row and stores any snapshot fields supplied. A removed node
   * cannot be resurrected this way — it must enrol again with a fresh
   * single-use token (`unauthorized`). New pull nodes should use
   * `createEnrolmentToken` + `enrolNodeWithToken` instead.
   */
  async enrollNode({ nodeId, capabilities = [], labels, os, kind, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, peerId, mcpEndpoint, runtimeCapabilities, runnerVersion, headroom, nodeProfile } = {}) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind, runtimeCapabilities, runnerVersion, headroom, nodeProfile });
    this.#requireRemoteEnrolment(kind, peerId, mcpEndpoint);
    const safeRuntimeCapabilities = sanitizeRuntimeCapabilities(runtimeCapabilities);
    const safeNodeProfile = sanitizeNodeProfileReport(nodeProfile);
    const at = this.#now();
    this.#tx(() => {
      const existing = this.#nodeRow(nodeId);
      if (existing && (existing.state ?? "active") === "removed") {
        fail("unauthorized", `node ${nodeId} has been removed; enrol again with a fresh enrolment token`);
      }
      const snap = this.#snapshotColumns({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind });
      const headroomJson = headroom ? JSON.stringify(projectHeadroomSample(headroom)) : null;
      this.#db.prepare(
        `INSERT INTO nodes (node_id, capabilities_json, available, enrolled_at, heartbeat_at,
           state, kind, labels_json, os, free_cpu, free_ram_mb, free_slots, load, cli_login, cli_account, peer_id, mcp_endpoint, runtime_capabilities_json, runner_version, headroom_json, node_profile_json)
         VALUES (?, ?, 1, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(node_id) DO UPDATE SET capabilities_json = excluded.capabilities_json,
           available = 1, state = 'active', draining = 0,
           heartbeat_at = excluded.heartbeat_at,
           kind = excluded.kind, labels_json = excluded.labels_json, os = excluded.os,
           free_cpu = excluded.free_cpu, free_ram_mb = excluded.free_ram_mb,
           free_slots = excluded.free_slots, load = excluded.load,
           cli_login = excluded.cli_login, cli_account = excluded.cli_account,
           peer_id = excluded.peer_id, mcp_endpoint = excluded.mcp_endpoint,
           runner_version = excluded.runner_version,
           headroom_json = excluded.headroom_json,
           node_profile_json = excluded.node_profile_json,
           runtime_capabilities_json = excluded.runtime_capabilities_json`,
      ).run(nodeId, JSON.stringify(capabilities), at, at, snap.kind,
        snap.labelsJson ?? "{}", snap.os, snap.freeCpu, snap.freeRamMb, snap.freeSlots,
        snap.load, snap.cliLogin, snap.cliAccount,
        kind === TAILNET_NODE_KIND ? peerId : null,
        kind === TAILNET_NODE_KIND ? mcpEndpoint : null,
        safeRuntimeCapabilities ? JSON.stringify(safeRuntimeCapabilities) : null, runnerVersion ?? null, headroomJson,
        safeNodeProfile ? JSON.stringify(safeNodeProfile) : null);
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    // Enrolment is a recovery observation for a returning node.
    const enrolled = this.#nodeRecord(this.#requireNodeRow(nodeId));
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return enrolled;
  }

  /** Node record including lifecycle state and last heartbeat snapshot. */
  async getNode({ nodeId } = {}) {
    return this.#nodeRecord(this.#requireNodeRow(nodeId));
  }

  /** All node records, oldest enrolment first. */
  async listNodes() {
    return this.#db.prepare("SELECT * FROM nodes ORDER BY enrolled_at ASC, node_id ASC")
      .all().map((row) => this.#nodeRecord(row));
  }

  async setNodeAvailable(nodeId, available) {
    const row = this.#requireNodeRow(nodeId);
    if ((row.state ?? "active") === "removed") {
      fail("unauthorized", `node ${nodeId} has been removed; its credential no longer authorizes any call`);
    }
    if (available) {
      // Explicit reactivation also clears any drain.
      this.#db.prepare("UPDATE nodes SET available = 1, state = 'active', draining = 0 WHERE node_id = ?").run(nodeId);
    } else if (!this.#isDraining(row)) {
      this.#db.prepare("UPDATE nodes SET available = 0, state = 'offline' WHERE node_id = ?").run(nodeId);
    } else {
      this.#db.prepare("UPDATE nodes SET available = 0 WHERE node_id = ?").run(nodeId);
    }
    const current = this.#requireNodeRow(nodeId);
    // Availability/drain transitions are observations for the pinned
    // offline timer (NOT-1806): stamp or clear it at the transition.
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return { nodeId, available: Boolean(available), state: current.state ?? "active", draining: this.#isDraining(current) };
  }

  /**
   * Drain a node: it accepts no new claims (`node_unavailable`) while its
   * current fence — running jobs under unexpired leases — finishes
   * normally. Heartbeats keep working and do not clear the drain, and
   * neither does the node going offline and heartbeating back: the drain
   * persists until `undrainNode` (or reactivation/removal/re-enrolment).
   */
  async drainNode({ nodeId, credential, peerId } = {}) {
    return this.#drainNodeInternal(nodeId, (row) => this.#checkNodeCredential(row, credential, peerId));
  }

  /**
   * Admin drain: the same state change as `drainNode`, authorized by the
   * trusted caller instead of the node's credential — the HTTP layer
   * authenticates the dispatcher admin token before calling this, so an
   * operator on the dispatcher host can drain a named remote node whose
   * credential lives only on that node. A removed node stays refused.
   */
  async adminDrainNode({ nodeId } = {}) {
    return this.#drainNodeInternal(nodeId, (row) => this.#requireNotRemoved(row));
  }

  #requireNotRemoved(row) {
    if ((row.state ?? "active") === "removed") {
      fail("unauthorized", `node ${row.node_id} has been removed; its credential no longer authorizes any call`);
    }
  }

  #drainNodeInternal(nodeId, authorize) {
    const out = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      authorize(row);
      this.#db.prepare("UPDATE nodes SET state = 'draining', available = 0, draining = 1 WHERE node_id = ?").run(nodeId);
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return out;
  }

  /**
   * Explicitly clear a node's drain. A node drained while online returns
   * to `active`/available; a node currently `offline` stays offline (its
   * next heartbeat revives it as active) but accepts claims again once
   * online.
   */
  async undrainNode({ nodeId, credential, peerId } = {}) {
    return this.#undrainNodeInternal(nodeId, (row) => this.#checkNodeCredential(row, credential, peerId));
  }

  /** Admin undrain: `undrainNode` authorized by the admin token instead. */
  async adminUndrainNode({ nodeId } = {}) {
    return this.#undrainNodeInternal(nodeId, (row) => this.#requireNotRemoved(row));
  }

  #undrainNodeInternal(nodeId, authorize) {
    const out = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      authorize(row);
      if ((row.state ?? "active") === "draining") {
        this.#db.prepare("UPDATE nodes SET state = 'active', available = 1, draining = 0 WHERE node_id = ?").run(nodeId);
      } else {
        this.#db.prepare("UPDATE nodes SET draining = 0 WHERE node_id = ?").run(nodeId);
      }
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return out;
  }

  /**
   * Remove a node: revokes its credential (later heartbeat/claim calls
   * fail `unauthorized`, even with the former credential) and marks its
   * running jobs `lost` exactly once. The node may enrol again later
   * under a fresh single-use token.
   *
   * Self-removal is authorized by the node's own credential and keeps its
   * long-standing behaviour (running jobs are lost). Admin retirement
   * (`adminRetireNode`) shares this transition but is authorized by the
   * trusted caller instead, refuses a busy node unless `force` is set,
   * is idempotent on an already-removed node, and writes a durable
   * audit event in the same transaction as the transition.
   */
  async removeNode({ nodeId, credential, peerId } = {}) {
    return this.#removeNodeInternal(nodeId, (row) => this.#checkNodeCredential(row, credential, peerId), {});
  }

  /**
   * Admin retire: remove a named node without its credential — the
   * HTTP layer authenticates the dispatcher admin token before calling
   * this, so an operator on the dispatcher host can retire a node that
   * is offline (its credential lives only on the dead node). A node
   * with running jobs is refused (`node_busy`, naming them) unless
   * `force` is true; with force its running jobs are marked `lost`
   * exactly once, on that node only. Retiring an already-removed node
   * succeeds idempotently (`alreadyRemoved: true`, no new jobs lost,
   * no duplicate audit event or fleet count). The removed row is
   * retained for counting/audit; only its credential and peer binding
   * are cleared.
   */
  async adminRetireNode({ nodeId, force = false } = {}) {
    if (force !== undefined && typeof force !== "boolean") {
      fail("validation", "force must be a boolean when present");
    }
    return this.#removeNodeInternal(nodeId, () => {}, { force: force === true, requireForce: true, audit: true });
  }

  /** Alias for `adminRetireNode`. */
  async adminRemoveNode(options = {}) {
    return this.adminRetireNode(options);
  }

  #removeNodeInternal(nodeId, authorize, { force = false, requireForce = false, audit = false } = {}) {
    const lostJobIds = [];
    let auditEvent = null;
    const record = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      authorize(row);
      if ((row.state ?? "active") === "removed" && audit) {
        // Idempotent admin repeat: the row is retained and already
        // counted once; no second transition, lost jobs or audit event.
        return { ...this.#nodeRecord(this.#requireNodeRow(nodeId)), alreadyRemoved: true, force, lostJobIds: [] };
      }
      const running = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'running' AND current_node_id = ? ORDER BY created_at ASC, job_id ASC",
      ).all(nodeId);
      if (requireForce && !force && running.length > 0) {
        fail("node_busy", `node ${nodeId} has ${running.length} running job(s): ${running.map((job) => job.job_id).join(", ")}; re-run with --force to retire it and mark them lost`);
      }
      for (const candidate of running) {
        const jobRow = { ...candidate };
        if (this.#markJobLostTx(jobRow, "node removed")) lostJobIds.push(jobRow.job_id);
      }
      this.#db.prepare(
        "UPDATE nodes SET state = 'removed', available = 0, draining = 0, credential_hash = NULL, peer_id = NULL, mcp_endpoint = NULL WHERE node_id = ?",
      ).run(nodeId);
      if (audit) {
        // Durable audit in the same transaction as the transition:
        // target, admin action, time, force flag and outcome only —
        // never a credential, token or any other secret.
        const ts = this.#now();
        const seq = this.#db.prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM admin_audit_events").get().max_seq + 1;
        auditEvent = {
          seq,
          eventId: this.#generateId("admin-audit"),
          ts,
          action: "admin_retire_node",
          nodeId,
          force,
          outcome: "removed",
          lostJobIds: [...lostJobIds],
          lostJobCount: lostJobIds.length,
        };
        this.#db.prepare(
          `INSERT INTO admin_audit_events
             (seq, event_id, ts, action, node_id, force, outcome, lost_job_count, event_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(seq, auditEvent.eventId, ts, auditEvent.action, nodeId, force ? 1 : 0, auditEvent.outcome, lostJobIds.length, JSON.stringify(auditEvent));
      }
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    this.#flushInputCleanup();
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    for (const jobId of lostJobIds) this.#notify(jobId);
    if (audit) {
      return {
        ...record,
        removed: true,
        force,
        alreadyRemoved: record.alreadyRemoved === true,
        ...(auditEvent ? { auditSeq: auditEvent.seq, auditEventId: auditEvent.eventId } : {}),
        lostJobIds: record.lostJobIds ?? lostJobIds,
      };
    }
    return { ...record, lostJobIds };
  }

  /**
   * Durable admin audit events (currently node retirements), oldest
   * first. Each event identifies its target node, the admin action,
   * its time, the force flag and the outcome, and never carries a
   * secret. Optionally filter by `nodeId`.
   */
  async listAdminAuditEvents({ nodeId } = {}) {
    const rows = nodeId === undefined
      ? this.#db.prepare("SELECT event_json FROM admin_audit_events ORDER BY seq ASC").all()
      : this.#db.prepare("SELECT event_json FROM admin_audit_events WHERE node_id = ? ORDER BY seq ASC").all(nodeId);
    return rows.map((row) => JSON.parse(row.event_json));
  }

  /** Alias for `listAdminAuditEvents`. */
  async adminAuditEvents(options = {}) {
    return this.listAdminAuditEvents(options);
  }

  /**
   * Record a pull-node heartbeat: OS, labels, free CPU/RAM/slots, load,
   * CLI login/account when supplied (partial snapshots merge
   * into the stored record). Renews the lease (`now + leaseMs`) of each
   * reported running job still held unexpired by this node; an already
   * expired lease is never resurrected (except a pre-restart lease in
   * the restart-grace window after a dispatcher restart, NOT-1844). A heartbeat revives an offline
   * node to active (lost jobs stay lost) but never clears a drain: a
   * drained node that went offline heartbeats back to `draining`.
   */
  async heartbeatNode({
    nodeId, credential, peerId, runningJobIds = [], os, labels, freeCpu, freeRamMb,
    freeSlots, load, cliLogin, cliAccount, ts, runtimeCapabilities, runnerVersion, headroom, nodeProfile,
  } = {}) {
    if (ts !== undefined && !Number.isFinite(ts)) fail("validation", "ts must be a finite number when present");
    if (!Array.isArray(runningJobIds) || runningJobIds.some((v) => typeof v !== "string" || v.length === 0)) {
      fail("validation", "runningJobIds must be an array of non-empty strings");
    }
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, runtimeCapabilities, runnerVersion, headroom, nodeProfile });
    const at = this.#now();
    const record = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
      const state = this.#isDraining(row) ? "draining" : "active";
      const available = state === "draining" ? 0 : 1;
      const sets = ["state = ?", "available = ?", "heartbeat_at = ?"];
      const params = [state, available, at];
      const put = (column, value) => {
        if (value !== undefined) { sets.push(`${column} = ?`); params.push(value); }
      };
      put("os", os);
      if (labels !== undefined) { sets.push("labels_json = ?"); params.push(JSON.stringify(labels)); }
      put("free_cpu", freeCpu);
      put("free_ram_mb", freeRamMb);
      put("free_slots", freeSlots);
      put("load", load);
      put("cli_login", cliLogin);
      put("cli_account", cliAccount);
      put("runner_version", runnerVersion);
      if (headroom !== undefined) {
        sets.push("headroom_json = ?");
        params.push(headroom === null ? null : JSON.stringify(projectHeadroomSample(headroom)));
      }
      if (runtimeCapabilities !== undefined) {
        // Refresh the reported capability view (sanitized: booleans and
        // provider names only); an explicit null clears it. A stored
        // launch-auth mark is NOT resurrected here: the still-running
        // node re-reports its own mark on every heartbeat (the node
        // service's applyAuthFailures), while a restarted node — its
        // in-memory mark gone, saved credential reused — reports its
        // fresh probe, and that `yes` must clear the stored mark.
        sets.push("runtime_capabilities_json = ?");
        const safe = runtimeCapabilities === null
          ? null
          : sanitizeRuntimeCapabilities(runtimeCapabilities);
        params.push(safe ? JSON.stringify(safe) : null);
      }
      if (nodeProfile !== undefined) {
        sets.push("node_profile_json = ?");
        const safe = nodeProfile === null ? null : sanitizeNodeProfileReport(nodeProfile);
        params.push(safe ? JSON.stringify(safe) : null);
      }
      params.push(nodeId);
      this.#db.prepare(`UPDATE nodes SET ${sets.join(", ")} WHERE node_id = ?`).run(...params);
      const renewedJobIds = [];
      for (const jobId of runningJobIds) {
        const job = this.#db.prepare("SELECT * FROM jobs WHERE job_id = ?").get(jobId);
        if (!job) continue;
        if (job.current_node_id !== nodeId || job.status !== "running") continue;
        if (job.lease_id == null || job.lease_expires_at == null) continue;
        // An expired lease is never resurrected — except a lease
        // inside the dispatcher-unavailable grace window, whose
        // current term began before the grace anchor (NOT-1844
        // restart, NOT-1973 stall; see `#graceLease`).
        if (at >= job.lease_expires_at && !this.#graceLease(job.lease_expires_at, at)) continue;
        this.#db.prepare("UPDATE jobs SET lease_expires_at = ?, updated_at = ? WHERE job_id = ?")
          .run(at + this.#leaseMs, at, jobId);
        renewedJobIds.push(jobId);
      }
      return {
        ...this.#nodeRecord(this.#requireNodeRow(nodeId)),
        ts: at, runningJobIds: [...runningJobIds], renewedJobIds,
      };
    });
    // A heartbeat is a recovery observation: it rearms lost-node and
    // login incidents for this node (and publishes an expired login when
    // the heartbeat clears cliLogin), exactly once per incident. It also
    // observes blocked expiries under the fresh report.
    this.#expireBlockedJobs();
    this.#publishFleetHealth();
    return record;
  }

  /**
   * Expire stale leases without replay. A node with no heartbeat for
   * STALE_AFTER_MS (180s; the boundary itself counts) is marked offline,
   * and every running job it holds — plus any running job whose lease
   * has lapsed on a still-live node — is marked `lost` exactly once:
   * the fence is bumped, one terminal record is committed, partial logs
   * are retained, and the job is never requeued or auto-retried. A
   * repeat sweep appends nothing. For one stale window after this
   * dispatcher starts, downtime before the start does not count
   * (NOT-1844): no node is marked stale, and a lease whose current
   * term began before the start does not lose its job — a silent
   * node's jobs are lost by the first sweep at or after
   * start + STALE_AFTER_MS. The same grace follows a stall of the
   * running dispatcher (NOT-1973): when the gap since the previous
   * sweep exceeds one stale window, that pause was the dispatcher's,
   * not the nodes', so the resumed sweep anchors one fresh stale
   * window — no node is marked stale and no lease begun before the
   * anchor loses its job inside it, on either the stale-node or the
   * expired-lease path; a silent node's jobs are lost by the first
   * sweep at or after anchor + STALE_AFTER_MS.
   */
  async expireStaleNodes() {
    this.#sweepStaleInputFiles();
    const at = this.#now();
    // Stall grace (NOT-1973): a gap since the previous sweep longer
    // than one stale window means this dispatcher was not observing
    // during the gap, so node silence and lease lapses measured
    // across it are the dispatcher's pause, not the nodes'. Anchor
    // one fresh window at this resumed sweep. The first sweep ever
    // (`#lastSweepAt` null) anchors nothing: the restart grace at
    // `#startedAt` already covers downtime before it.
    if (this.#lastSweepAt != null && at - this.#lastSweepAt > STALE_AFTER_MS) {
      this.#stallGraceAt = at;
    }
    this.#lastSweepAt = at;
    const lostJobIds = [];
    const lostJobs = [];
    const offlineNodeIds = [];
    this.#tx(() => {
      const nodes = this.#db.prepare(
        "SELECT * FROM nodes WHERE state IN ('active', 'draining') ORDER BY node_id ASC",
      ).all();
      const stale = new Set();
      // Dispatcher-unavailable grace (NOT-1844 restart, NOT-1973
      // stall): inside one stale window after the grace anchor,
      // heartbeat age measured from before the anchor is time the
      // dispatcher could not sweep — the node could not renew
      // through it either — so no node goes stale yet. (A node first
      // seen after the anchor cannot be stale inside the window
      // anyway, so this changes nothing for a dispatcher that was
      // never unavailable.)
      const inGrace = at < this.#graceAnchorAt() + STALE_AFTER_MS;
      for (const node of nodes) {
        const lastSeen = node.heartbeat_at ?? node.enrolled_at;
        if (!inGrace && lastSeen != null && at - lastSeen >= STALE_AFTER_MS) {
          stale.add(node.node_id);
          // Only the derived state goes offline; a draining node's flag
          // is left set so the drain survives the offline/online cycle.
          this.#db.prepare("UPDATE nodes SET state = 'offline', available = 0 WHERE node_id = ?").run(node.node_id);
          offlineNodeIds.push(node.node_id);
        }
      }
      const running = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'running' ORDER BY created_at ASC, job_id ASC",
      ).all();
      for (const candidate of running) {
        const nodeStale = stale.has(candidate.current_node_id);
        const leaseExpired = candidate.lease_expires_at != null && at >= candidate.lease_expires_at
          && !this.#graceLease(candidate.lease_expires_at, at);
        if (!nodeStale && !leaseExpired) continue;
        const row = { ...candidate };
        const reason = nodeStale ? "node heartbeat expired" : "lease expired";
        if (this.#markJobLostTx(row, reason)) {
          lostJobIds.push(row.job_id);
          lostJobs.push(this.#record(row));
        }
      }
    });
    this.#flushInputCleanup();
    // Publish one node_lost event per newly offline node; repeating the
    // sweep while the node stays lost publishes nothing further. The
    // same sweep owns blocked-job expiry (the one timer).
    const blockedExpired = this.#expireBlockedJobs();
    this.#publishFleetHealth();
    for (const jobId of lostJobIds) this.#notify(jobId);
    return { at, expiredAt: at, offlineNodeIds, lostJobIds, lostJobs, blockedExpiredJobIds: blockedExpired };
  }

  /** Alias for expireStaleNodes. */
  async expireStaleLeases() { return this.expireStaleNodes(); }

  /**
   * Atomic claim hook: serialized on a promise chain + BEGIN IMMEDIATE.
   * Picks the oldest queued job the claiming node is eligible for and
   * is not beaten to by a less busy eligible rival (least-busy
   * assignment; see `#claimNextTx`). Records the original node on first
   * claim.
   */
  async claimNext({ nodeId, credential, peerId } = {}) {
    this.#sweepStaleInputFiles();
    const run = async () => {
      const out = this.#claimNextTx(nodeId, credential, peerId);
      // Starting work can consume the last of an account's quota: observe
      // so a newly capped account publishes exactly one event here.
      if (out) this.#publishFleetHealth();
      return out;
    };
    const result = this.#claimChain.then(run, run);
    this.#claimChain = result.catch(() => {});
    return result;
  }

  // Authoritative claim-node gate shared by the legacy and placed paths.
  #requireClaimableNode(nodeId, credential, peerId) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    const node = this.#requireNodeRow(nodeId);
    this.#checkNodeCredential(node, credential, peerId);
    if ((node.kind ?? DEFAULT_NODE_KIND) === TAILNET_NODE_KIND) {
      if (!this.#tailnet) {
        fail("node_unavailable", `node ${nodeId} is a remote tailnet node but this dispatcher has no tailnet bind configured`);
      }
      if (typeof node.mcp_endpoint !== "string" || node.mcp_endpoint.length === 0) {
        fail("node_unavailable", `node ${nodeId} has no configured worker MCP endpoint; remote claims fail closed`);
      }
    }
    if (this.#isDraining(node)) {
      fail("node_unavailable", `node ${nodeId} is draining; it accepts no new claims`);
    }
    if ((node.state ?? "active") === "offline") {
      fail("node_unavailable", `node ${nodeId} is offline; heartbeat to return before claiming`);
    }
    if (node.available !== 1) fail("node_unavailable", `node ${nodeId} is unavailable`);
    return node;
  }

  /** Alias for claimNext (outbound pull claim). */
  async claim(options) { return this.claimNext(options); }

  #claimNextTx(nodeId, credential, peerId) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    let appended = null;
    let claimOut = null;
    let deckKey = null;
    let repositoryCredential = null;
    const record = this.#tx(() => {
      const node = this.#requireClaimableNode(nodeId, credential, peerId);
      const capabilities = new Set(JSON.parse(node.capabilities_json));
      const candidates = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      const nodeRecord = this.#nodeRecord(node);
      // Headroom placement (NOT-1728): a job goes to the eligible node
      // with the lowest load per core, then more available memory,
      // then fewer running jobs, then the stable node ID — not to
      // whichever eligible node polls first, never by host, and at
      // any queue age (the former 30s elapsed-time bypass is gone: a
      // healthy VPS can win immediately, and an aged job still waits
      // for its least-loaded eligible peer). Eligibility (including
      // the headroom gate) decides who may take work at all; running
      // jobs are the `running` rows held by each node. A node with no
      // headroom sample ranks behind every sampled node.
      //
      // Linked-retry yield (NOT-1318): when the immediately preceding
      // attempt for the same owner/issue/role (see #linkedYieldNodeId)
      // ended in an infrastructure failure on some node, that node ranks
      // behind every other eligible node for this fresh attempt —
      // however busy they are — while the headroom ordering still
      // decides within each group. Eligibility stays authoritative: a
      // rival that is offline, draining, incompatible or affinity-
      // excluded never holds the job back, so the failed node claims
      // at once when no alternative qualifies, and at the yield-window
      // boundary when an alternative stays silent.
      const runningCounts = new Map();
      for (const countRow of this.#db.prepare(
        "SELECT current_node_id, COUNT(*) AS n FROM jobs WHERE status = 'running' AND current_node_id IS NOT NULL GROUP BY current_node_id",
      ).all()) {
        runningCounts.set(countRow.current_node_id, Number(countRow.n));
      }
      const runningCountOf = (id) => runningCounts.get(id) ?? 0;
      const claimantKeys = headroomRankKeys(nodeRecord, { runningJobCount: runningCountOf(nodeId) });
      const claimantBeatenBy = (other) =>
        compareHeadroomRank(
          headroomRankKeys(other, { runningJobCount: runningCountOf(other.nodeId) }),
          claimantKeys,
        ) < 0;
      const otherNodes = this.#nodeRecords().filter((record) => record.nodeId !== nodeId);
      const eligibilityOptions = this.#eligibilityOptions([nodeRecord, ...otherNodes]);
      for (const candidate of candidates) {
        const job = JSON.parse(candidate.job_json);
        // Shared worker-deck policy recheck at claim (NOT-1485): a job
        // admitted under a caller is claimed only while the caller's
        // *current* policy still approves its deck. A removal blocks the
        // queued job here (it stays queued, unclaimed); jobs already
        // running are never rechecked and finish under their fence. The
        // block is recorded as the job's status_reason (only when it
        // changes, so claim polls do not churn the row) so the leader can
        // tell a policy block from a capacity wait; a later re-approval
        // clears it and the job claims normally.
        if (candidate.caller_deck_id) {
          const verdict = workerDeckPolicyVerdict(this.#db, candidate.caller_deck_id, job?.deckId);
          if (!verdict.ok) {
            const blockedReason = `blocked: ${verdict.code}: ${verdict.message}`;
            if (candidate.status_reason !== blockedReason) {
              this.#db.prepare("UPDATE jobs SET status_reason = ? WHERE job_id = ?").run(blockedReason, candidate.job_id);
            }
            continue;
          }
          if (typeof candidate.status_reason === "string" && candidate.status_reason.startsWith("blocked: worker_deck_")) {
            this.#db.prepare("UPDATE jobs SET status_reason = NULL WHERE job_id = ?").run(candidate.job_id);
          }
        }
        // The one eligibility rule at claim: this node takes the oldest
        // queued job for which it answers ok (compatibility, host,
        // remote opt-in, runtime sign-in, Ember Meta key, resume
        // affinity, online/draining, headroom) and no better-ranked
        // eligible rival beats it to — at any queue age. The linked-
        // retry yield keeps its own window (see above).
        const claimJob = {
          ...job,
          originalNodeId: candidate.original_node_id
            ?? job.originalNodeId ?? job.affinityNodeId ?? job.resumeNodeId ?? undefined,
        };
        const verdict = eligibility(claimJob, nodeRecord, eligibilityOptions);
        if (!verdict.ok) continue;
        const yieldNodeId = this.#now() - candidate.created_at < CLAIM_YIELD_WINDOW_MS
          ? this.#linkedYieldNodeId(candidate, job)
          : null;
        const beaten = otherNodes.some((other) => {
          if (!eligibility(claimJob, other, eligibilityOptions).ok) return false;
          if (yieldNodeId !== null && nodeId === yieldNodeId && other.nodeId !== yieldNodeId) {
            return true;
          }
          if (yieldNodeId !== null && other.nodeId === yieldNodeId) return false;
          return claimantBeatenBy(other);
        });
        if (beaten) continue;
        const row = { ...candidate };
        row.fencing_token += 1;
        row.attempt_id = this.#generateId("attempt");
        row.lease_id = this.#generateId("lease");
        const at = this.#now();
        row.lease_acquired_at = at;
        row.lease_expires_at = at + this.#leaseMs;
        row.current_node_id = nodeId;
        row.original_node_id = row.original_node_id ?? nodeId;
        row.pinned_wait_since = null;
        row.status = "running";
        row.status_reason = null;
        appended = this.#insertEvent(row, {
          kind: "status", status: "running",
          attemptId: row.attempt_id, nodeId, fencingToken: row.fencing_token,
        });
        this.#persistJob(row);
        const lease = createLeaseFence({
          leaseId: row.lease_id, jobId: row.job_id, nodeId,
          fencingToken: row.fencing_token,
          acquiredAt: row.lease_acquired_at, expiresAt: row.lease_expires_at,
        }, { now: this.#now });
        const enrol = {
          contractVersion: CONTRACT_VERSION, nodeId,
          capabilities: [...capabilities],
          labels: JSON.parse(node.labels_json ?? "{}"), enrolledAt: node.enrolled_at,
        };
        claimOut = createClaim({
          claimId: this.#generateId("claim"), nodeId, jobId: row.job_id,
          lease,
        }, { job, node: enrol, now: this.#now });
        // The job's standing Deck key rides the claim to this
        // authenticated node only: it is never added to the stored
        // job, events, status/list/wait snapshots or the admin
        // job-status answer (all built from the row/record above,
        // which carry no key), and it is read fresh here so a
        // `deck-key set` replacement applies to the next claim.
        deckKey = this.#deckKeyFor(job?.deckId);
        // The one operator repository credential matching this job's
        // repository (exact `owner/repo` before `owner/*`) rides the
        // claim the same way, to this authenticated node only: it is
        // never added to the stored job, events, status/list/wait
        // snapshots or the admin job-status answer, and it is read
        // fresh here so a `repository-credential set` replacement
        // applies to the next claim. No match means no field at all,
        // and the node keeps its own login for the clone.
        repositoryCredential = this.#repositoryCredentialFor(job);
        return this.#record(row);
      }
      return null;
    });
    if (!record) return null;
    if (appended) this.#notify(record.jobId);
    return {
      ...record,
      claim: claimOut,
      lease: claimOut.lease,
      snapshot: this.#statusSnapshot(this.#requireJob(record.jobId)),
      ...(deckKey ? { deckKey } : {}),
      ...(repositoryCredential ? { repositoryCredential } : {}),
    };
  }

  // -- worker write hooks (fenced) ----------------------------------------------

  async appendLog({ jobId, nodeId, credential, peerId, attemptId, fencingToken, stream, text } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, credential, peerId, (row) =>
      this.#insertEvent(row, { kind: "log", stream, text, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
  }

  async appendArtifact({ jobId, nodeId, credential, peerId, attemptId, fencingToken, artifactRef, mediaType, sizeBytes } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, credential, peerId, (row) =>
      this.#insertEvent(row, { kind: "artifact", artifactRef, mediaType, sizeBytes, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
  }

  /**
   * Stage one piece of an input file for the authenticated owner
   * (NOT-1456). Authenticated exactly like submit: the owner comes from
   * the principal (a supplied grant is validated), never from the piece.
   * Each call carries at most INPUT_FILE_CHUNK_BYTES raw bytes; `offset`
   * must equal the bytes already held for that owner + sha256, and
   * repeating the last accepted piece is a no-op. On the final piece the
   * held bytes are size- and SHA-256-checked: a mismatch discards the
   * file with `input_file_integrity_mismatch`. A file already held
   * complete for the owner returns at once, without its bytes.
   */
  async stageInputFile({ principal, ownerId: ownerIdArg, grant, auth, sha256, sizeBytes, offset, dataBase64 } = {}) {
    this.#sweepStaleInputFiles();
    const ownerId = principalOwnerId(principal)
      ?? (typeof ownerIdArg === "string" && ownerIdArg.length > 0 ? ownerIdArg : null)
      ?? (typeof auth?.ownerId === "string" && auth.ownerId.length > 0 ? auth.ownerId : null);
    if (!ownerId) fail("unauthenticated", "an authenticated principal with an owner id is required");
    if (grant !== undefined && grant !== null) {
      const grantCheck = validateGrant(grant, { now: this.#now });
      if (!grantCheck.ok) fail("owner_unauthorized", "owner grant rejected");
    }
    if (typeof sha256 !== "string" || !/^[0-9a-f]{64}$/.test(sha256)) {
      fail("validation", "sha256 must be 64 lower-case hex characters");
    }
    if (!Number.isInteger(sizeBytes) || sizeBytes < 1 || sizeBytes > INPUT_FILE_MAX_BYTES) {
      fail("validation", `sizeBytes must be an integer from 1 to ${INPUT_FILE_MAX_BYTES}`);
    }
    if (!Number.isInteger(offset) || offset < 0) {
      fail("validation", "offset must be a non-negative integer");
    }
    let bytes = Buffer.alloc(0);
    if (dataBase64 !== undefined && dataBase64 !== null) {
      if (typeof dataBase64 !== "string") fail("validation", "dataBase64 must be a base64 string");
      bytes = Buffer.from(dataBase64, "base64");
      if (bytes.length > 0 && bytes.toString("base64").replace(/=+$/, "") !== dataBase64.replace(/=+$/, "")) {
        fail("validation", "dataBase64 is not well-formed base64");
      }
    }
    if (bytes.length > INPUT_FILE_CHUNK_BYTES) {
      fail("validation", `input file piece is ${bytes.length} bytes, over the ${INPUT_FILE_CHUNK_BYTES}-byte per-call limit`);
    }

    let row = this.#stagedInputFile(ownerId, sha256);
    if (row?.complete === 1) {
      if (row.size_bytes !== sizeBytes) {
        fail("validation", `input file ${sha256} is already staged by owner ${ownerId} with sizeBytes ${row.size_bytes}, not ${sizeBytes}`);
      }
      return {
        sha256, sizeBytes: row.size_bytes,
        heldBytes: row.size_bytes, bytesHeld: row.size_bytes,
        offset: row.size_bytes, complete: true, eof: true,
        deduplicated: true, staged: true,
      };
    }

    const partPath = this.#inputStagingPath(ownerId, sha256);
    if (!row) {
      if (offset !== 0) {
        fail("input_file_offset_mismatch", `input_file_offset_mismatch: expected offset 0 for input file ${sha256}, got ${offset}`);
      }
      if (bytes.length === 0) fail("validation", "dataBase64 must be a non-empty base64 string for the first input file piece");
      mkdirSync(join(this.#inputFilesDir, ".staging"), { recursive: true, mode: 0o700 });
      writeFileSync(partPath, Buffer.alloc(0), { mode: 0o600 });
      const at = this.#now();
      this.#db.prepare(
        "INSERT INTO staged_input_files (owner_id, sha256, size_bytes, held_bytes, complete, staged_at, last_offset, last_length, last_sha256) VALUES (?, ?, ?, 0, 0, ?, NULL, NULL, NULL)",
      ).run(ownerId, sha256, sizeBytes, at);
      row = this.#stagedInputFile(ownerId, sha256);
    }
    if (row.size_bytes !== sizeBytes) {
      fail("validation", `input file ${sha256} is being staged by owner ${ownerId} with sizeBytes ${row.size_bytes}, not ${sizeBytes}`);
    }

    const pieceSha = createHash("sha256").update(bytes).digest("hex");
    let heldBytes = row.held_bytes;
    if (offset === row.held_bytes) {
      if (bytes.length === 0) fail("validation", "dataBase64 must be a non-empty base64 string");
      if (row.held_bytes + bytes.length > sizeBytes) {
        fail("validation", `input file piece at offset ${offset} exceeds the declared sizeBytes ${sizeBytes} for input file ${sha256}`);
      }
      appendFileSync(partPath, bytes);
      heldBytes = row.held_bytes + bytes.length;
      this.#db.prepare(
        "UPDATE staged_input_files SET held_bytes = ?, last_offset = ?, last_length = ?, last_sha256 = ? WHERE owner_id = ? AND sha256 = ?",
      ).run(heldBytes, offset, bytes.length, pieceSha, ownerId, sha256);
    } else if (
      row.last_offset !== null && offset === row.last_offset
      && bytes.length === row.last_length && pieceSha === row.last_sha256
    ) {
      return {
        sha256, sizeBytes,
        heldBytes: row.held_bytes, bytesHeld: row.held_bytes,
        offset: row.held_bytes, complete: false, eof: false,
        deduplicated: true, staged: false,
      };
    } else {
      fail(
        "input_file_offset_mismatch",
        `input_file_offset_mismatch: expected offset ${row.held_bytes} for input file ${sha256}, got ${offset}`,
      );
    }

    if (heldBytes === sizeBytes) {
      const content = readFileSync(partPath);
      const actualSha = createHash("sha256").update(content).digest("hex");
      if (content.length !== sizeBytes || actualSha !== sha256) {
        this.#db.prepare(
          "DELETE FROM staged_input_files WHERE owner_id = ? AND sha256 = ?",
        ).run(ownerId, sha256);
        try { rmSync(partPath, { force: true }); } catch { /* best effort */ }
        fail(
          "input_file_integrity_mismatch",
          `input_file_integrity_mismatch: staged bytes for input file ${sha256} do not match the declared sha256/sizeBytes; the file was discarded`,
        );
      }
      const finalPath = this.#inputFinalPath(sha256);
      try { rmSync(finalPath, { force: true }); } catch { /* replaced below */ }
      renameSync(partPath, finalPath);
      this.#db.prepare(
        "UPDATE staged_input_files SET complete = 1, held_bytes = ? WHERE owner_id = ? AND sha256 = ?",
      ).run(sizeBytes, ownerId, sha256);
      return {
        sha256, sizeBytes,
        heldBytes: sizeBytes, bytesHeld: sizeBytes,
        offset: sizeBytes, complete: true, eof: true,
        deduplicated: false, staged: true,
      };
    }
    return {
      sha256, sizeBytes,
      heldBytes, bytesHeld: heldBytes,
      offset: heldBytes, complete: false, eof: false,
      deduplicated: false, staged: false,
    };
  }

  /**
   * Read one piece of a job's bound input file under its current claim
   * fence and the holding node's worker credential (NOT-1456). At most
   * INPUT_FILE_CHUNK_BYTES raw bytes per call; returns
   * `{ dataBase64, eof }` (plus the file identity). A stale fence, a
   * wrong credential or a terminal job fails with the existing fence
   * errors (`stale_fence` / `unauthorized` / `already_terminal`) and
   * returns no bytes.
   */
  async readInputFile({ jobId, nodeId, credential, peerId, attemptId, fencingToken, sha256, offset, length } = {}) {
    if (typeof sha256 !== "string" || !/^[0-9a-f]{64}$/.test(sha256)) {
      fail("validation", "sha256 must be 64 lower-case hex characters");
    }
    if (!Number.isInteger(offset) || offset < 0) {
      fail("validation", "offset must be a non-negative integer");
    }
    if (!Number.isInteger(length) || length < 1 || length > INPUT_FILE_CHUNK_BYTES) {
      fail("validation", `length must be an integer from 1 to ${INPUT_FILE_CHUNK_BYTES}`);
    }
    const row = this.#requireJob(jobId);
    this.#checkFence(row, { nodeId, attemptId, fencingToken });
    this.#checkWorkerCredential(row, credential, peerId);
    const bound = this.#db.prepare(
      "SELECT * FROM job_input_files WHERE job_id = ? AND sha256 = ? LIMIT 1",
    ).get(jobId, sha256);
    if (!bound) {
      fail("input_file_missing", `input_file_missing: input file ${sha256} is not bound to job ${jobId}`);
    }
    const finalPath = this.#inputFinalPath(sha256);
    if (!existsSync(finalPath)) {
      fail("input_file_missing", `input_file_missing: input file ${sha256} bound to job ${jobId} is not held by the dispatcher`);
    }
    const sizeBytes = bound.size_bytes;
    if (offset > sizeBytes) {
      fail("validation", `offset ${offset} is beyond the end of input file ${sha256} (${sizeBytes} bytes)`);
    }
    if (offset === sizeBytes) {
      return { dataBase64: "", eof: true, sha256, sizeBytes, offset };
    }
    const wanted = Math.min(length, sizeBytes - offset);
    const buffer = Buffer.alloc(wanted);
    const fd = openSync(finalPath, "r");
    try {
      const read = readSync(fd, buffer, 0, wanted, offset);
      const bytes = buffer.subarray(0, read);
      return {
        dataBase64: bytes.toString("base64"),
        eof: offset + bytes.length >= sizeBytes,
        sha256, sizeBytes, offset,
      };
    } finally {
      closeSync(fd);
    }
  }

  /**
   * Portable-outbox staging receiver (VPS side). A remote node that has
   * no access to this filesystem uploads one artifact's bytes
   * (base64) under its claim fence; the authenticated node transport
   * carries the node's credential, checked exactly like every other
   * fenced worker write, and the fence (token, holding node, attempt,
   * unexpired lease) is re-checked against the job row here — a stale
   * or expired lease stages nothing. Final destination resolution
   * stays on the VPS: the leader is the job-row owner (a caller-
   * supplied mismatching leader is refused `other_leader`), the
   * logical destination must match both the destination declared on
   * the job (`outboxReturn.destination`, default `briefs`) and this
   * dispatcher's configured `outboxDestination`, and the filesystem
   * destination is derived by the outbox as
   * `<briefsRoot>/<leaderSegment>/<jobId>/` — never from node input.
   * The leader segment is the job-row owner mapped by
   * `outboxLeaderSegment` (`leader:<name>` -> `<name>`, e.g.
   * `leader:personal` -> `personal`), validated as a single safe
   * segment (`unsafe_path`) before any byte is written.
   *
   * Decoded bytes are length/hash-checked against the caller's
   * declaration, written once to a private upload temp file inside
   * the outbox root, and handed to `FencedOutbox.stage` (which
   * records length/SHA-256, sequences the kind, and deduplicates an
   * identical re-upload without rewriting). The temp file is always
   * removed afterwards; only the outbox's own staged copy remains.
   * Nothing is published here — publication still happens through
   * the dispatcher's deferred pre-terminal hook at `complete()`.
   * Requires the dispatcher to have been constructed with `outbox`.
   *
   * Pieces: an artifact larger than one call
   * (OUTBOX_ARTIFACT_CHUNK_BYTES raw bytes) arrives as consecutive
   * pieces. A call carrying `offset` is one piece of the artifact
   * whose whole-file `sha256` and `sizeBytes` it declares; every piece
   * passes the same fence, credential, destination and name checks.
   * `offset` must equal the bytes already held (offset 0 starts over),
   * repeating the last accepted piece is a no-op, and the final piece
   * verifies the assembled bytes against the declared size and hash
   * before they are staged exactly as a single-call upload is. A call
   * without `offset` is the whole artifact in one message (the only
   * form Runner <= 0.13.1 nodes send), unchanged.
   */
  async stageOutboxArtifact({
    jobId, nodeId, credential, peerId, attemptId, fencingToken,
    kind, mediaType, dataBase64, sha256, sizeBytes,
    leaderId, destination, resultFileName, offset,
  } = {}) {
    if (!this.#outbox) {
      fail("outbox_unavailable", "this dispatcher has no fenced outbox configured; portable staging is disabled");
    }
    if (typeof jobId !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(jobId) || jobId.includes("..")) {
      fail("validation", "jobId must be a single safe path segment");
    }
    if (kind !== RESULT_KIND && kind !== TRANSCRIPT_KIND) {
      fail("validation", `kind must be one of ${RESULT_KIND}, ${TRANSCRIPT_KIND}`);
    }
    if (typeof dataBase64 !== "string" || dataBase64.length === 0) {
      fail("validation", "dataBase64 must be a non-empty base64 string");
    }
    const row = this.#requireJob(jobId);
    this.#checkFence(row, { nodeId, attemptId, fencingToken });
    this.#checkWorkerCredential(row, credential, peerId);
    let job;
    try { job = JSON.parse(row.job_json); } catch { fail("validation", `job ${jobId} has unreadable stored job JSON`); }
    const declared = job?.outboxReturn;
    if (!declared || typeof declared !== "object") {
      fail("outbox_not_declared", `job ${jobId} does not declare an outbox return (outboxReturn); refusing portable staging`);
    }
    const declaredDestination = declared.destination ?? "briefs";
    if (declaredDestination !== this.#outboxDestination) {
      fail("forbidden_destination", `job ${jobId} declares destination ${JSON.stringify(declaredDestination)}; this dispatcher only accepts ${JSON.stringify(this.#outboxDestination)}`);
    }
    if (destination !== undefined && destination !== declaredDestination) {
      fail("forbidden_destination", `staged destination ${JSON.stringify(destination)} does not match the destination declared on job ${jobId}`);
    }
    const leader = row.owner_id;
    if (leaderId !== undefined && leaderId !== leader) {
      fail("other_leader", `job ${jobId} belongs to leader ${leader}; leader ${leaderId} may not stage its outbox artifacts`);
    }
    // Owner -> outbox folder segment (`leader:personal` -> `personal`);
    // an owner unsafe after mapping is refused before anything is written.
    const leaderSegment = assertOutboxLeaderSegment(leader);
    if (kind === RESULT_KIND) {
      const declaredResult = declared.resultFileName ?? "result.json";
      // NOT-1753 repair: `result.path` and `outboxReturn.resultFileName`
      // are accepted independently, and a worker_blocked/worker_failed
      // outcome is decided from `result.path` — so the node stages
      // that declared file for those failures. Accept either declared
      // name; any other name is still refused.
      const declaredJobResultPath = typeof job?.result?.path === "string" && job.result.path.length > 0
        ? job.result.path
        : null;
      if (
        resultFileName !== undefined
        && resultFileName !== declaredResult
        && resultFileName !== declaredJobResultPath
      ) {
        fail("validation", `staged resultFileName ${JSON.stringify(resultFileName)} does not match the exact result path declared on job ${jobId}`);
      }
    }
    const bytes = Buffer.from(dataBase64, "base64");
    // Buffer.from tolerates malformed base64; a round-trip mismatch
    // means the payload was not the base64 the caller declared.
    if (bytes.length === 0 || bytes.toString("base64").replace(/=+$/, "") !== dataBase64.replace(/=+$/, "")) {
      fail("validation", "dataBase64 is not well-formed base64");
    }
    const cap = this.#outbox.maxBytes ?? 32 * 1024 * 1024;
    // The name this result is staged under: recorded with the staged
    // entry so publication can bind to the declared result file and
    // the published manifest can name it for the owner.
    const stagedName = kind === RESULT_KIND
      ? (resultFileName ?? declared.resultFileName ?? "result.json")
      : undefined;
    const stageFence = () => ({
      jobId,
      nodeId: row.current_node_id,
      attemptId: row.attempt_id,
      fencingToken: row.fencing_token,
      leaseExpiresAt: row.lease_expires_at,
    });
    if (offset !== undefined && offset !== null) {
      // One piece of a larger artifact.
      if (!Number.isInteger(offset) || offset < 0) {
        fail("validation", "offset must be a non-negative integer");
      }
      if (typeof sha256 !== "string" || !/^[0-9a-f]{64}$/.test(sha256)) {
        fail("validation", "a staged piece must declare the whole artifact's sha256 (64 lower-case hex characters)");
      }
      if (!Number.isInteger(sizeBytes) || sizeBytes < 1) {
        fail("validation", "a staged piece must declare the whole artifact's sizeBytes");
      }
      if (sizeBytes > cap) {
        fail("artifact_too_large", `staged ${kind} for job ${jobId} is ${sizeBytes} bytes, over the ${cap}-byte outbox cap`);
      }
      if (bytes.length > OUTBOX_ARTIFACT_CHUNK_BYTES) {
        fail("validation", `outbox piece is ${bytes.length} bytes, over the ${OUTBOX_ARTIFACT_CHUNK_BYTES}-byte per-call limit`);
      }
      const uploadDir = join(this.#outbox.root, "uploads", jobId);
      const partName = `${kind}-${row.fencing_token}-${sha256}.part`;
      const partPath = join(uploadDir, partName);
      let held = 0;
      try { held = statSync(partPath).size; } catch { held = 0; }
      if (held === 0 && offset !== 0) {
        // Nothing held: either the final piece already landed and
        // was staged (a retry whose response was lost), or the
        // sender is out of step.
        const done = this.#outbox.inspect?.({ jobId })?.artifacts?.find((a) => a.kind === kind);
        if (done && done.sha256 === sha256 && done.sizeBytes === sizeBytes && offset + bytes.length === sizeBytes) {
          const { stagedPath: _stagedPath, stagedExists: _stagedExists, ...entry } = done;
          return { ...entry, deduplicated: true };
        }
        fail("outbox_offset_mismatch", `outbox_offset_mismatch: expected offset 0 for ${kind} of job ${jobId}, got ${offset}`);
      }
      if (offset === 0) {
        // Start (or restart) this artifact; pieces of any earlier
        // attempt or different bytes for this kind are dropped.
        mkdirSync(uploadDir, { recursive: true, mode: 0o700 });
        for (const name of readdirSync(uploadDir)) {
          if (name.startsWith(`${kind}-`) && name.endsWith(".part")) {
            try { rmSync(join(uploadDir, name), { force: true }); } catch { /* replaced below */ }
          }
        }
        writeFileSync(partPath, bytes, { mode: 0o600 });
        held = bytes.length;
      } else if (offset === held) {
        if (held + bytes.length > sizeBytes) {
          fail("validation", `outbox piece at offset ${offset} exceeds the declared sizeBytes ${sizeBytes} for ${kind} of job ${jobId}`);
        }
        appendFileSync(partPath, bytes);
        held += bytes.length;
      } else if (offset + bytes.length === held) {
        // Repeat of the last accepted piece: accepted only when the
        // held tail is these exact bytes.
        const tail = Buffer.alloc(bytes.length);
        const fd = openSync(partPath, "r");
        try { readSync(fd, tail, 0, bytes.length, offset); } finally { closeSync(fd); }
        if (!tail.equals(bytes)) {
          fail("outbox_offset_mismatch", `outbox_offset_mismatch: expected offset ${held} for ${kind} of job ${jobId}, got ${offset}`);
        }
      } else {
        fail("outbox_offset_mismatch", `outbox_offset_mismatch: expected offset ${held} for ${kind} of job ${jobId}, got ${offset}`);
      }
      if (held < sizeBytes) {
        return { kind, staged: false, complete: false, heldBytes: held, offset: held, sizeBytes, sha256 };
      }
      try {
        const assembled = readFileSync(partPath);
        if (assembled.length !== sizeBytes || sha256Hex(assembled) !== sha256) {
          fail("integrity_mismatch", `assembled pieces do not match the declared length/hash for job ${jobId} kind ${kind}; the pieces were discarded`);
        }
        return this.#outbox.stage({
          jobId,
          leaderId: leaderSegment,
          fence: stageFence(),
          kind,
          sourcePath: partPath,
          mediaType,
          sizeBytes,
          sha256,
          resultFileName: stagedName,
        });
      } finally {
        try { rmSync(partPath, { force: true }); } catch { /* removed with the job's uploads at terminal */ }
      }
    }
    if (bytes.length > cap) {
      fail("artifact_too_large", `staged ${kind} for job ${jobId} is ${bytes.length} bytes, over the ${cap}-byte outbox cap`);
    }
    const actualSha = sha256Hex(bytes);
    if (
      (sizeBytes !== undefined && sizeBytes !== bytes.length) ||
      (sha256 !== undefined && sha256 !== actualSha)
    ) {
      fail("integrity_mismatch", `declared length/hash does not match the uploaded bytes for job ${jobId} kind ${kind}`);
    }
    const uploadDir = join(this.#outbox.root, "uploads", jobId);
    mkdirSync(uploadDir, { recursive: true, mode: 0o700 });
    const tmpPath = join(uploadDir, `${kind}-${randomUUID()}.upload`);
    try {
      writeFileSync(tmpPath, bytes, { flag: "wx", mode: 0o600 });
      return this.#outbox.stage({
        jobId,
        leaderId: leaderSegment,
        fence: stageFence(),
        kind,
        sourcePath: tmpPath,
        mediaType,
        sizeBytes: bytes.length,
        sha256: actualSha,
        resultFileName: stagedName,
      });
    } finally {
      try { rmSync(tmpPath, { force: true }); } catch { /* temp retained under the outbox root for inspection */ }
    }
  }

  // Worker writes are gated by the fence first (so terminal/stale error
  // semantics are unchanged for legacy unbound nodes), then by the
  // identity-bound credential when the holding node has one bound. A
  // draining node that still holds the fence passes both gates.
  #checkWorkerCredential(row, credential, peerId) {
    if (row.current_node_id == null) return;
    const node = this.#nodeRow(row.current_node_id);
    if (!node) return;
    this.#checkNodeCredential(node, credential, peerId);
  }

  #appendWorkerEvent(jobId, fence, credential, peerId, insert) {
    let event = null;
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      this.#checkFence(row, fence);
      this.#checkWorkerCredential(row, credential, peerId);
      event = insert(row);
      this.#persistJob(row);
      return this.#record(row, { event });
    });
    this.#notify(jobId);
    return record;
  }

  // Run deferred-publication aborts registered by the pre-terminal
  // hook, newest first. Best-effort: an abort failure never masks the
  // error that made the terminal transaction (or the hook) fail.
  async #abortDeferred(deferred) {
    for (const entry of [...deferred].reverse()) {
      if (!entry.abort) continue;
      try { await entry.abort(); } catch { /* the original failure stands */ }
    }
  }

  /**
   * Atomic terminal hook for workers: commits the single terminal record
   * only when the presenter still holds the current fence. After a cancel
   * (or a first completion) a late write fails instead of overwriting.
   */
  async complete({ jobId, nodeId, credential, peerId, attemptId, fencingToken, status, reason, exitCode, failure = null, artifactRefs = [] } = {}) {
    if (!TERMINAL.has(status)) fail("validation", `completion status must be terminal, got ${status}`);
    if (status === "failed" && !(typeof reason === "string" && reason.length > 0)) {
      fail("validation", "reason is required for a failed completion");
    }
    // Portable-outbox guard: a `completed` completion for a job that
    // declares an outbox return must never report success when this
    // dispatcher cannot stage + publish it (no outbox configured).
    // Ordinary jobs (no `outboxReturn`) are untouched.
    if (status === "completed" && !this.#outbox) {
      const peek = this.#jobRow(jobId);
      if (peek) {
        let declared = null;
        try { declared = JSON.parse(peek.job_json)?.outboxReturn ?? null; } catch { declared = null; }
        if (declared) {
          fail("outbox_unavailable", `job ${jobId} declares an outbox return but this dispatcher has no fenced outbox configured; refusing to report success without delivery`);
        }
      }
    }
    // Pre-terminal hook (opt-in): runs after the fence/credential check
    // and before the terminal transaction inserts the terminal event
    // and its callback outbox row, so a publishing hook's files are
    // visible strictly before any callback can be dispatched, and a
    // hook rejection withholds the terminal record entirely. Hook
    // errors propagate unwrapped (outbox codes stay visible to the
    // worker).
    //
    // Publication is deferred. The owner (and fence) are snapshotted
    // before the possibly-async hook runs; the hook prepares its
    // externally visible bundle without publishing it and registers
    // `{ commit, abort, descriptor? }` via `ctx.deferPublication` (or
    // returns such a handle). The terminal transaction below re-checks
    // fence, credential AND owner, so a transfer (which does not bump
    // the fence), cancel, lease loss or lease expiry landing while the
    // hook runs fails the compare-and-swap; the registered abort then
    // deletes the prepared bundle, so no publication survives a
    // failed or owner-changed commit. When deferred publications are
    // registered the commit's callback row starts `held` (never
    // dispatchable) together with their durable descriptors; the
    // deferred commits run right after the transaction and only their
    // success activates the row to `pending`. A commit failure therefore
    // surfaces from complete() with the job terminal but its callback
    // still held — it can never dispatch ahead of a missing bundle —
    // and a crash between the filesystem rename and that activation is
    // recovered from the persisted descriptors (recoverHeldCallbacks,
    // also run at the head of every dispatch). For a synchronous hook
    // the pre-check below is the same read the transaction repeats.
    const deferred = [];
    let hookOwnerId = null;
    if (this.#preTerminalHook) {
      const preRow = this.#requireJob(jobId);
      this.#checkFence(preRow, { nodeId, attemptId, fencingToken });
      this.#checkWorkerCredential(preRow, credential, peerId);
      hookOwnerId = preRow.owner_id;
      const deferPublication = (entry) => {
        if (!entry || typeof entry.commit !== "function") {
          fail("validation", "deferPublication requires an entry with a commit() function ({ commit, abort? })");
        }
        deferred.push({
          commit: entry.commit,
          abort: typeof entry.abort === "function" ? entry.abort : null,
          handle: entry.handle ?? null,
          descriptor: durableDescriptor(entry.descriptor),
        });
      };
      let hookResult;
      try {
        hookResult = await this.#preTerminalHook({
          jobId, nodeId, attemptId, fencingToken, status,
          reason: reason ?? null, exitCode, failure, artifactRefs: [...artifactRefs],
          ownerId: preRow.owner_id,
          leaseId: preRow.lease_id,
          leaseAcquiredAt: preRow.lease_acquired_at,
          leaseExpiresAt: preRow.lease_expires_at,
          job: JSON.parse(preRow.job_json),
          deferPublication,
        });
      } catch (error) {
        await this.#abortDeferred(deferred);
        throw error;
      }
      // Returned-handle channel: a hook that returns its deferred
      // `{ commit, abort }` handle (e.g. a wrapper around the outbox
      // hook) defers the same way, without double-registering a
      // handle already registered through the context.
      if (
        hookResult && typeof hookResult.commit === "function"
        && !deferred.some((entry) => entry.handle === hookResult)
      ) {
        deferred.push({
          commit: () => hookResult.commit(),
          abort: typeof hookResult.abort === "function" ? () => hookResult.abort() : null,
          handle: hookResult,
          descriptor: durableDescriptor(hookResult.descriptor),
        });
      }
    }
    // A failed terminal whose result file is being published carries a
    // link to it: `failure.reason` is a short excerpt (the node caps
    // it), the linked file is the worker's whole result. Built here
    // from the prepared bundle — never from node input.
    let resultLink = null;
    if (status === "failed") {
      for (const entry of deferred) {
        const handle = entry.handle;
        const artifact = Array.isArray(handle?.artifacts)
          ? handle.artifacts.find((a) => a?.kind === RESULT_KIND)
          : null;
        if (artifact && typeof handle.destination === "string" && typeof artifact.filename === "string") {
          resultLink = {
            artifactRef: `outbox:${jobId}:${RESULT_KIND}`,
            path: join(handle.destination, artifact.filename),
            sizeBytes: artifact.sizeBytes,
            sha256: artifact.sha256,
          };
          break;
        }
      }
    }
    let event = null;
    let record;
    const gated = deferred.length > 0;
    try {
      record = this.#tx(() => {
        const row = { ...this.#requireJob(jobId) };
        this.#checkFence(row, { nodeId, attemptId, fencingToken });
        this.#checkWorkerCredential(row, credential, peerId);
        if (hookOwnerId !== null && row.owner_id !== hookOwnerId) {
          fail("owner_conflict",
            `job ${row.job_id} owner changed from ${hookOwnerId} to ${row.owner_id} while completion was in flight; ` +
            `refusing to commit under the new owner with a bundle prepared for the stale owner — retry under the current owner`);
        }
        if (status === "failed" && typeof reason === "string" && reason.includes("runtime_auth_failed")) {
          this.#markRuntimeAuthFailedTx(row);
        }
        if (status === "failed" && (failure?.code === USAGE_LIMIT_FAILURE_CODE || (typeof reason === "string" && reason.includes(`${USAGE_LIMIT_FAILURE_CODE}:`)))) {
          this.#markRuntimeUsageLimitedTx(row, failure, reason);
        }
        event = this.#commitTerminal(row, {
          status, reason: reason ?? null, exitCode, failure, resultLink,
          callbackStatus: gated ? "held" : "pending",
          descriptors: gated ? deferred.map((entry) => entry.descriptor) : null,
        });
            return this.#record(row, { event, artifactRefs });
      });
    } catch (error) {
      await this.#abortDeferred(deferred);
      throw error;
    }
    this.#flushInputCleanup();
    // The terminal compare-and-swap won: publish the deferred bundles
    // now, before waiters wake or any callback dispatch can observe
    // the terminal row. The callback row committed `held` above and is
    // activated to `pending` only once every commit succeeds, so a
    // publication failure can never produce a dispatchable success
    // callback without its bundle: the error surfaces (after the usual
    // post-commit notifications) with the delivery still held and
    // inspectable, recoverable later by retrying the retained commits
    // in-process or from its durable descriptors after a restart.
    // Bundles already renamed stay (recovery verifies them at the
    // destination).
    let deferredError = null;
    if (gated) {
      let failedAt = -1;
      try {
        for (let i = 0; i < deferred.length; i += 1) {
          failedAt = i;
          // eslint-disable-next-line no-await-in-loop
          await deferred[i].commit();
        }
        failedAt = -1;
        this.#activateHeld(jobId);
      } catch (error) {
        deferredError = error;
        // Retain the not-yet-committed entries (from the failed one
        // onward; empty when only activation failed) for in-process
        // recovery retry instead of aborting them: their temp bundles
        // stay committable, and #recoverHeld retries the exact commits
        // before activating. Bundles already renamed stay published;
        // recovery verifies them at the destination.
        this.#heldDeferred.set(jobId, {
          remaining: failedAt >= 0 ? deferred.slice(failedAt) : [],
        });
        this.#recordHeldError(jobId, error?.message ?? String(error));
      }
    }
    // Terminal commits free quota: observe so a capped account rearms.
    this.#publishFleetHealth();
    this.#notify(jobId);
    if (deferredError) throw deferredError;
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  /** Alias for complete (terminal store hook). */
  async tryComplete(options) { return this.complete(options); }

  /**
   * Release a claimed job back to the queue without a terminal record:
   * the holding worker's claim was refused only for insufficient memory,
   * so the job must wait, never fail. Under the current fence + node
   * credential the claim is unwound in one transaction — fencing token
   * bumped (late worker writes fail `stale_fence`), lease and holding
   * node cleared — and the job returns to `queued` with
   * the caller's wait reason (e.g. "awaiting memory: slice headroom …
   * below the …-byte floor"), preserving its queue position. No
   * terminal event is appended, no callback outbox row is inserted (no
   * wake for the refusal), and no Deck grant is revoked: the next
   * claim re-checks and re-registers as usual. Parked event waits are
   * notified so the queued status is observable via status/events.
   */
  async releaseClaim({ jobId, nodeId, credential, peerId, attemptId, fencingToken, reason } = {}) {
    const waitReason = reason ?? "awaiting memory";
    if (typeof waitReason !== "string" || waitReason.length === 0) {
      fail("validation", "release reason must be a non-empty string when present");
    }
    let appended = null;
    let releasingNodeId = null;
    const record = this.#tx(() => {
      const row = { ...this.#requireJob(jobId) };
      this.#checkFence(row, { nodeId, attemptId, fencingToken });
      this.#checkWorkerCredential(row, credential, peerId);
      if (row.status !== "running") {
        fail("validation", `job ${row.job_id} is ${row.status}; only a running claim can be released back to queued`);
      }
      // A sign-in release (`awaiting sign-in: runtime_auth_failed …`)
      // also marks the holding node's runtime `no: auth failed at
      // launch` (bound to its reported login), so this node is not
      // picked again for that client while the mark holds.
      if (waitReason.includes("runtime_auth_failed")) {
        this.#markRuntimeAuthFailedTx(row);
      }
      releasingNodeId = row.current_node_id;
      row.fencing_token += 1;
        row.status = "queued";
      row.status_reason = waitReason;
      // A pre-launch refusal (awaiting memory/headroom/usage limit)
      // happens before spawn, so no session was started by THIS claim
      // on this node. The claim stamped this node as
      // `original_node_id`, which eligibility check 6 otherwise reads
      // as resume affinity — permanently excluding every peer. Clear
      // that stamp unless the job is genuinely pinned to a node:
      //   - an explicit node affinity in the submitted job
      //     (originalNodeId/affinityNodeId/resumeNodeId — the fields
      //     check 6 reads), in which case the stamp is set to that
      //     node; or
      //   - a session really ran on the stamped node (a resume of it,
      //     or any streamed log/artifact — see #jobHasSessionEvidence).
      //     Earlier claims that were also released before spawn are
      //     not evidence: repeated refusals never pin a job.
      // A submitted `resumeSessionId` alone is NOT a pin (eligibility
      // never reads it; ordinary deck jobs carry one and claim on any
      // capable node). A NOT-1318 linked retry is NOT a pin either:
      // that yield steers the retry AWAY from the node whose previous
      // attempt failed, so it must never stamp that node (or the node
      // that just refused it) as affinity. An unpinned job then runs
      // on any peer with headroom; a genuinely pinned job keeps its
      // node.
      if (waitReason.startsWith("awaiting memory") || waitReason.startsWith("awaiting headroom") || waitReason.startsWith("awaiting usage limit") || waitReason.startsWith("awaiting sign-in")) {
        let submitted = null;
        try { submitted = JSON.parse(row.job_json); } catch { submitted = null; }
        const explicitPinField = ["originalNodeId", "affinityNodeId", "resumeNodeId"]
          .find((field) => typeof submitted?.[field] === "string" && submitted[field].length > 0);
        if (explicitPinField !== undefined) {
          row.original_node_id = submitted[explicitPinField];
        } else if (waitReason.startsWith("awaiting sign-in") || !this.#jobHasSessionEvidence(row.job_id)) {
          // An awaiting-sign-in release is pre-session by construction
          // (the worker only releases it when no session id arrived),
          // but the failed launch's stderr lines were already streamed
          // as log events before classification — and any log counts
          // as session evidence above. Those pre-session logs must not
          // pin the job to the node that could not sign in, or
          // eligibility would exclude every peer for this client.
          row.original_node_id = null;
        }
      }
      // Back to queued, not necessarily blocked: clear the stamp so
      // the first sweep observing blocked stamps the transition time.
      row.blocked_since = null;
      row.pinned_wait_since = null;
      row.current_node_id = null;
      row.lease_id = null;
      row.lease_acquired_at = null;
      row.lease_expires_at = null;
      appended = this.#insertEvent(row, {
        kind: "status", status: "queued", reason: waitReason,
        attemptId: row.attempt_id, nodeId: releasingNodeId ?? UNASSIGNED_NODE,
        fencingToken: row.fencing_token,
      });
      this.#persistJob(row);
      return this.#record(row, { event: appended });
    });
    if (appended) this.#notify(jobId);
    record.snapshot = this.#statusSnapshot(this.#requireJob(jobId));
    return record;
  }

  /** Alias for releaseClaim (return a claimed job to the queue). */
  async requeueClaim(options) { return this.releaseClaim(options); }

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
        // Dispatcher-unavailable grace (NOT-1844 restart, NOT-1973
        // stall): a lease whose current term began before the grace
        // anchor lapsed (or lapses shortly after resumption, before
        // the node's next heartbeat) across dispatcher
        // unavailability and is not swept inside the stale window
        // after the anchor.
        if (this.#graceLease(candidate.lease_expires_at, at)) continue;
        const row = { ...candidate };
        row.fencing_token += 1;
        const event = this.#commitTerminal(row, { status: "lost", reason });
            lost.push(row.job_id);
        swept.push({ ...this.#record(row, { event }), snapshot: this.#statusSnapshot(row) });
      }
    });
    this.#flushInputCleanup();
    if (lost.length > 0) this.#publishFleetHealth();
    for (const jobId of lost) this.#notify(jobId);
    return swept;
  }

  /**
   * Delete terminal jobs that finished longer ago than the retention
   * limit (NOT-1995), with their events and per-job rows, so
   * `dispatcher.db` stays bounded. The finished time is the terminal
   * commit time: `#insertEvent` stamps `updated_at` with the terminal
   * event's timestamp and it is never bumped afterwards for a terminal
   * job. A job is kept while its callback is `pending` or `held`, while
   * a deferred publication is outstanding, or while a deferred commit
   * is retained in-process; queued and running jobs are never touched.
   * Each job's rows — job, events, callback outbox, deferred
   * publications, input-file bindings — are deleted in the same
   * transaction, so reopening the database never backfills a fresh
   * pending delivery for a deleted terminal job. Deletion runs in
   * batches of `batchSize` and yields to the event loop between
   * batches (the store is synchronous `node:sqlite`, so one long
   * delete would stall heartbeats). `retentionDays` defaults to the
   * configured value (default 8); `0` deletes nothing. System
   * operation (no owner principal), driven by the daemon sweep.
   * Returns `{ retentionDays, cutoff, deleted, batches, deletedJobIds }`
   * with job ids oldest-finished first.
   */
  async pruneFinishedJobs({ retentionDays, batchSize = RETENTION_BATCH_SIZE } = {}) {
    const days = retentionDays ?? this.#retentionDays;
    if (!Number.isFinite(days) || days < 0) {
      fail("validation", "retentionDays must be a finite number >= 0 (0 disables finished-job deletion)");
    }
    if (!Number.isInteger(batchSize) || batchSize < 1) {
      fail("validation", "batchSize must be a positive integer");
    }
    const deletedJobIds = [];
    if (days === 0 || this.#closed) {
      return { retentionDays: days, cutoff: null, deleted: 0, batches: 0, deletedJobIds };
    }
    const cutoff = this.#now() - days * RETENTION_DAY_MS;
    const terminalPlaceholders = TERMINAL_JOB_STATUSES.map(() => "?").join(", ");
    let batches = 0;
    for (;;) {
      if (this.#closed) break;
      const { fetched, ids } = this.#tx(() => {
        const rows = this.#db.prepare(
          `SELECT job_id FROM jobs
           WHERE status IN (${terminalPlaceholders}) AND updated_at < ?
             AND NOT EXISTS (
               SELECT 1 FROM callback_outbox o
               WHERE o.job_id = jobs.job_id AND o.status IN ('pending', 'held'))
             AND NOT EXISTS (
               SELECT 1 FROM deferred_publications d
               WHERE d.job_id = jobs.job_id)
           ORDER BY updated_at ASC, job_id ASC
           LIMIT ?`,
        ).all(...TERMINAL_JOB_STATUSES, cutoff, batchSize);
        const selected = rows.map((row) => row.job_id).filter((jobId) => !this.#heldDeferred.has(jobId));
        if (selected.length === 0) return { fetched: rows.length, ids: selected };
        const deleteEvents = this.#db.prepare("DELETE FROM events WHERE job_id = ?");
        const deleteInputs = this.#db.prepare("DELETE FROM job_input_files WHERE job_id = ?");
        const deleteDeferred = this.#db.prepare("DELETE FROM deferred_publications WHERE job_id = ?");
        const deleteOutbox = this.#db.prepare("DELETE FROM callback_outbox WHERE job_id = ?");
        const deleteJob = this.#db.prepare("DELETE FROM jobs WHERE job_id = ?");
        for (const jobId of selected) {
          deleteEvents.run(jobId);
          deleteInputs.run(jobId);
          deleteDeferred.run(jobId);
          deleteOutbox.run(jobId);
          deleteJob.run(jobId);
        }
        return { fetched: rows.length, ids: selected };
      });
      if (ids.length === 0) break;
      batches += 1;
      deletedJobIds.push(...ids);
      for (const jobId of ids) this.#inputCleanupJobs.add(jobId);
      // Drop any staged upload leftovers for the deleted jobs (their
      // input-file bindings are already gone with the job rows).
      this.#flushInputCleanup();
      if (fetched < batchSize) break;
      // Yield so heartbeats and other I/O are served between batches.
      // eslint-disable-next-line no-await-in-loop
      await new Promise((resolve) => setImmediate(resolve));
    }
    return { retentionDays: days, cutoff, deleted: deletedJobIds.length, batches, deletedJobIds };
  }

  /**
   * Authorized compare-and-swap owner transfer. Only the current owner
   * (any of its sessions) may transfer (`forbidden` otherwise); the
   * transfer additionally requires the expected current owner to still
   * match at commit time (`owner_conflict` when a competing transfer
   * already landed — `expectedOwnerId` defaults to the caller). On success
   * the old owner immediately loses status/cancel (owner-scoped reads
   * fail `forbidden`, lists exclude the job, and parked `wait`s are woken
   * to re-check ownership), and a supplied `wakeTarget`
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
        fail("owner_conflict", `new owner ${newOwnerId} already has job ${collision.job_id} with the same job id key`);
      }
      const previousOwnerId = row.owner_id;
      row.owner_id = newOwnerId;
      let retargeted = 0;
      if (wakeTarget !== undefined) retargeted = this.#applyWakeTarget(row, wakeTarget);
      this.#persistJob(row);
      return this.#record(row, { previousOwnerId, newOwnerId, retargeted });
    });
    // Wake parked waits so the former owner is revoked now (its next loop
    // iteration fails `forbidden`) instead of at the next job event.
    this.#notify(jobId);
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
    if (status !== undefined && status !== "pending" && status !== "held" && status !== "acked") {
      fail("validation", `callback status filter must be pending, held, or acked, got ${status}`);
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
   * Resolves once every queued callback delivery/recovery has settled.
   * Never rejects: hook failures are outcomes and the chain swallows
   * dispatch errors. Shutdown coordination (NOT-1844): the service
   * close path awaits this — bounded — before `close()` closes the
   * database, so a callback resolving during shutdown persists its
   * acknowledgement instead of touching a closed database; a callback
   * still parked at the bound is abandoned by the `#closed` guards in
   * `#dispatchDue` / `#recoverHeld` and stays pending for redelivery.
   */
  callbacksSettled() {
    return this.#callbackChain;
  }

  /**
   * Deliver due pending callbacks through the configured hook only.
   * Serialized per dispatcher. Each due row is invoked once per call with
   * its current wake target and run id as separate argv entries; exit 0
   * acknowledges (persisted — never redelivered, including across
   * restarts), every other outcome stays pending with exponential backoff
   * on the injected clock. Acknowledgement (and the retry bookkeeping) is
   * a compare-and-swap on the wake target and its target_version read
   * before invocation (the version bumps on every retarget): a
   * transfer/retarget landing while the hook runs leaves the delivery
   * pending for the current target, even on a late exit 0, and the voided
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

  /**
   * Recover held deliveries: for each `held` callback row (a terminal
   * commit whose deferred publication had not activated before a
   * failure or crash), replay its durable descriptors through the
   * configured `recoverDeferredPublication` recoverer and activate the
   * row to `pending` only when every descriptor verifies durable at
   * its destination. Recoverers must be idempotent — a descriptor whose
   * bundle already renamed verifies true, one whose publication never
   * landed is completed now. In-process, a failed deferred commit is
   * retained and retried directly (idempotent commit handles
   * re-validate and re-rename) before the descriptor path is consulted,
   * so recovery also works without a recoverer or descriptor. Rows
   * with none of these stay held (inspectable, never dispatched). Runs at the
   * head of every dispatchCallbacks call; this method runs it on
   * demand (e.g. right after a restart). Returns one outcome per held
   * row; per-job failures are outcomes (recorded on the row), never
   * thrown.
   */
  async recoverHeldCallbacks() {
    const run = () => this.#recoverHeld();
    const result = this.#callbackChain.then(run, run);
    this.#callbackChain = result.catch(() => {});
    return result;
  }

  async #recoverHeld() {
    // Shutdown guard (NOT-1844): a queued recovery settling after
    // `close()` must not read or write the closed database.
    if (this.#closed) return [];
    const held = this.#db.prepare(
      "SELECT job_id FROM callback_outbox WHERE status = 'held' ORDER BY created_at ASC, job_id ASC",
    ).all();
    const results = [];
    for (const { job_id: jobId } of held) {
      // In-process retry first: a deferred commit that failed after
      // the terminal commit is retained with its exact commit handles,
      // so once the destination is repaired the next recovery retries
      // those commits (idempotent handles re-validate and re-rename)
      // and only then activates — no recoverer or descriptor needed.
      const retained = this.#heldDeferred.get(jobId);
      if (retained) {
        try {
          for (const entry of retained.remaining) {
            // eslint-disable-next-line no-await-in-loop
            await entry.commit();
          }
          // Shutdown landed while the commit ran: leave the row held
          // (the idempotent commit is retried on the next recovery)
          // rather than activating it through the closed database.
          if (this.#closed) return results;
          this.#activateHeld(jobId);
          results.push({ jobId, recovered: true, error: null });
        } catch (error) {
          if (this.#closed) return results;
          const message = error?.message ?? String(error);
          this.#recordHeldError(jobId, message);
          results.push({ jobId, recovered: false, error: message });
        }
        continue;
      }
      const descRow = this.#db.prepare(
        "SELECT descriptors_json FROM deferred_publications WHERE job_id = ?",
      ).get(jobId);
      if (!descRow) {
        results.push({ jobId, recovered: false, error: "no durable publication descriptor" });
        continue;
      }
      let descriptors;
      try {
        descriptors = JSON.parse(descRow.descriptors_json);
      } catch {
        results.push({ jobId, recovered: false, error: "unreadable publication descriptor" });
        continue;
      }
      if (!Array.isArray(descriptors) || descriptors.some((d) => d === null)) {
        results.push({ jobId, recovered: false, error: "publication registered without a durable descriptor" });
        continue;
      }
      if (!this.#recoverDeferredPublication) {
        results.push({ jobId, recovered: false, error: "no deferred-publication recoverer configured" });
        continue;
      }
      try {
        let published = true;
        for (const descriptor of descriptors) {
          // eslint-disable-next-line no-await-in-loop
          if (!(await this.#recoverDeferredPublication(descriptor))) published = false;
        }
        // Shutdown landed while the recoverer ran: leave the row
        // held for the next dispatcher's recovery (recoverers are
        // idempotent) instead of touching the closed database.
        if (this.#closed) return results;
        if (!published) {
          const message = "deferred publication not yet durable at its destination";
          this.#recordHeldError(jobId, message);
          results.push({ jobId, recovered: false, error: message });
          continue;
        }
        this.#activateHeld(jobId);
        results.push({ jobId, recovered: true, error: null });
      } catch (error) {
        if (this.#closed) return results;
        const message = error?.message ?? String(error);
        this.#recordHeldError(jobId, message);
        results.push({ jobId, recovered: false, error: message });
      }
    }
    return results;
  }

  async #dispatchDue(limit) {
    // Shutdown guard (NOT-1844): a delivery queued behind `close()` —
    // e.g. a sweep that started dispatching as shutdown began — must
    // not read the closed database.
    if (this.#closed) return [];
    // Held deliveries recover (or stay held) before anything is
    // selected: a callback can never dispatch ahead of its bundle.
    await this.#recoverHeld();
    if (this.#closed || !this.#callbackHook) return [];
    const outcomes = [];
    const attempted = new Set();
    for (;;) {
      if (this.#closed) break;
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
      const attemptedTargetVersion = row.target_version ?? 0;
      const delivery = this.#deliveryRecord(row);
      // eslint-disable-next-line no-await-in-loop
      const outcome = await invokeCallbackHook({
        hook: this.#callbackHook,
        spawn: this.#callbackSpawn,
        wakeTarget: delivery.wakeTarget,
        runId: delivery.runId,
        timeoutMs: this.#callbackTimeoutMs,
      });
      // Shutdown landed while the hook ran and `close()` has closed
      // the database (NOT-1844): abandon this attempt — neither
      // acknowledge nor count it — instead of entering `#tx` on the
      // closed database. The delivery stays pending and is
      // redelivered after the next start; the service close path
      // settles the chain before `close()` when it can, so this is
      // only the bound-exceeded backstop.
      if (this.#closed) break;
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
        // Compare-and-swap on the wake target + target_version attempted
        // above: if a transfer/retarget landed while the hook ran, either
        // field no longer matches (the version moves even when a retarget
        // lands back on the same target value) and this UPDATE applies
        // nothing — the delivery stays pending for the current target
        // (the attempt neither acknowledges it nor counts against it).
        // Only the delivery-state fields move here; wake_target_json and
        // target_version themselves are never rewritten by an attempt.
        const info = this.#db.prepare(
          `UPDATE callback_outbox SET status = ?, attempts = ?, next_attempt_at = ?,
             last_exit_code = ?, last_error = ?, acked_at = ?, updated_at = ?
           WHERE delivery_id = ? AND status = 'pending' AND wake_target_json = ?
             AND target_version = ?`,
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
          attemptedTargetVersion,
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
   *   POST /nodes/:id/claim         claim next queued job for that node (body: { credential? })
   *   POST /enrolments              issue a single-use enrolment token (authenticated principal required; body: { nodeId, ttlMs? })
   *   POST /nodes/enrol             enrol with token (body: { enrolmentToken, nodeId, ... })
   *   GET  /nodes/:id               node record (state + last heartbeat snapshot)
   *   POST /nodes/:id/heartbeat     heartbeat (body: { credential?, ...snapshot })
   *   POST /nodes/:id/drain         drain (body: { credential? })
   *   POST /nodes/:id/undrain       clear drain (body: { credential? })
   *   POST /nodes/:id/remove        remove (body: { credential? })
   *   POST /leases/expire           expire stale nodes/leases (180s without heartbeat)
   *   GET  /fleet                   fleet snapshot (nodes, running/queued jobs, account quota)
   *   GET  /fleet/health-events     deduplicated fleet health events (query: cursor? | afterSeq?)
   * Returns `{ status, body }`; JobError codes map to HTTP-ish statuses and
   * `node_unavailable` is returned in the body, not thrown past the handler.
   *
   * Peer identity for peer-bound (tailnet) nodes comes only from
   * `verifiedPeerId`, a top-level trusted-transport context value the
   * hosting server derives from the verified Tailscale peer of the
   * connection. A `peerId` in the request body is caller-claimed and is
   * never trusted here: tailnet enrolment and peer-bound node RPCs on
   * this generic surface require `verifiedPeerId` and fail closed
   * without it (they belong on the fenced tailnet transport, whose
   * handler attests the peer itself). Local unbound nodes are
   * unaffected — their credential check ignores peer identity.
   */
  async handle({ method = "GET", path = "/", query = {}, body = {}, principal, verifiedPeerId } = {}) {
    const trustedPeerId = verifiedPeerId ?? null;
    const verb = String(method).toUpperCase();
    const segments = String(path).split("/").filter(Boolean).map((s) => decodeURIComponent(s));
    try {
      if (trustedPeerId !== null && (typeof trustedPeerId !== "string" || trustedPeerId.length === 0)) {
        fail("validation", "verifiedPeerId (trusted transport peer context) must be a non-empty string when present");
      }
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
      if (verb === "POST" && segments.length === 1 && segments[0] === "enrolments") {
        // Token issuance is the trust root for node enrolment: an
        // unauthenticated caller must never mint one here. Any peer
        // binding comes from the trusted transport context
        // (`verifiedPeerId`), never from the request body.
        requirePrincipal(principal);
        return { status: 201, body: await this.createEnrolmentToken({ principal, nodeId: body.nodeId, ttlMs: body.ttlMs, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      if (verb === "POST" && segments.length === 2 && segments[0] === "nodes" && segments[1] === "enrol") {
        // Tailnet enrolment is served only where the peer identity is
        // attested by trusted transport context (the fenced tailnet
        // handler, or this handler with `verifiedPeerId`); a body-claimed
        // `peerId` is stripped and never reaches the dispatcher. Local
        // enrolment is unchanged.
        const { peerId: _claimedPeerId, ...enrolBody } = body ?? {};
        if (enrolBody.kind === TAILNET_NODE_KIND && trustedPeerId === null) {
          fail("unauthorized", "tailnet enrolment on the generic surface requires trusted transport peer context (verifiedPeerId); a caller-claimed body peerId is not accepted");
        }
        return { status: 201, body: await this.enrolNodeWithToken({ ...enrolBody, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      if (verb === "GET" && segments.length === 1 && segments[0] === "capacity") {
        let labels = {};
        if (query.labels) {
          try { labels = JSON.parse(query.labels); } catch { fail("validation", "labels query must be a JSON object"); }
        }
        return {
          status: 200,
          body: await this.capacity({
            clientId: query.clientId,
            accountId: query.accountId,
            labels,
            jobId: query.jobId,
          }),
        };
      }
      if (verb === "GET" && segments.length === 1 && segments[0] === "fleet") {
        requirePrincipal(principal);
        return { status: 200, body: await this.fleetSnapshot({ principal }) };
      }
      if (verb === "GET" && segments.length === 2 && segments[0] === "fleet" && segments[1] === "health-events") {
        requirePrincipal(principal);
        return {
          status: 200,
          body: await this.readFleetHealthEvents({
            principal,
            cursor: query.cursor,
            afterSeq: query.afterSeq !== undefined ? Number(query.afterSeq) : undefined,
            limit: query.limit !== undefined ? Number(query.limit) : undefined,
          }),
        };
      }
      if (verb === "POST" && segments.length === 2 && segments[0] === "leases" && segments[1] === "expire") {
        return { status: 200, body: await this.expireStaleNodes() };
      }
      if (segments[0] === "nodes" && segments.length === 2 && verb === "GET") {
        return { status: 200, body: await this.getNode({ nodeId: segments[1] }) };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "claim") {
        const out = await this.claimNext({ nodeId: segments[1], credential: body.credential, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) });
        return { status: out ? 200 : 204, body: out };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "heartbeat") {
        const { peerId: _claimedPeerId, ...heartbeatBody } = body ?? {};
        return { status: 200, body: await this.heartbeatNode({ ...heartbeatBody, nodeId: segments[1], ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "drain") {
        return { status: 200, body: await this.drainNode({ nodeId: segments[1], credential: body.credential, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "undrain") {
        return { status: 200, body: await this.undrainNode({ nodeId: segments[1], credential: body.credential, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      if (verb === "POST" && segments.length === 3 && segments[0] === "nodes" && segments[2] === "remove") {
        return { status: 200, body: await this.removeNode({ nodeId: segments[1], credential: body.credential, ...(trustedPeerId !== null ? { peerId: trustedPeerId } : {}) }) };
      }
      return { status: 404, body: { error: "not_found", message: `no route for ${verb} ${path}` } };
    } catch (error) {
      if (error instanceof JobError) {
        const statusByCode = {
          unauthenticated: 401, forbidden: 403, not_found: 404, validation: 400,
          stale_fence: 409, already_terminal: 409, node_unavailable: 409, owner_conflict: 409,
          missing_capability: 409, unschedulable: 409, deck_key_missing: 400,
          unauthorized: 401, enrolment_invalid: 401, enrolment_reused: 409,
          enrolment_expired: 409, already_enrolled: 409,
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
