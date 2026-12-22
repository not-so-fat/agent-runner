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
//
// Pull-node registration and leases (see also src/leases.js): enrolment is
// single-use — an operator-issued enrolment token is consumed exactly once
// and exchanged for an identity-bound node credential (only its SHA-256
// hash is stored; the raw credential is returned once). Heartbeats report
// OS, labels, free CPU/RAM/slots, load and CLI login/account every
// HEARTBEAT_INTERVAL_MS (15s) and renew the 60s leases of the jobs the
// node reports running. Nodes claim work outbound (`claimNext`); no work
// is pushed to them. `expireStaleNodes` marks a node offline and its
// running jobs `lost` (exactly one terminal record, partial logs kept)
// once 60s pass without a heartbeat, and likewise expires running jobs
// whose lease has lapsed; lost work is never auto-retried or requeued.
// One exception: a claim the holding worker releases because admission
// refused it solely for insufficient measured memory returns to
// `queued` with an awaiting-memory reason (`releaseClaim`) — a wait,
// never a terminal record, so `lost`/`failed` keep meaning real
// failures.
// `drainNode` stops new claims while letting the current fence finish;
// the drain is a separate persistent flag, so it survives the node going
// offline (60s silence) and heartbeating back — it clears only via an
// explicit undrain/reactivation, removal, or re-enrolment. `removeNode`
// revokes the credential so later heartbeat/claim calls fail. Issuing an
// enrolment token requires an authenticated principal at the `handle`
// route (the direct method is a trusted in-process operation that
// validates a supplied principal when one is given).
//
// Remote tailnet Mac pull nodes (`kind: "tailnet-mac"`, see
// src/tailnet.js) are opt-in: they enrol and claim only when the
// dispatcher was constructed with an explicit `tailnet` bind config
// (`{ bind, serverId, allowRemote: true }` — partial config fails
// construction closed, before any socket). Enrolment tokens may bind
// an expected verified Tailscale peer identity, and a `tailnet-mac`
// enrolment must present a peer-bound token (an unbound token is
// refused for remote enrolment; local enrolment retains unbound
// tokens) plus that peer and a configured worker MCP endpoint, both
// stored on the node row. Remote claims enforce explicit opt-in and
// label matching on the legacy claim path; the placed path follows the
// placement pool (see below): unlabelled fleet work may land on a Mac
// only after a remote rehearsal is attested in the placement config,
// while explicit labels always pin. Every
// later credential call (heartbeat, claim, fenced writes, drain) must
// present the same
// verified peer (`peerId`) as the enrolment — a replay from another
// identity fails `unauthorized` even with the right credential, and
// `removeNode` revokes credential and peer binding together. Local
// VPS nodes keep the legacy credential-only behaviour unchanged.
//
// Fenced-outbox publication (src/outbox.js) is opt-in — pass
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
// Weighted placement (src/placement.js) is opt-in — pass a `Placement`
// instance or placement config as `placement`, manual account caps as
// `accountCaps`/`manualCaps`, a live quota registry as `quotaRegistry`
// (src/quota.js: deduplicated per-account probes consumed here as the
// placement account provider), and/or a Deck grant client as `deckGrants`.
// When enabled, `claimNext` admits work only where placement fits (health,
// signed-in CLI, affinity, labels, CPU, memory, free slot/weight and
// account quota). The default pool is now the fleet: unlabelled work
// fits every healthy eligible node (Macs included once `remoteRehearsal`
// is attested), explicit labels pin as before, the configured pinned
// VPS capacity (`vpsReserveSlots`/`vpsReserveWeight`) is held for
// waiting `host:vps` work, and `legacyOptIn: true` restores the old
// `host:vps` default. Placement prefers leaders, holds one slot
// for waiting Dealer work, and checks the job's Deck grant before starting
// (explicit denial fails closed; an outage leaves the job queued). The
// capacity check and the in-node weight and free-slot decrements land in
// the same serialized claim transaction, so contending claims cannot
// both take the same capacity. Terminal commits free node weight and
// the reserved slot and the placement reservation, then revoke the
// job's Deck grant through the grant manager
// (durable pending-revoke retry on outage; see placement.js). Without
// placement options, claim behaviour is exactly the legacy path above.

import { createRequire } from "node:module";
import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import {
  CONTRACT_VERSION,
  DEFAULT_NODE_KIND,
  NODE_KINDS,
  TAILNET_NODE_KIND,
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
  validateNodeEnrol,
} from "./protocol.js";
import { computeCallbackBackoffMs, invokeCallbackHook } from "./callback.js";
import {
  DEFAULT_PLACEMENT_LABELS,
  DeckGrantManager,
  Placement,
  isDealerWork,
  isRemoteOptInJob,
  normalizePlacementQuery,
} from "./placement.js";
import { resolveTailnetConfig } from "./tailnet.js";
import {
  buildFleetSnapshot as projectFleetSnapshot,
  createFleetCursor,
  encodeFleetCursor,
  fleetIncidentConditions,
  fleetIncidentKey,
  parseFleetCursor,
} from "./fleet.js";
import { normalizeFailure } from "./failure.js";
import {
  RESULT_KIND,
  TRANSCRIPT_KIND,
  createOutboxPreTerminalHook,
  createOutboxPublicationRecoverer,
  sha256Hex,
} from "./outbox.js";

/** Pull-node heartbeat cadence in milliseconds (15s). */
export const HEARTBEAT_INTERVAL_MS = 15_000;
/** Silence after which a node is offline and its jobs are lost (60s). */
export const STALE_AFTER_MS = 60_000;
/** Default fenced lease duration in milliseconds (60s). */
export const LEASE_MS = 60_000;
/** Default single-use enrolment token lifetime in milliseconds (10m). */
export const ENROLMENT_TOKEN_TTL_MS = 600_000;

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
  job_json TEXT NOT NULL,
  status TEXT NOT NULL,
  status_reason TEXT,
  original_node_id TEXT,
  current_node_id TEXT,
  attempt_id TEXT,
  lease_id TEXT,
  lease_acquired_at INTEGER,
  lease_expires_at INTEGER,
  slot_reserved INTEGER NOT NULL DEFAULT 0,
  fencing_token INTEGER NOT NULL,
  next_seq INTEGER NOT NULL DEFAULT 1,
  wake_target_json TEXT,
  failure_json TEXT,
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
  total_weight REAL,
  available_weight REAL,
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
  mcp_endpoint TEXT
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
CREATE TABLE IF NOT EXISTS pending_grant_revokes (
  job_id TEXT PRIMARY KEY,
  grant_id TEXT,
  grant_json TEXT,
  terminal_status TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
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
  #placement = null;
  #quotaRegistry = null;
  #grantManager = null;
  #preTerminalHook = null;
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
    recoverDeferredPublication = null,
    placement = null,
    deckGrants = null,
    grantClient = null,
    accountCaps,
    manualCaps,
    accounts,
    accountProvider,
    quotaRegistry = null,
    grantTtlMs,
    grantRetryBaseMs,
    grantRetryMaxMs,
    revokeStore,
    grantManager: suppliedGrantManager = null,
    tailnet = null,
    outbox = null,
    outboxDestination = "briefs",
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
    if (preTerminalHook !== null && typeof preTerminalHook !== "function") {
      throw new TypeError("preTerminalHook must be a function or null (disabled)");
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
    this.#idGenerator = idGenerator;
    this.#leaseMs = leaseMs;
    this.#callbackHook = callbackHook;
    this.#callbackSpawn = callbackSpawn;
    this.#callbackBaseMs = callbackBaseMs;
    this.#callbackMaxMs = callbackMaxMs;
    this.#callbackTimeoutMs = callbackTimeoutMs;
    this.#preTerminalHook = preTerminalHook;
    this.#recoverDeferredPublication = recoverDeferredPublication;
    // Portable outbox return (src/outbox.js): passing `outbox` (a
    // FencedOutbox rooted on this VPS) enables the node staging RPC
    // (`stageOutboxArtifact`): a remote node uploads artifact bytes
    // over the authenticated node transport under its claim fence,
    // and the bytes are staged into the VPS outbox here — final
    // destination resolution (`<briefsRoot>/<leaderId>/<jobId>/`,
    // leader derived from the job row) never leaves the VPS.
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
    this.#db.exec("PRAGMA journal_mode = WAL");
    this.#db.exec("PRAGMA foreign_keys = ON");
    this.#db.exec(SCHEMA);
    this.#ensureLeaseColumns();
    this.#ensureCallbackArtifacts();
    this.#ensureNodeColumns();

    // Weighted placement is opt-in (see the module header). A plain-object
    // `placement` config, manual-cap shorthands, or a Deck grant client
    // enable it; a supplied Placement/DeckGrantManager instance is used
    // as-is. The dispatcher-created manager persists pending revokes in
    // SQLite, so a revoke retry survives a restart on the same file.
    const deckClient = deckGrants ?? grantClient ?? null;
    const shorthand = {};
    if (accountCaps !== undefined) shorthand.manualCaps = accountCaps;
    if (manualCaps !== undefined) shorthand.manualCaps = manualCaps;
    if (accounts !== undefined) shorthand.accounts = accounts;
    if (accountProvider !== undefined) shorthand.accountProvider = accountProvider;
    // Centralized live quota (src/quota.js): the registry's synchronous
    // per-account provider feeds placement unless an explicit provider
    // was supplied; manual caps still win over it (placement resolves
    // manual entries first).
    if (quotaRegistry !== null && quotaRegistry !== undefined) {
      if (typeof quotaRegistry.accountProvider !== "function" || typeof quotaRegistry.diagnostics !== "function") {
        throw new TypeError("quotaRegistry must provide accountProvider()/diagnostics() (see AccountQuotaRegistry)");
      }
      this.#quotaRegistry = quotaRegistry;
      if (accountProvider === undefined) {
        shorthand.accountProvider = (clientId, accountId) => quotaRegistry.accountProvider(clientId, accountId);
      }
    }
    if (placement instanceof Placement) {
      this.#placement = placement;
      // Dispatcher shorthand (manual caps / explicit provider / quota
      // registry) applies to a supplied instance exactly as it does to
      // one created below — otherwise `placement: new Placement(...)`
      // plus `quotaRegistry` would silently leave the instance's
      // account provider unset and capacity forever unknown.
      const shorthandProvider = shorthand.accountProvider
        ?? (typeof shorthand.accounts === "function" ? shorthand.accounts : undefined);
      if (shorthandProvider) placement.setAccountProvider(shorthandProvider);
      const manualSource = shorthand.manualCaps
        ?? (shorthand.accounts && typeof shorthand.accounts === "object" ? shorthand.accounts : undefined);
      if (manualSource) {
        const entries = manualSource instanceof Map ? manualSource.entries() : Object.entries(manualSource);
        for (const [key, entry] of entries) placement.setAccountCap(key, undefined, entry);
      }
      if ((deckClient || suppliedGrantManager) && !placement.grantManager && !suppliedGrantManager) {
        placement.grantManager = new DeckGrantManager({
          client: deckClient,
          now,
          store: revokeStore ?? this.#grantRevokeStore(),
          grantTtlMs: grantTtlMs ?? leaseMs,
          retryBaseMs: grantRetryBaseMs,
          retryMaxMs: grantRetryMaxMs,
        });
      }
    } else if (placement !== null && placement !== undefined) {
      if (typeof placement !== "object" || Array.isArray(placement)) {
        throw new TypeError("placement must be a Placement instance or a config object");
      }
      const { deckGrants: pDeck, grantClient: pGrantClient, deck: pDeckAlias, ...placementConfig } = placement;
      const client = deckClient ?? pDeck ?? pGrantClient ?? pDeckAlias ?? null;
      let manager = suppliedGrantManager ?? placementConfig.grantManager ?? null;
      if (!manager && client) {
        manager = new DeckGrantManager({
          client,
          now,
          store: revokeStore ?? placementConfig.revokeStore ?? placementConfig.grantRevokeStore ?? this.#grantRevokeStore(),
          grantTtlMs: grantTtlMs ?? placementConfig.grantTtlMs ?? leaseMs,
          retryBaseMs: grantRetryBaseMs ?? placementConfig.grantRetryBaseMs,
          retryMaxMs: grantRetryMaxMs ?? placementConfig.grantRetryMaxMs,
        });
      }
      this.#placement = new Placement({
        now: placementConfig.now ?? now,
        ...placementConfig,
        ...shorthand,
        grantManager: manager ?? undefined,
      });
      if (manager) this.#placement.grantManager = manager;
    } else if (Object.keys(shorthand).length > 0 || deckClient || suppliedGrantManager) {
      let manager = suppliedGrantManager ?? null;
      if (!manager && deckClient) {
        manager = new DeckGrantManager({
          client: deckClient,
          now,
          store: revokeStore ?? this.#grantRevokeStore(),
          grantTtlMs: grantTtlMs ?? leaseMs,
          retryBaseMs: grantRetryBaseMs,
          retryMaxMs: grantRetryMaxMs,
        });
      }
      this.#placement = new Placement({ now, ...shorthand, grantManager: manager ?? undefined });
      if (manager) this.#placement.grantManager = manager;
    }
    this.#grantManager = suppliedGrantManager ?? this.#placement?.grantManager ?? null;
    if (this.#grantManager && this.#placement && !this.#placement.grantManager) {
      this.#placement.grantManager = this.#grantManager;
    }
  }

  /** The configured Placement, or null when placement is not enabled. */
  get placement() { return this.#placement; }

  /** The centralized quota registry feeding placement, or null when none was supplied. */
  get quotaRegistry() { return this.#quotaRegistry; }

  /** The Deck grant manager, or null when no grant client is configured. */
  get grantManager() { return this.#grantManager ?? this.#placement?.grantManager ?? null; }

  /** The configured pre-terminal hook, or null when none is configured. */
  get preTerminalHook() { return this.#preTerminalHook; }

  /** The configured deferred-publication recoverer, or null when none. */
  get recoverDeferredPublication() { return this.#recoverDeferredPublication; }

  /** The configured VPS fenced outbox (portable staging receiver), or null. */
  get outbox() { return this.#outbox; }

  /** Resolved tailnet listener config, or null when remote access is off. */
  get tailnet() { return this.#tailnet; }

  // SQLite-backed pending-revoke store for the DeckGrantManager: a revoke
  // that met a Deck outage is retried after a restart on the same file.
  #grantRevokeStore() {
    const db = this.#db;
    const toRecord = (row) => ({
      jobId: row.job_id,
      grantId: row.grant_id ?? null,
      grant: row.grant_json ? JSON.parse(row.grant_json) : null,
      terminalStatus: row.terminal_status ?? null,
      attempts: row.attempts,
      nextAttemptAt: row.next_attempt_at,
      lastError: row.last_error ?? null,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    });
    return {
      listPending: () => db.prepare(
        "SELECT * FROM pending_grant_revokes ORDER BY created_at ASC, job_id ASC",
      ).all().map(toRecord),
      putPending: (record) => {
        db.prepare(
          `INSERT INTO pending_grant_revokes (job_id, grant_id, grant_json, terminal_status, attempts, next_attempt_at, last_error, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(job_id) DO UPDATE SET grant_id = excluded.grant_id, grant_json = excluded.grant_json,
             terminal_status = excluded.terminal_status, attempts = excluded.attempts,
             next_attempt_at = excluded.next_attempt_at, last_error = excluded.last_error,
             updated_at = excluded.updated_at`,
        ).run(
          record.jobId, record.grantId ?? null, record.grant ? JSON.stringify(record.grant) : null,
          record.terminalStatus ?? null, record.attempts ?? 0, record.nextAttemptAt,
          record.lastError ?? null, record.createdAt, record.updatedAt,
        );
      },
      deletePending: (jobId) => {
        db.prepare("DELETE FROM pending_grant_revokes WHERE job_id = ?").run(jobId);
      },
    };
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
    // Placed claims durably mark the one free slot they reserved, so the
    // matching terminal restore releases exactly that slot — even after
    // a restart. Legacy claims never reserved one (the column stays 0).
    if (!columns.has("slot_reserved")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN slot_reserved INTEGER NOT NULL DEFAULT 0");
    }
    // Failed adapter runs persist their structured failure (exit code /
    // signal plus capped, scrubbed stdout/stderr tails) so a later
    // status read can explain the failure. Legacy rows keep null.
    if (!columns.has("failure_json")) {
      this.#db.exec("ALTER TABLE jobs ADD COLUMN failure_json TEXT");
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

  // Databases created before pull-node registration lack the node
  // snapshot/credential columns and the enrolment token table; add them
  // in place so reopening an existing file keeps every node row. Legacy
  // rows keep a null credential hash (unbound) and state 'active'.
  #ensureNodeColumns() {
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(nodes)").all().map((row) => row.name),
    );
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

  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#db.close();
  }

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

  #nodeRecord(row) {
    return {
      nodeId: row.node_id,
      id: row.node_id,
      capabilities: JSON.parse(row.capabilities_json ?? "[]"),
      labels: JSON.parse(row.labels_json ?? "{}"),
      kind: row.kind ?? DEFAULT_NODE_KIND,
      state: row.state ?? "active",
      draining: this.#isDraining(row),
      available: row.available === 1,
      capacity: row.total_weight === null
        ? null
        : { totalWeight: row.total_weight, availableWeight: row.available_weight },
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
    this.#restoreCapacity(row);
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

  #record(row, extra = {}) {
    const lastSeq = row.next_seq - 1;
    const failure = this.#failureOf(row);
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
      ...(failure ? { failure } : {}),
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

  #statusSnapshot(row) {
    const failure = this.#failureOf(row);
    return {
      contractVersion: CONTRACT_VERSION,
      jobId: row.job_id,
      status: row.status,
      // validateJobStatus requires a reason for queued; keep one present.
      reason: row.status === "queued" ? (row.status_reason ?? QUEUED_REASON) : (row.status_reason ?? null),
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
      `UPDATE jobs SET owner_id = ?, job_json = ?, status = ?, status_reason = ?, original_node_id = ?,
         current_node_id = ?, attempt_id = ?, lease_id = ?,
         lease_acquired_at = ?, lease_expires_at = ?, slot_reserved = ?,
         fencing_token = ?, next_seq = ?, wake_target_json = ?, failure_json = ?, updated_at = ? WHERE job_id = ?`,
    ).run(
      row.owner_id, row.job_json,
      row.status, row.status_reason ?? null, row.original_node_id ?? null,
      row.current_node_id ?? null, row.attempt_id ?? null, row.lease_id ?? null,
      row.lease_acquired_at ?? null, row.lease_expires_at ?? null, row.slot_reserved === 1 ? 1 : 0,
      row.fencing_token, row.next_seq, row.wake_target_json ?? null, row.failure_json ?? null, row.updated_at, row.job_id,
    );
  }

  // Commit the single terminal record for a job row inside an open
  // transaction: terminal event, status fields and the one outbox
  // delivery land atomically (the transactional outbox). Callers set the
  // final fencing token on the row first (complete keeps the holder's,
  // cancel and the lost sweep bump it) and persist capacity afterwards.
  // `callbackStatus`/`descriptors` are complete()'s deferred-publication
  // gate: with descriptors the delivery starts `held` and the durable
  // descriptors land in the same transaction, so a crash after the
  // filesystem rename but before activation is recoverable from the
  // persisted descriptors alone.
  #commitTerminal(row, { status, reason = null, exitCode, failure = null, callbackStatus = "pending", descriptors = null } = {}) {
    // Defense in depth: the worker already scrubbed and capped the
    // tails, but a completion arriving over the wire is re-normalized
    // here (pattern scrub + cap) before anything is persisted, and a
    // failure is only ever stored on a failed terminal record.
    let storedFailure = null;
    if (status === "failed" && failure) {
      storedFailure = normalizeFailure(failure);
      if (storedFailure && storedFailure.exitCode === null && Number.isInteger(exitCode)) {
        storedFailure = { ...storedFailure, exitCode };
      }
      if (storedFailure && storedFailure.exitCode === 0 && storedFailure.signal === null) {
        storedFailure = null;
      }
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
    // Every terminal commit frees the placement reservation too (idempotent:
    // a job claimed before placement was enabled simply has none), so node
    // weight and account quota are usable by the next claim immediately —
    // including while a Deck grant revoke is still retrying (see the
    // terminal hooks, which run after this transaction commits). A placed
    // claim also reserved one free slot (marked durably on the job row);
    // its terminal releases exactly that slot, whatever the weight path
    // does. Legacy claims reserved no slot and release none.
    this.#placement?.release(row.job_id);
    const nodeId = row.current_node_id;
    if (!nodeId) return;
    const hadSlot = row.slot_reserved === 1;
    if (hadSlot) {
      row.slot_reserved = 0;
      this.#db.prepare("UPDATE jobs SET slot_reserved = 0 WHERE job_id = ?").run(row.job_id);
    }
    const node = this.#db.prepare("SELECT * FROM nodes WHERE node_id = ?").get(nodeId);
    if (!node) return;
    if (node.available_weight !== null && node.total_weight !== null) {
      const job = JSON.parse(row.job_json);
      const restored = Math.min(node.total_weight, node.available_weight + (job.weight ?? 0));
      this.#db.prepare("UPDATE nodes SET available_weight = ? WHERE node_id = ?").run(restored, nodeId);
    }
    if (hadSlot && node.free_slots !== null) {
      this.#db.prepare("UPDATE nodes SET free_slots = free_slots + 1 WHERE node_id = ?").run(nodeId);
    }
  }

  // -- weighted placement / Deck grants -----------------------------------------

  // Fresh placement inputs from the durable rows: node snapshots, account
  // usage summed over running jobs, and queued Dealer work awaiting a slot.
  // Read inside the claim transaction for the authoritative decision, and
  // outside it only to decide which jobs are worth a Deck grant check.
  #placementContext() {
    const nodes = this.#db.prepare("SELECT * FROM nodes ORDER BY enrolled_at ASC, node_id ASC")
      .all().map((row) => this.#nodeRecord(row));
    const accountUsage = {};
    const accountUsageEntries = [];
    for (const row of this.#db.prepare("SELECT job_json, lease_acquired_at FROM jobs WHERE status = 'running'").all()) {
      const job = JSON.parse(row.job_json);
      const key = `${job.clientId}:${job.accountId}`;
      accountUsage[key] = (accountUsage[key] ?? 0) + (job.weight ?? 0);
      // Timed split for placement: a quota reading already counts work
      // granted before it was taken, so placement adds only grants at/
      // after the reading on top of the observed usage.
      accountUsageEntries.push({
        clientId: job.clientId ?? null,
        accountId: job.accountId ?? null,
        weight: job.weight ?? 0,
        startedAt: row.lease_acquired_at ?? null,
      });
    }
    let waitingDealerCount = 0;
    let waitingDealerWeight = 0;
    const waitingDealerJobs = [];
    const waitingPinnedJobs = [];
    for (const row of this.#db.prepare(
      "SELECT job_json, original_node_id FROM jobs WHERE status = 'queued'",
    ).all()) {
      const job = JSON.parse(row.job_json);
      const withAffinity = () => {
        const copy = { ...job };
        if (row.original_node_id && !job.constraints?.affinityNodeId && !job.constraints?.nodeId) {
          copy.constraints = { ...(job.constraints ?? {}), affinityNodeId: row.original_node_id };
        }
        return copy;
      };
      if (isDealerWork(job)) {
        waitingDealerCount += 1;
        waitingDealerWeight += job.weight ?? 0;
        // Carry the recorded-node affinity into the job so per-node
        // Dealer eligibility sees exactly what a claim on that node sees.
        waitingDealerJobs.push(withAffinity());
      }
      // Explicitly `host:vps`-pinned queued work holds the configured
      // fleet-pool VPS reserve on nodes it actually fits (NOT-1311).
      const jobLabels = isPlainLabelObject(job.constraints?.labels) ? job.constraints.labels
        : isPlainLabelObject(job.labels) ? job.labels : {};
      if (jobLabels.host === "vps") waitingPinnedJobs.push(withAffinity());
    }
    return { nodes, accountUsage, accountUsageEntries, waitingDealerCount, waitingDealerWeight, waitingDealerJobs, waitingPinnedJobs };
  }

  #placementEvaluate({ job, jobId, nodeId, affinityNodeId, context, grantStatus, waitingDealerJobs, waitingPinnedJobs }) {
    return this.#placement.evaluate({
      job,
      jobId,
      nodeId,
      affinityNodeId: affinityNodeId ?? null,
      nodes: context.nodes,
      accountUsage: context.accountUsage,
      accountUsageEntries: context.accountUsageEntries,
      waitingDealerCount: context.waitingDealerCount,
      waitingDealerWeight: context.waitingDealerWeight,
      waitingDealerJobs: waitingDealerJobs ?? context.waitingDealerJobs,
      waitingPinnedJobs: waitingPinnedJobs ?? context.waitingPinnedJobs,
      grantStatus,
      useReservations: false,
    });
  }

  // Revoke a terminal job's Deck grant after its commit has landed. The
  // manager never throws for a Deck outage (it enqueues a durable retry),
  // and this hook additionally guards the already-committed terminal
  // record: a grant problem can never un-commit or lose a terminal job.
  async #revokeGrantTerminal(jobId, status) {
    const manager = this.grantManager;
    if (!manager) return null;
    let grantId = null;
    try {
      const row = this.#jobRow(jobId);
      grantId = row ? (JSON.parse(row.job_json).grantId ?? null) : null;
    } catch { grantId = null; }
    try {
      return await manager.revokeForJob(jobId, { status, grantId });
    } catch {
      return null;
    }
  }

  /**
   * Weighted capacity for `capacity(client, account, weight, labels)` or a
   * query/job object, against the enrolled nodes and running account usage
   * in this dispatcher. With placement enabled this is the same evaluation
   * `claimNext` admits by; without it, account status reports `unknown`
   * (distinctly from a capped zero) rather than inventing a quota. When a
   * `jobId`/`job` with a grant is named and a Deck grant client is
   * configured, the grant is checked through Deck and folded in as
   * `grantStatus` (`allowed`/`denied`/`unknown`).
   */
  async capacity(...args) {
    const query = normalizePlacementQuery(...args);
    const context = this.#placementContext();
    const placement = this.#placement ?? new Placement({ now: this.#now });
    let grantStatus = query.grantStatus;
    const manager = this.grantManager;
    if (manager && (query.jobId || query.job) && grantStatus === undefined) {
      const check = await manager.check({ jobId: query.jobId, job: query.job, grantId: query.grantId });
      grantStatus = check.status;
    }
    // A waiting Dealer job whose grant Deck explicitly denies can never
    // take the held slot, so it reserves nothing; an unknown (outage)
    // result keeps the hold. Only the dispatcher's own queued list is
    // filtered — a caller-supplied list is taken as given.
    let waitingDealerJobs = query.waitingDealerJobs ?? context.waitingDealerJobs;
    let waitingPinnedJobs = query.waitingPinnedJobs ?? context.waitingPinnedJobs;
    if (manager && query.waitingDealerJobs === undefined && waitingDealerJobs.length > 0) {
      const kept = [];
      for (const dealerJob of waitingDealerJobs) {
        const check = await manager.check({ jobId: dealerJob.id, job: dealerJob, grantId: dealerJob.grantId });
        if (check.status !== "denied") kept.push(dealerJob);
      }
      waitingDealerJobs = kept;
    }
    // A pinned job whose grant Deck explicitly denies can never take
    // the reserved VPS capacity, so it holds no reserve either.
    if (manager && query.waitingPinnedJobs === undefined && waitingPinnedJobs.length > 0) {
      const kept = [];
      for (const pinnedJob of waitingPinnedJobs) {
        const check = await manager.check({ jobId: pinnedJob.id, job: pinnedJob, grantId: pinnedJob.grantId });
        if (check.status !== "denied") kept.push(pinnedJob);
      }
      waitingPinnedJobs = kept;
    }
    return placement.evaluate({
      ...query,
      nodes: query.nodes ?? context.nodes,
      accountUsage: query.accountUsage ?? context.accountUsage,
      accountUsageEntries: query.accountUsageEntries ?? context.accountUsageEntries,
      waitingDealerCount: query.waitingDealerCount ?? context.waitingDealerCount,
      waitingDealerWeight: query.waitingDealerWeight ?? context.waitingDealerWeight,
      waitingDealerJobs,
      waitingPinnedJobs,
      grantStatus,
      useReservations: false,
    });
  }

  // -- fleet snapshot / health events -------------------------------------------
  //
  // The fleet projection reads only ids, statuses, reasons, weights and
  // quota numbers from the stored rows: job JSON is narrowed to
  // client/account/weight before it reaches the builder, so prompts,
  // wake targets and grant references never enter a snapshot. Accounts
  // are resolved once per (client, account) through placement against
  // running usage, so each account is counted once however many nodes
  // or jobs name it.

  #buildFleetSnapshot() {
    const at = this.#now();
    const context = this.#placementContext();
    const jobRows = this.#db.prepare(
      "SELECT * FROM jobs ORDER BY created_at ASC, job_id ASC",
    ).all();
    const jobs = jobRows.map((row) => {
      const job = JSON.parse(row.job_json);
      return {
        jobId: row.job_id,
        status: row.status,
        reason: row.status_reason ?? null,
        nodeId: row.current_node_id ?? null,
        originalNodeId: row.original_node_id ?? null,
        clientId: job.clientId ?? null,
        accountId: job.accountId ?? null,
        weight: job.weight ?? 1,
      };
    });
    const placement = this.#placement ?? new Placement({ now: this.#now });
    const pairs = new Map();
    const addPair = (clientId, accountId) => {
      if (!clientId && !accountId) return;
      pairs.set(JSON.stringify([clientId ?? null, accountId ?? null]), [clientId ?? null, accountId ?? null]);
    };
    for (const job of jobs) addPair(job.clientId, job.accountId);
    const manualCaps = this.#placement?.config?.manualCapsMap;
    if (manualCaps instanceof Map) {
      for (const key of manualCaps.keys()) {
        if (typeof key !== "string") continue;
        const colon = key.indexOf(":");
        if (colon >= 0) {
          addPair(key.slice(0, colon) || null, key.slice(colon + 1) || null);
        } else {
          const byAccount = jobs.find((j) => j.accountId === key);
          const byClient = jobs.find((j) => j.clientId === key);
          if (byAccount) addPair(byAccount.clientId, byAccount.accountId);
          else if (byClient) addPair(byClient.clientId, byClient.accountId);
          else addPair(null, key);
        }
      }
    }
    // Accounts known only to the quota registry (probed/observed, with
    // no job naming them yet) still project once, resolved through the
    // same placement evaluation below.
    if (this.#quotaRegistry) {
      for (const entry of this.#quotaRegistry.diagnostics().accounts) {
        addPair(entry.clientId, entry.accountId);
      }
    }
    const accounts = [];
    for (const [clientId, accountId] of pairs.values()) {
      const evaluation = placement.evaluate({
        clientId,
        accountId,
        weight: 1,
        nodes: context.nodes,
        accountUsage: context.accountUsage,
        accountUsageEntries: context.accountUsageEntries,
        useReservations: false,
      });
      accounts.push({
        clientId: evaluation.account.clientId,
        accountId: evaluation.account.accountId,
        status: evaluation.account.status,
        capWeight: evaluation.account.capWeight,
        usedWeight: evaluation.account.usedWeight,
      });
    }
    return projectFleetSnapshot({ nodes: context.nodes, jobs, accounts, now: at });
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
      this.#restoreCapacity(row);
      return this.#record(row, { deduplicated: false, event: appended });
    });
    if (appended) {
      this.#publishFleetHealth();
      this.#notify(jobId);
      await this.#revokeGrantTerminal(jobId, "canceled");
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
    this.grantManager?.updateLease(jobId, record.leaseExpiresAt);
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
    enrolmentToken, nodeId, capabilities = [], capacity, labels = {}, os, kind,
    freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, peerId, mcpEndpoint,
  } = {}) {
    if (typeof enrolmentToken !== "string" || enrolmentToken.length === 0) {
      fail("validation", "enrolmentToken must be a non-empty string");
    }
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind });
    this.#requireRemoteEnrolment(kind, peerId, mcpEndpoint);
    const boundPeerId = kind === TAILNET_NODE_KIND ? peerId : null;
    const boundMcpEndpoint = kind === TAILNET_NODE_KIND ? mcpEndpoint : null;
    const at = this.#now();
    const enrolCheck = validateNodeEnrol({
      contractVersion: CONTRACT_VERSION, nodeId, capabilities, capacity, labels, enrolledAt: at,
      ...(kind !== undefined ? { kind } : {}),
      ...(os !== undefined ? { os } : {}),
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
             credential_hash = ?, peer_id = ?, mcp_endpoint = ?, state = 'active', draining = 0, available = 1,
             total_weight = ?, available_weight = ?, enrolled_at = ?, heartbeat_at = ?
           WHERE node_id = ?`,
        ).run(JSON.stringify(capabilities), snap.labelsJson, snap.kind, snap.os,
          snap.freeCpu, snap.freeRamMb, snap.freeSlots, snap.load, snap.cliLogin, snap.cliAccount,
          credentialHash, boundPeerId, boundMcpEndpoint, capacity.totalWeight, capacity.availableWeight ?? capacity.totalWeight, at, at, nodeId);
      } else {
        this.#db.prepare(
          `INSERT INTO nodes (node_id, capabilities_json, available, total_weight, available_weight,
             enrolled_at, heartbeat_at, credential_hash, state, kind, labels_json, os,
             free_cpu, free_ram_mb, free_slots, load, cli_login, cli_account, peer_id, mcp_endpoint)
           VALUES (?, ?, 1, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(nodeId, JSON.stringify(capabilities), capacity.totalWeight,
          capacity.availableWeight ?? capacity.totalWeight, at, at, credentialHash, snap.kind,
          snap.labelsJson, snap.os, snap.freeCpu, snap.freeRamMb, snap.freeSlots, snap.load,
          snap.cliLogin, snap.cliAccount, boundPeerId, boundMcpEndpoint);
      }
      return { ...this.#nodeRecord(this.#requireNodeRow(nodeId)), credential };
    });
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
  async enrollNode({ nodeId, capabilities = [], capacity, labels, os, kind, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, peerId, mcpEndpoint } = {}) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind });
    this.#requireRemoteEnrolment(kind, peerId, mcpEndpoint);
    const at = this.#now();
    this.#tx(() => {
      const existing = this.#nodeRow(nodeId);
      if (existing && (existing.state ?? "active") === "removed") {
        fail("unauthorized", `node ${nodeId} has been removed; enrol again with a fresh enrolment token`);
      }
      const snap = this.#snapshotColumns({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount, kind });
      this.#db.prepare(
        `INSERT INTO nodes (node_id, capabilities_json, available, total_weight, available_weight, enrolled_at, heartbeat_at,
           state, kind, labels_json, os, free_cpu, free_ram_mb, free_slots, load, cli_login, cli_account, peer_id, mcp_endpoint)
         VALUES (?, ?, 1, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(node_id) DO UPDATE SET capabilities_json = excluded.capabilities_json,
           available = 1, state = 'active', draining = 0, total_weight = excluded.total_weight,
           available_weight = excluded.available_weight, heartbeat_at = excluded.heartbeat_at,
           kind = excluded.kind, labels_json = excluded.labels_json, os = excluded.os,
           free_cpu = excluded.free_cpu, free_ram_mb = excluded.free_ram_mb,
           free_slots = excluded.free_slots, load = excluded.load,
           cli_login = excluded.cli_login, cli_account = excluded.cli_account,
           peer_id = excluded.peer_id, mcp_endpoint = excluded.mcp_endpoint`,
      ).run(nodeId, JSON.stringify(capabilities), capacity?.totalWeight ?? null,
        capacity?.availableWeight ?? capacity?.totalWeight ?? null, at, at, snap.kind,
        snap.labelsJson ?? "{}", snap.os, snap.freeCpu, snap.freeRamMb, snap.freeSlots,
        snap.load, snap.cliLogin, snap.cliAccount,
        kind === TAILNET_NODE_KIND ? peerId : null,
        kind === TAILNET_NODE_KIND ? mcpEndpoint : null);
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    // Enrolment is a recovery observation for a returning node.
    const enrolled = this.#nodeRecord(this.#requireNodeRow(nodeId));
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
    const out = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
      this.#db.prepare("UPDATE nodes SET state = 'draining', available = 0, draining = 1 WHERE node_id = ?").run(nodeId);
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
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
    const out = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
      if ((row.state ?? "active") === "draining") {
        this.#db.prepare("UPDATE nodes SET state = 'active', available = 1, draining = 0 WHERE node_id = ?").run(nodeId);
      } else {
        this.#db.prepare("UPDATE nodes SET draining = 0 WHERE node_id = ?").run(nodeId);
      }
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    this.#publishFleetHealth();
    return out;
  }

  /**
   * Remove a node: revokes its credential (later heartbeat/claim calls
   * fail `unauthorized`, even with the former credential) and marks its
   * running jobs `lost` exactly once. The node may enrol again later
   * under a fresh single-use token.
   */
  async removeNode({ nodeId, credential, peerId } = {}) {
    const lostJobIds = [];
    const record = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
      const running = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'running' AND current_node_id = ? ORDER BY created_at ASC, job_id ASC",
      ).all(nodeId);
      for (const candidate of running) {
        const jobRow = { ...candidate };
        if (this.#markJobLostTx(jobRow, "node removed")) lostJobIds.push(jobRow.job_id);
      }
      this.#db.prepare(
        "UPDATE nodes SET state = 'removed', available = 0, draining = 0, credential_hash = NULL, peer_id = NULL, mcp_endpoint = NULL WHERE node_id = ?",
      ).run(nodeId);
      return this.#nodeRecord(this.#requireNodeRow(nodeId));
    });
    this.#publishFleetHealth();
    for (const jobId of lostJobIds) this.#notify(jobId);
    for (const jobId of lostJobIds) await this.#revokeGrantTerminal(jobId, "lost");
    return { ...record, lostJobIds };
  }

  /**
   * Record a pull-node heartbeat: OS, labels, free CPU/RAM/slots, load,
   * CLI login/account and capacity when supplied (partial snapshots merge
   * into the stored record). Renews the lease (`now + leaseMs`) of each
   * reported running job still held unexpired by this node; an already
   * expired lease is never resurrected. A heartbeat revives an offline
   * node to active (lost jobs stay lost) but never clears a drain: a
   * drained node that went offline heartbeats back to `draining`.
   */
  async heartbeatNode({
    nodeId, credential, peerId, capacity, runningJobIds = [], os, labels, freeCpu, freeRamMb,
    freeSlots, load, cliLogin, cliAccount, ts,
  } = {}) {
    if (ts !== undefined && !Number.isFinite(ts)) fail("validation", "ts must be a finite number when present");
    if (!Array.isArray(runningJobIds) || runningJobIds.some((v) => typeof v !== "string" || v.length === 0)) {
      fail("validation", "runningJobIds must be an array of non-empty strings");
    }
    this.#validateSnapshotFields({ os, labels, freeCpu, freeRamMb, freeSlots, load, cliLogin, cliAccount });
    const at = this.#now();
    const record = this.#tx(() => {
      const row = this.#requireNodeRow(nodeId);
      this.#checkNodeCredential(row, credential, peerId);
      const state = this.#isDraining(row) ? "draining" : "active";
      const available = state === "draining" ? 0 : 1;
      // Weight reconcile: a placed claim decremented available weight
      // locally, so a heartbeat snapshot cannot resurrect that weight
      // while the job is still running here — it can only lower the
      // count (and never above total minus the running placed weight).
      // With no placed weight outstanding (or without placement), the
      // reported count is stored verbatim and fully reconciles the node.
      const reportedTotalWeight = capacity?.totalWeight ?? null;
      let effectiveAvailableWeight = capacity?.availableWeight ?? null;
      if (this.#placement && (effectiveAvailableWeight !== null || reportedTotalWeight !== null)) {
        const reservedWeight = this.#db.prepare(
          "SELECT job_json FROM jobs WHERE status = 'running' AND current_node_id = ? AND slot_reserved = 1",
        ).all(nodeId).reduce((sum, r) => sum + (JSON.parse(r.job_json).weight ?? 0), 0);
        if (reservedWeight > 0) {
          const newTotalWeight = reportedTotalWeight ?? row.total_weight;
          const caps = [];
          if (effectiveAvailableWeight !== null) caps.push(effectiveAvailableWeight);
          if (row.available_weight !== null) caps.push(row.available_weight);
          if (newTotalWeight !== null && newTotalWeight !== undefined) {
            caps.push(Math.max(0, newTotalWeight - reservedWeight));
          }
          effectiveAvailableWeight = Math.max(0, Math.min(...caps));
        }
      }
      const sets = ["state = ?", "available = ?", "heartbeat_at = ?",
        "total_weight = COALESCE(?, total_weight)", "available_weight = COALESCE(?, available_weight)"];
      const params = [state, available, at, reportedTotalWeight, effectiveAvailableWeight];
      const put = (column, value) => {
        if (value !== undefined) { sets.push(`${column} = ?`); params.push(value); }
      };
      put("os", os);
      if (labels !== undefined) { sets.push("labels_json = ?"); params.push(JSON.stringify(labels)); }
      put("free_cpu", freeCpu);
      put("free_ram_mb", freeRamMb);
      // Slot reconcile: a placed claim reserved a slot locally, so a
      // heartbeat snapshot cannot resurrect it while that job is still
      // running here — it can only lower the count. With no reserved
      // slot outstanding (or without placement), the reported count is
      // stored verbatim and fully reconciles the node.
      let effectiveFreeSlots = freeSlots;
      if (freeSlots !== undefined && this.#placement && row.free_slots !== null) {
        const reservedRunning = this.#db.prepare(
          "SELECT COUNT(*) AS n FROM jobs WHERE status = 'running' AND current_node_id = ? AND slot_reserved = 1",
        ).get(nodeId).n;
        if (reservedRunning > 0) effectiveFreeSlots = Math.min(freeSlots, row.free_slots);
      }
      put("free_slots", effectiveFreeSlots);
      put("load", load);
      put("cli_login", cliLogin);
      put("cli_account", cliAccount);
      params.push(nodeId);
      this.#db.prepare(`UPDATE nodes SET ${sets.join(", ")} WHERE node_id = ?`).run(...params);
      const renewedJobIds = [];
      for (const jobId of runningJobIds) {
        const job = this.#db.prepare("SELECT * FROM jobs WHERE job_id = ?").get(jobId);
        if (!job) continue;
        if (job.current_node_id !== nodeId || job.status !== "running") continue;
        if (job.lease_id == null || job.lease_expires_at == null) continue;
        if (at >= job.lease_expires_at) continue;
        this.#db.prepare("UPDATE jobs SET lease_expires_at = ?, updated_at = ? WHERE job_id = ?")
          .run(at + this.#leaseMs, at, jobId);
        renewedJobIds.push(jobId);
      }
      return {
        ...this.#nodeRecord(this.#requireNodeRow(nodeId)),
        ts: at, runningJobIds: [...runningJobIds], renewedJobIds,
      };
    });
    // Keep tracked Deck-grant leases in step with heartbeat renewals, so
    // half-TTL renewal only ever fires for a lease that is still live.
    const manager = this.grantManager;
    if (manager) {
      for (const renewedJobId of record.renewedJobIds) manager.updateLease(renewedJobId, at + this.#leaseMs);
    }
    // A heartbeat is a recovery observation: it rearms lost-node and
    // login incidents for this node (and publishes an expired login when
    // the heartbeat clears cliLogin), exactly once per incident.
    this.#publishFleetHealth();
    return record;
  }

  /**
   * Expire stale leases without replay. A node with no heartbeat for
   * STALE_AFTER_MS (60s; the boundary itself counts) is marked offline,
   * and every running job it holds — plus any running job whose lease
   * has lapsed on a still-live node — is marked `lost` exactly once:
   * the fence is bumped, one terminal record is committed, partial logs
   * are retained, and the job is never requeued or auto-retried. A
   * repeat sweep appends nothing.
   */
  async expireStaleNodes() {
    const at = this.#now();
    const lostJobIds = [];
    const lostJobs = [];
    const offlineNodeIds = [];
    this.#tx(() => {
      const nodes = this.#db.prepare(
        "SELECT * FROM nodes WHERE state IN ('active', 'draining') ORDER BY node_id ASC",
      ).all();
      const stale = new Set();
      for (const node of nodes) {
        const lastSeen = node.heartbeat_at ?? node.enrolled_at;
        if (lastSeen != null && at - lastSeen >= STALE_AFTER_MS) {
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
        const leaseExpired = candidate.lease_expires_at != null && at >= candidate.lease_expires_at;
        if (!nodeStale && !leaseExpired) continue;
        const row = { ...candidate };
        const reason = nodeStale ? "node heartbeat expired" : "lease expired";
        if (this.#markJobLostTx(row, reason)) {
          lostJobIds.push(row.job_id);
          lostJobs.push(this.#record(row));
        }
      }
    });
    // Publish one node_lost event per newly offline node; repeating the
    // sweep while the node stays lost publishes nothing further.
    this.#publishFleetHealth();
    for (const jobId of lostJobIds) this.#notify(jobId);
    for (const jobId of lostJobIds) await this.#revokeGrantTerminal(jobId, "lost");
    return { at, expiredAt: at, offlineNodeIds, lostJobIds, lostJobs };
  }

  /** Alias for expireStaleNodes. */
  async expireStaleLeases() { return this.expireStaleNodes(); }

  /**
   * Atomic claim hook: serialized on a promise chain + BEGIN IMMEDIATE.
   * Picks the oldest queued job whose required capabilities the node has
   * (and whose weight fits). Records the original node on first claim.
   */
  async claimNext({ nodeId, credential, peerId } = {}) {
    const run = async () => {
      const out = this.#placement
        ? await this.#claimNextPlaced(nodeId, credential, peerId)
        : this.#claimNextTx(nodeId, credential, peerId);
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

  /**
   * Placed claim: serialized on the claim chain (so the async Deck grant
   * check cannot interleave with a contending claim), then re-evaluated
   * and reserved inside one BEGIN IMMEDIATE transaction — the placement
   * fit check, the job's running transition and the node's weight
   * decrement commit atomically, so only fitting work starts. Grant
   * checks run only for jobs that already fit this node: an explicit
   * denial fails closed (the job stays queued, unstarted) and a Deck
   * outage reports unknown and likewise leaves it queued — one queued
   * job, never lost or duplicated, process alive.
   */
  async #claimNextPlaced(nodeId, credential, peerId) {
    // Pre-check keeps credential/drain/offline error semantics identical
    // to the legacy path (a placed no-fit returns null, a bad node throws).
    this.#requireClaimableNode(nodeId, credential, peerId);
    const manager = this.grantManager;
    const allowed = new Map();
    // Jobs Deck explicitly denied. A denied Dealer job can never take
    // the slot it would otherwise hold, so once a denial is known the
    // pre-check re-evaluates with that job removed from the waiting
    // Dealer list — otherwise an admissible normal job behind the hold
    // would never even reach its own grant check. An outage (unknown)
    // keeps the hold: that Dealer job may become claimable on recovery.
    const grantDenied = new Set();
    {
      const context = this.#placementContext();
      const candidates = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      const checked = new Set();
      const checkAdmissible = async (waitingDealerJobs, waitingPinnedJobs) => {
        for (const candidate of candidates) {
          if (checked.has(candidate.job_id)) continue;
          const job = JSON.parse(candidate.job_json);
          const evaluation = this.#placementEvaluate({
            job, jobId: candidate.job_id, nodeId,
            affinityNodeId: candidate.original_node_id ?? undefined, context,
            waitingDealerJobs,
            waitingPinnedJobs,
          });
          if (!evaluation.admissible) continue;
          checked.add(candidate.job_id);
          const grantCheck = manager
            ? await manager.check({ jobId: candidate.job_id, job, grantId: job.grantId })
            : { status: "allowed", grant: null };
          if (grantCheck.status === "denied") grantDenied.add(candidate.job_id);
          if (grantCheck.status !== "allowed") continue;
          allowed.set(candidate.job_id, grantCheck);
        }
      };
      await checkAdmissible(context.waitingDealerJobs, context.waitingPinnedJobs);
      while (manager && grantDenied.size > 0) {
        const filtered = context.waitingDealerJobs.filter((job) => !grantDenied.has(job.id));
        const filteredPinned = context.waitingPinnedJobs.filter((job) => !grantDenied.has(job.id));
        if (filtered.length === context.waitingDealerJobs.length
          && filteredPinned.length === context.waitingPinnedJobs.length) break;
        const before = checked.size;
        await checkAdmissible(filtered, filteredPinned);
        if (checked.size === before) break;
      }
    }
    if (allowed.size === 0 && manager) return null;
    let appended = null;
    let claimOut = null;
    let planned = null;
    let grantForClaim = null;
    const record = this.#tx(() => {
      const node = this.#requireClaimableNode(nodeId, credential, peerId);
      const capabilities = new Set(JSON.parse(node.capabilities_json));
      const context = this.#placementContext();
      const candidates = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      const reserveDealerJobs = context.waitingDealerJobs.filter(
        (job) => !grantDenied.has(job.id),
      );
      const reservePinnedJobs = context.waitingPinnedJobs.filter(
        (job) => !grantDenied.has(job.id),
      );
      for (const candidate of candidates) {
        if (manager && !allowed.has(candidate.job_id)) continue;
        const job = JSON.parse(candidate.job_json);
        const evaluation = this.#placementEvaluate({
          job, jobId: candidate.job_id, nodeId,
          affinityNodeId: candidate.original_node_id ?? undefined, context,
          grantStatus: "allowed",
          waitingDealerJobs: reserveDealerJobs,
          waitingPinnedJobs: reservePinnedJobs,
        });
        if (!evaluation.admissible) continue;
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
        // Reserve weight and one free slot in the same conditional update
        // as the fitting check, inside this transaction: a contending
        // claim that serialized after us re-reads free_slots = 0 and
        // cannot start. The slot marker on the job row pairs this
        // decrement with its release on the terminal commit.
        const reserved = this.#db.prepare(
          `UPDATE nodes
             SET available_weight = available_weight - ?, free_slots = free_slots - 1
           WHERE node_id = ? AND free_slots IS NOT NULL AND free_slots >= 1
             AND (available_weight IS NULL OR available_weight >= ?)`,
        ).run(job.weight, nodeId, job.weight);
        if (Number(reserved.changes) !== 1) continue;
        row.slot_reserved = 1;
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
          capacity: node.total_weight === null
            ? { totalWeight: 1_000_000, availableWeight: 1_000_000 }
            : { totalWeight: node.total_weight, availableWeight: Math.max(node.available_weight, job.weight) },
          labels: JSON.parse(node.labels_json ?? "{}"),
          enrolledAt: node.enrolled_at,
        };
        claimOut = createClaim({
          claimId: this.#generateId("claim"), nodeId, jobId: row.job_id,
          weight: job.weight, lease,
        }, { job, node: enrol, now: this.#now });
        planned = {
          jobId: row.job_id, nodeId,
          clientId: job.clientId, accountId: job.accountId,
          grantId: job.grantId ?? null,
          weight: job.weight, labels: { ...evaluation.labels },
          reservedAt: at,
        };
        grantForClaim = allowed.get(row.job_id) ?? null;
        return this.#record(row);
      }
      return null;
    });
    if (!record || !planned) return null;
    // Record the reservation and track the Deck grant only after the claim
    // has committed, still inside this serialized claim step.
    this.#placement.recordReservation(planned);
    if (manager) {
      manager.register({
        jobId: planned.jobId,
        grant: grantForClaim?.grant ?? undefined,
        grantId: planned.grantId ?? grantForClaim?.grantId ?? null,
        leaseExpiresAt: record.leaseExpiresAt,
        acquiredAt: record.leaseAcquiredAt,
      });
    }
    if (appended) this.#notify(record.jobId);
    return { ...record, claim: claimOut, lease: claimOut.lease, reservation: planned, snapshot: this.#statusSnapshot(this.#requireJob(record.jobId)) };
  }

  /** Alias for claimNext (outbound pull claim). */
  async claim(options) { return this.claimNext(options); }

  #claimNextTx(nodeId, credential, peerId) {
    if (typeof nodeId !== "string" || nodeId.length === 0) fail("validation", "nodeId must be a non-empty string");
    let appended = null;
    let claimOut = null;
    const record = this.#tx(() => {
      const node = this.#requireClaimableNode(nodeId, credential, peerId);
      const capabilities = new Set(JSON.parse(node.capabilities_json));
      const candidates = this.#db.prepare(
        "SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC",
      ).all();
      for (const candidate of candidates) {
        const job = JSON.parse(candidate.job_json);
        const required = job.constraints?.capabilities ?? [];
        if (!required.every((cap) => capabilities.has(cap))) continue;
        if ((node.kind ?? DEFAULT_NODE_KIND) === TAILNET_NODE_KIND) {
          if (!isRemoteOptInJob(job)) continue;
          // Placement-disabled remote claims keep the legacy label
          // boundary: effective labels (the `host:vps` default overlaid
          // with the job's) must match the node's labels, so a Mac never
          // takes default/host:vps work here. Fleet-by-default remote
          // placement is a placement-config behaviour (it needs the
          // rehearsal attestation), so it lives on the placed path.
          const nodeLabels = JSON.parse(node.labels_json ?? "{}");
          const jobLabels = isPlainLabelObject(job.constraints?.labels) ? job.constraints.labels
            : isPlainLabelObject(job.labels) ? job.labels : {};
          const effectiveLabels = { ...DEFAULT_PLACEMENT_LABELS, ...jobLabels };
          if (!Object.entries(effectiveLabels).every(([key, value]) => nodeLabels[key] === value)) continue;
        }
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
          labels: JSON.parse(node.labels_json ?? "{}"), enrolledAt: node.enrolled_at,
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

  async appendLog({ jobId, nodeId, credential, peerId, attemptId, fencingToken, stream, text } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, credential, peerId, (row) =>
      this.#insertEvent(row, { kind: "log", stream, text, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
  }

  async appendArtifact({ jobId, nodeId, credential, peerId, attemptId, fencingToken, artifactRef, mediaType, sizeBytes } = {}) {
    return this.#appendWorkerEvent(jobId, { nodeId, attemptId, fencingToken }, credential, peerId, (row) =>
      this.#insertEvent(row, { kind: "artifact", artifactRef, mediaType, sizeBytes, attemptId: row.attempt_id, nodeId: row.current_node_id, fencingToken: row.fencing_token }));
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
   * `<briefsRoot>/<leaderId>/<jobId>/` — never from node input.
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
   */
  async stageOutboxArtifact({
    jobId, nodeId, credential, peerId, attemptId, fencingToken,
    kind, mediaType, dataBase64, sha256, sizeBytes,
    leaderId, destination, resultFileName,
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
    if (kind === RESULT_KIND) {
      const declaredResult = declared.resultFileName ?? "result.json";
      if (resultFileName !== undefined && resultFileName !== declaredResult) {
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
        leaderId: leader,
        fence: {
          jobId,
          nodeId: row.current_node_id,
          attemptId: row.attempt_id,
          fencingToken: row.fencing_token,
          leaseExpiresAt: row.lease_expires_at,
        },
        kind,
        sourcePath: tmpPath,
        mediaType,
        sizeBytes: bytes.length,
        sha256: actualSha,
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
      this.#checkWorkerCredential(preRow, credential);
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
        event = this.#commitTerminal(row, {
          status, reason: reason ?? null, exitCode, failure,
          callbackStatus: gated ? "held" : "pending",
          descriptors: gated ? deferred.map((entry) => entry.descriptor) : null,
        });
        this.#restoreCapacity(row);
        return this.#record(row, { event, artifactRefs });
      });
    } catch (error) {
      await this.#abortDeferred(deferred);
      throw error;
    }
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
    await this.#revokeGrantTerminal(jobId, status);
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
   * node cleared, any placed slot/weight reservation restored exactly
   * as a terminal commit would — and the job returns to `queued` with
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
      releasingNodeId = row.current_node_id;
      row.fencing_token += 1;
      // Restore placed weight/slot and the placement reservation while
      // the holding node is still recorded (restore reads it), exactly
      // as the terminal commits do — no capacity is leaked by the wait.
      this.#restoreCapacity(row);
      row.status = "queued";
      row.status_reason = waitReason;
      row.current_node_id = null;
      row.lease_id = null;
      row.lease_acquired_at = null;
      row.lease_expires_at = null;
      row.slot_reserved = 0;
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
        const row = { ...candidate };
        row.fencing_token += 1;
        const event = this.#commitTerminal(row, { status: "lost", reason });
        this.#restoreCapacity(row);
        lost.push(row.job_id);
        swept.push({ ...this.#record(row, { event }), snapshot: this.#statusSnapshot(row) });
      }
    });
    if (lost.length > 0) this.#publishFleetHealth();
    for (const jobId of lost) this.#notify(jobId);
    for (const jobId of lost) await this.#revokeGrantTerminal(jobId, "lost");
    return swept;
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
          this.#activateHeld(jobId);
          results.push({ jobId, recovered: true, error: null });
        } catch (error) {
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
        if (!published) {
          const message = "deferred publication not yet durable at its destination";
          this.#recordHeldError(jobId, message);
          results.push({ jobId, recovered: false, error: message });
          continue;
        }
        this.#activateHeld(jobId);
        results.push({ jobId, recovered: true, error: null });
      } catch (error) {
        const message = error?.message ?? String(error);
        this.#recordHeldError(jobId, message);
        results.push({ jobId, recovered: false, error: message });
      }
    }
    return results;
  }

  async #dispatchDue(limit) {
    // Held deliveries recover (or stay held) before anything is
    // selected: a callback can never dispatch ahead of its bundle.
    await this.#recoverHeld();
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
   *   POST /nodes/:id/heartbeat     heartbeat (body: { credential?, capacity?, ...snapshot })
   *   POST /nodes/:id/drain         drain (body: { credential? })
   *   POST /nodes/:id/undrain       clear drain (body: { credential? })
   *   POST /nodes/:id/remove        remove (body: { credential? })
   *   POST /leases/expire           expire stale nodes/leases (60s without heartbeat)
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
            weight: query.weight !== undefined ? Number(query.weight) : 1,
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
