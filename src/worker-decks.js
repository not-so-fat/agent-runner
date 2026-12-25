// Shared worker-deck approvals: the dispatcher-owned caller policy
// (NOT-1485).
//
// An administrator approves worker decks once for a *caller* deck. The
// policy row for a caller holds the caller itself (always first) plus the
// ordered worker deck UUIDs approved for that caller. Every leader grant
// bound to the caller (see src/grants.js `caller_deck_id`) then shares
// that one policy: submissions are admitted only when the target deck is
// the caller or an approved worker AND the submitter's grant lists the
// target (grant membership, src/protocol.js). The dispatcher checks the
// current policy inside the admission and claim transactions (see
// src/jobs.js), so removing a worker takes effect immediately even for a
// stale grant that still lists it, and a queued job whose target was
// removed is never claimed. A policy edit never revokes any grant key.
//
// Storage: two tables in the dispatcher's own SQLite database, so the
// local CLI (`agent-runner worker-decks`, bin/agent-runner.js) and the
// running dispatcher share them without another service. Names are
// display data refreshed from the authenticated Deck catalog by UUID
// (box's admin integration supplies validated {id, name} pairs); approval
// is by UUID only, so a new deck reusing a name never inherits approval.
//
// Fail-closed rules:
//   - a missing policy row for a bound caller, or for any leader caller
//     after migration completion, is `worker_deck_policy_missing`;
//   - an explicit empty worker list (self-only) is a real row and survives
//     restart — it is not the same as a missing row;
//   - writers validate every target (UUID shape, no self target, catalog
//     ambiguity) and the expected revision before writing anything.

import { createRequire } from "node:module";

import { DECK_UUID_PATTERN } from "./grants.js";
import { grantDeckIds } from "./protocol.js";

export const WORKER_DECKS_CONTRACT = "agent-runner-worker-decks/1";
export const WORKER_DECKS_CATALOG_CONTRACT = "agent-runner-worker-decks-catalog/1";
export const WORKER_DECKS_VERSION = 1;

export const WORKER_DECK_POLICY_MISSING_CODE = "worker_deck_policy_missing";
export const WORKER_DECK_NOT_APPROVED_CODE = "worker_deck_not_approved";
export const WORKER_DECK_REVISION_CONFLICT_CODE = "worker_deck_revision_conflict";
export const WORKER_DECK_IMPORT_CONFLICT_CODE = "worker_deck_import_conflict";
export const WORKER_DECK_AMBIGUOUS_CODE = "worker_deck_ambiguous";
export const WORKER_DECK_SELF_TARGET_CODE = "worker_deck_self_target";

export const WORKER_DECK_SCHEMA = `
CREATE TABLE IF NOT EXISTS worker_deck_policies (
  caller_id TEXT PRIMARY KEY,
  caller_name TEXT NOT NULL,
  workers_json TEXT NOT NULL DEFAULT '[]',
  revision INTEGER NOT NULL DEFAULT 1,
  migrated INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS worker_deck_meta (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL
);`;

export class WorkerDeckError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "WorkerDeckError";
    this.code = code;
  }
}

function fail(code, message) {
  throw new WorkerDeckError(code, message);
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/** Normalize a deck UUID to lowercase; null when it is not a deck UUID. */
export function normalizeDeckId(value) {
  return typeof value === "string" && DECK_UUID_PATTERN.test(value)
    ? value.toLowerCase()
    : null;
}

/**
 * Validate one {id, name} deck pair. Returns a fresh normalized pair
 * (UUID lowercase, name trimmed). `label` names the entry in errors.
 */
export function validateDeckPair(value, label = "deck") {
  if (!isObject(value)) {
    fail("validation", `${label} must be an {id, name} object`);
  }
  const id = normalizeDeckId(value.id);
  if (!id) {
    fail("validation", `${label}.id must be a deck UUID, got ${JSON.stringify(value.id ?? null)}`);
  }
  if (!isNonEmptyString(value.name) || !value.name.trim()) {
    fail("validation", `${label}.name must be a non-empty string`);
  }
  return { id, name: value.name.trim() };
}

/**
 * Validate a pair-or-UUID worker/caller entry: a bare UUID string gets
 * its own UUID as the display name (the legacy "substitute the id"
 * fallback); an {id, name} object is validated as a pair.
 */
function entryPair(value, label) {
  if (typeof value === "string") {
    const id = normalizeDeckId(value);
    if (!id) fail("validation", `${label} must be a deck UUID or {id, name} pair, got ${JSON.stringify(value)}`);
    return { id, name: id };
  }
  return validateDeckPair(value, label);
}

function dedupeWorkers(workers) {
  const seen = new Set();
  const out = [];
  for (const worker of workers) {
    if (seen.has(worker.id)) continue;
    seen.add(worker.id);
    out.push(worker);
  }
  return out;
}

// -- catalog -----------------------------------------------------------------

/**
 * Parse a versioned Deck catalog (box's authenticated admin integration
 * exports it; Runner never talks to Deck for identity). Accepts the
 * versioned object `{contract, version, decks: [{id, name}...]}` or a
 * bare array of pairs. Duplicate UUIDs with different names, or one name
 * carried by two UUIDs, are ambiguous and rejected here so no later
 * resolution can silently pick one. Returns frozen
 * `{ byId: Map<id, name>, byName: Map<name, id[]>, decks: [...] }`.
 */
export function parseDeckCatalog(value) {
  let decksRaw;
  if (Array.isArray(value)) {
    decksRaw = value;
  } else if (isObject(value)) {
    if (value.contract !== undefined && value.contract !== WORKER_DECKS_CATALOG_CONTRACT) {
      fail("validation", `deck catalog contract must be ${WORKER_DECKS_CATALOG_CONTRACT}, got ${JSON.stringify(value.contract)}`);
    }
    decksRaw = value.decks;
  }
  if (!Array.isArray(decksRaw)) {
    fail("validation", "deck catalog must be an array of {id, name} pairs or {decks: [...]}");
  }
  const byId = new Map();
  const byName = new Map();
  const decks = [];
  decksRaw.forEach((entry, index) => {
    const pair = validateDeckPair(entry, `catalog deck ${index}`);
    const knownName = byId.get(pair.id);
    if (knownName !== undefined && knownName !== pair.name) {
      fail(WORKER_DECK_AMBIGUOUS_CODE, `deck catalog is ambiguous: ${pair.id} appears as both ${JSON.stringify(knownName)} and ${JSON.stringify(pair.name)}`);
    }
    if (knownName === undefined) {
      byId.set(pair.id, pair.name);
      decks.push(pair);
    }
    const ids = byName.get(pair.name) ?? [];
    if (!ids.includes(pair.id)) ids.push(pair.id);
    byName.set(pair.name, ids);
  });
  for (const [name, ids] of byName) {
    if (ids.length > 1) {
      fail(WORKER_DECK_AMBIGUOUS_CODE, `deck catalog is ambiguous: name ${JSON.stringify(name)} is carried by ${ids.length} decks (${ids.join(", ")}); refresh the catalog before resolving names`);
    }
  }
  return Object.freeze({ byId, byName, decks: Object.freeze(decks) });
}

/**
 * Resolve one CLI token to a validated {id, name} pair. Token forms:
 * a deck UUID, `name=uuid`, `uuid=name`, or a plain name resolved
 * through the catalog. A plain name without a catalog, a name the
 * catalog does not know, and a pair whose name disagrees with the
 * catalog for that UUID (stale) all fail closed.
 */
export function resolveDeckToken(token, catalog = null) {
  if (typeof token !== "string" || !token.trim()) {
    fail("validation", "deck reference must be a non-empty string (a deck UUID, name=uuid, uuid=name, or a catalog name)");
  }
  const text = token.trim();
  const asUuid = normalizeDeckId(text);
  if (asUuid) {
    if (catalog && catalog.byId.has(asUuid)) return { id: asUuid, name: catalog.byId.get(asUuid) };
    return { id: asUuid, name: asUuid };
  }
  const separator = text.indexOf("=");
  if (separator > 0 && separator < text.length - 1) {
    const left = text.slice(0, separator).trim();
    const right = text.slice(separator + 1).trim();
    const leftId = normalizeDeckId(left);
    const rightId = normalizeDeckId(right);
    let pair = null;
    if (rightId && !leftId) pair = { id: rightId, name: left };
    else if (leftId && !rightId) pair = { id: leftId, name: right };
    if (!pair) fail("validation", `deck reference ${JSON.stringify(text)} must be uuid, name=uuid, uuid=name, or a catalog name`);
    if (!pair.name) fail("validation", `deck reference ${JSON.stringify(text)} carries an empty name`);
    if (catalog) {
      const catalogName = catalog.byId.get(pair.id);
      if (catalogName === undefined) {
        fail("validation", `deck ${pair.id} is not in the supplied deck catalog (orphan UUID); refresh the catalog before writing policy`);
      }
      if (catalogName !== pair.name) {
        fail(WORKER_DECK_AMBIGUOUS_CODE, `deck reference ${JSON.stringify(text)} is stale: the catalog calls ${pair.id} ${JSON.stringify(catalogName)}; refresh names before writing policy`);
      }
    }
    return pair;
  }
  if (!catalog) {
    fail("validation", `deck name ${JSON.stringify(text)} cannot be resolved without a deck catalog (--catalog); supply validated UUID/name pairs`);
  }
  const ids = catalog.byName.get(text) ?? [];
  if (ids.length === 0) {
    fail("validation", `deck name ${JSON.stringify(text)} is not in the supplied deck catalog (missing); refresh the catalog before writing policy`);
  }
  if (ids.length > 1) {
    fail(WORKER_DECK_AMBIGUOUS_CODE, `deck name ${JSON.stringify(text)} is ambiguous in the catalog (${ids.join(", ")}); refresh the catalog before resolving names`);
  }
  return { id: ids[0], name: text };
}

// -- row helpers (operate on any node:sqlite handle, no transaction) --------

// The stored row shape returned to callers: caller-first decks, revision,
// and whether the row arrived via migration import.
function rowRecord(row) {
  const caller = { id: row.caller_id, name: row.caller_name };
  let workers = [];
  try {
    workers = JSON.parse(row.workers_json ?? "[]");
  } catch {
    workers = [];
  }
  return {
    caller,
    callerId: row.caller_id,
    workers,
    decks: [caller, ...workers],
    revision: Number(row.revision),
    migrated: row.migrated === 1,
    updatedAt: row.updated_at,
  };
}

/** The policy row for `callerId` from `db`, or null when no row exists. */
export function readWorkerDeckPolicy(db, callerId) {
  const id = normalizeDeckId(callerId);
  if (!id) return null;
  const row = db.prepare("SELECT * FROM worker_deck_policies WHERE caller_id = ?").get(id);
  return row ? rowRecord(row) : null;
}

/** Whether atomic migration import has completed in `db`. */
export function workerDeckMigrationComplete(db) {
  try {
    const row = db.prepare("SELECT value_json FROM worker_deck_meta WHERE key = 'migration'").get();
    if (!row) return false;
    const parsed = JSON.parse(row.value_json);
    return parsed?.completed === true;
  } catch {
    return false;
  }
}

/**
 * The current-policy verdict for one target deck of one caller, read from
 * `db` (call inside the caller's transaction for transactional
 * enforcement). `{ ok: true, row }` when the target is the caller itself
 * or an approved worker; otherwise `{ ok: false, code, message, row }`
 * with `worker_deck_policy_missing` (no row) or
 * `worker_deck_not_approved`.
 */
export function workerDeckPolicyVerdict(db, callerId, targetId) {
  const caller = normalizeDeckId(callerId);
  const target = normalizeDeckId(targetId);
  const row = caller ? readWorkerDeckPolicy(db, caller) : null;
  if (!row) {
    return {
      ok: false,
      code: WORKER_DECK_POLICY_MISSING_CODE,
      row: null,
      message: `no worker-deck policy row for caller deck ${callerId}; initialize it explicitly (agent-runner worker-decks ${callerId} --init) or import the migrated policy before submitting`,
    };
  }
  if (target && (target === row.callerId || row.workers.some((w) => w.id === target))) {
    return { ok: true, code: null, row, message: null };
  }
  return {
    ok: false,
    code: WORKER_DECK_NOT_APPROVED_CODE,
    row,
    message: `deck ${targetId} is not approved for caller deck ${row.callerId} (approved: ${row.decks.map((d) => d.id).join(", ")})`,
  };
}

/**
 * The caller-first decks a grant may see: the intersection of the
 * caller's current policy and the grant's provisioned decks, in policy
 * order. The caller is derived from the grant registration
 * (`grant.callerDeckId` for a managed grant, else the grant's first
 * provisioned deck). Returns `{ callerId, revision, decks }`; with no
 * policy row, a bound grant or a completed migration fails closed
 * (`worker_deck_policy_missing`), while a legacy unbound grant falls
 * back to its own provisioned decks named by UUID.
 */
export function scopedWorkerDecks(db, grant) {
  const bound = normalizeDeckId(grant?.callerDeckId);
  const derived = grantDeckIds(grant)[0] ?? null;
  const callerId = bound ?? derived;
  if (!callerId) {
    fail("validation", "scoped worker-deck read requires a grant bound to a caller deck");
  }
  const row = readWorkerDeckPolicy(db, callerId);
  if (!row) {
    if (bound || workerDeckMigrationComplete(db)) {
      fail(
        WORKER_DECK_POLICY_MISSING_CODE,
        `no worker-deck policy row for caller deck ${callerId}; initialize it explicitly or import the migrated policy before submitting`,
      );
    }
    return {
      callerId,
      revision: null,
      decks: grantDeckIds(grant).map((id) => ({ id: id.toLowerCase(), name: id.toLowerCase() })),
    };
  }
  const granted = new Set(grantDeckIds(grant).map((id) => id.toLowerCase()));
  return {
    callerId,
    revision: row.revision,
    decks: row.decks.filter((deck) => granted.has(deck.id)),
  };
}

// -- import normalization -----------------------------------------------------

/**
 * Normalize every accepted import payload shape to
 * `{contract, version, migrationId, callers: [{caller, workers, revision}]}`
 * with workers deduped by UUID and self ruled out. Accepted shapes:
 *   - the versioned export `{contract, version, migrationId?, callers:
 *     [{caller: {id,name}, workers: [{id,name}], revision?}]}`;
 *   - legacy per-caller caller-first arrays:
 *     `{callers: [{callerId|caller, decks|workers: [{id,name}...]}]}`
 *     where the array's first entry is the caller itself;
 *   - a bare object mapping caller UUID -> caller-first array (the raw
 *     legacy Deck CLI answer per caller);
 *   - a bare array of caller-first arrays (caller = first entry).
 * When a catalog is supplied, every caller/worker UUID must be in it
 * (orphan IDs stop the import) and pair names must match the catalog.
 */
export function normalizeWorkerDeckImport(payload, { catalog = null } = {}) {
  const entries = [];
  const push = (callerRaw, workersRaw, revision) => {
    entries.push({ callerRaw, workersRaw, revision });
  };
  let migrationId = null;
  if (Array.isArray(payload)) {
    for (const item of payload) {
      if (Array.isArray(item)) {
        push(item[0], item.slice(1), undefined);
      } else if (isObject(item) && (item.caller !== undefined || item.callerId !== undefined)) {
        push(item.caller ?? item.callerId, item.workers ?? item.decks, item.revision);
      } else {
        fail("validation", "import array entries must be caller-first {id,name} arrays or {caller, workers} objects");
      }
    }
  } else if (isObject(payload) && Array.isArray(payload.callers)) {
    if (payload.contract !== undefined && payload.contract !== WORKER_DECKS_CONTRACT) {
      fail("validation", `worker-deck import contract must be ${WORKER_DECKS_CONTRACT}, got ${JSON.stringify(payload.contract)}`);
    }
    migrationId = isNonEmptyString(payload.migrationId) ? payload.migrationId : null;
    for (const item of payload.callers) {
      if (!isObject(item)) fail("validation", "import callers entries must be objects ({caller, workers})");
      push(item.caller ?? item.callerId, item.workers ?? item.decks, item.revision);
    }
  } else if (isObject(payload)) {
    // Legacy map: caller UUID -> caller-first array.
    for (const [callerId, decks] of Object.entries(payload)) {
      if (!Array.isArray(decks)) {
        fail("validation", `legacy import entry for ${callerId} must be a caller-first array`);
      }
      push({ id: callerId, name: decks[0]?.name },
        decks[0] && normalizeDeckId(decks[0].id) === normalizeDeckId(callerId) ? decks.slice(1) : decks,
        undefined);
    }
  } else {
    fail("validation", "worker-deck import must be an object or array");
  }

  const callers = [];
  const seenCallers = new Set();
  for (const [index, entry] of entries.entries()) {
    const caller = entryPair(entry.callerRaw, `import caller ${index}`);
    if (seenCallers.has(caller.id)) {
      fail("validation", `import lists caller deck ${caller.id} more than once`);
    }
    seenCallers.add(caller.id);
    if (!Array.isArray(entry.workersRaw)) {
      fail("validation", `import workers for caller ${caller.id} must be an array`);
    }
    let workers = entry.workersRaw.map((w, i) => entryPair(w, `import worker ${i} for caller ${caller.id}`));
    for (const worker of workers) {
      if (worker.id === caller.id) {
        fail(WORKER_DECK_SELF_TARGET_CODE, `import lists caller deck ${caller.id} as its own worker`);
      }
    }
    workers = dedupeWorkers(workers);
    let revision = 1;
    if (entry.revision !== undefined) {
      if (!Number.isInteger(entry.revision) || entry.revision < 1) {
        fail("validation", `import revision for caller ${caller.id} must be a positive integer`);
      }
      revision = entry.revision;
    }
    if (catalog) {
      for (const pair of [caller, ...workers]) {
        const catalogName = catalog.byId.get(pair.id);
        if (catalogName === undefined) {
          fail("validation", `import deck ${pair.id} is not in the supplied deck catalog (orphan UUID); refusing to import`);
        }
        // A bare-UUID entry carries name === id; accept the catalog name
        // for those, reject any other disagreement as stale.
        if (pair.name !== pair.id && pair.name !== catalogName) {
          fail(WORKER_DECK_AMBIGUOUS_CODE, `import names deck ${pair.id} ${JSON.stringify(pair.name)} but the catalog calls it ${JSON.stringify(catalogName)} (stale); refresh before importing`);
        }
        pair.name = catalogName;
      }
    }
    callers.push({ caller, workers, revision });
  }
  return { contract: WORKER_DECKS_CONTRACT, version: WORKER_DECKS_VERSION, migrationId, callers };
}

// -- store --------------------------------------------------------------------

export class WorkerDeckStore {
  #db;
  #now;

  constructor({ path, db, now = Date.now } = {}) {
    if (db) {
      this.#db = db;
      this.ownsDb = false;
    } else {
      const { DatabaseSync } = createRequire(import.meta.url)("node:sqlite");
      this.#db = new DatabaseSync(path ?? ":memory:");
      this.#db.exec("PRAGMA journal_mode = WAL");
      this.#db.exec("PRAGMA busy_timeout = 5000");
      this.ownsDb = true;
    }
    this.#now = now;
    this.#db.exec(WORKER_DECK_SCHEMA);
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

  #requireRow(callerId) {
    const row = readWorkerDeckPolicy(this.#db, callerId);
    if (!row) {
      fail(
        WORKER_DECK_POLICY_MISSING_CODE,
        `no worker-deck policy row for caller deck ${callerId}; initialize it explicitly (agent-runner worker-decks ${callerId} --init) or import the migrated policy`,
      );
    }
    return row;
  }

  /** Current caller-first policy for `callerId`; a missing row fails closed. */
  show({ callerId } = {}) {
    const id = normalizeDeckId(callerId);
    if (!id) fail("validation", "show requires a caller deck UUID");
    return this.#requireRow(id);
  }

  /**
   * Initialize a caller explicitly with self only. Inert when the row
   * already exists (the existing policy is returned unchanged).
   */
  init({ caller, expectedRevision } = {}) {
    const pair = entryPair(caller, "caller");
    return this.#tx(() => {
      const existing = readWorkerDeckPolicy(this.#db, pair.id);
      if (existing) {
        if (expectedRevision !== undefined && expectedRevision !== existing.revision) {
          fail(WORKER_DECK_REVISION_CONFLICT_CODE, `stale revision ${expectedRevision} for caller deck ${pair.id}; current revision is ${existing.revision}`);
        }
        return existing;
      }
      if (expectedRevision !== undefined && expectedRevision !== 0) {
        fail(WORKER_DECK_REVISION_CONFLICT_CODE, `stale revision ${expectedRevision} for caller deck ${pair.id}; no policy row exists yet`);
      }
      const at = this.#now();
      this.#db.prepare(
        "INSERT INTO worker_deck_policies (caller_id, caller_name, workers_json, revision, migrated, updated_at) VALUES (?, ?, '[]', 1, 0, ?)",
      ).run(pair.id, pair.name, at);
      return this.#requireRow(pair.id);
    });
  }

  /**
   * Exact replacement of a caller's worker list (ordered, deduped by
   * UUID, self rejected). Creates the row at revision 1 when missing,
   * otherwise bumps the revision. `expectedRevision`, when supplied,
   * must equal the current revision (0 means "no row yet"): a stale
   * write fails `worker_deck_revision_conflict` and writes nothing.
   */
  replace({ caller, workers = [], expectedRevision } = {}) {
    const pair = entryPair(caller, "caller");
    if (!Array.isArray(workers)) fail("validation", "workers must be an array of {id, name} pairs or deck UUIDs");
    let validated = workers.map((w, i) => entryPair(w, `worker ${i}`));
    for (const worker of validated) {
      if (worker.id === pair.id) {
        fail(WORKER_DECK_SELF_TARGET_CODE, `caller deck ${pair.id} cannot be its own worker target`);
      }
    }
    validated = dedupeWorkers(validated);
    return this.#tx(() => {
      const existing = readWorkerDeckPolicy(this.#db, pair.id);
      if (expectedRevision !== undefined) {
        const current = existing ? existing.revision : 0;
        if (expectedRevision !== current) {
          fail(WORKER_DECK_REVISION_CONFLICT_CODE, `stale revision ${expectedRevision} for caller deck ${pair.id}; current revision is ${current}`);
        }
      }
      const at = this.#now();
      const revision = existing ? existing.revision + 1 : 1;
      // A bare-UUID caller reference carries name === id (the legacy
      // fallback); never let it clobber a richer stored display name.
      const callerName = existing && pair.name === pair.id ? existing.caller.name : pair.name;
      this.#db.prepare(
        `INSERT INTO worker_deck_policies (caller_id, caller_name, workers_json, revision, migrated, updated_at)
         VALUES (?, ?, ?, ?, 0, ?)
         ON CONFLICT(caller_id) DO UPDATE SET caller_name = excluded.caller_name,
           workers_json = excluded.workers_json, revision = excluded.revision,
           migrated = excluded.migrated, updated_at = excluded.updated_at`,
      ).run(pair.id, callerName, JSON.stringify(validated), revision, at);
      return this.#requireRow(pair.id);
    });
  }

  /** Clear a caller's workers: an explicit, persistent self-only row. */
  clear(options = {}) {
    return this.replace({ ...options, workers: [] });
  }

  /**
   * Refresh display names from a parsed catalog, by UUID only. Approval
   * (the UUID sets and their order) never changes, and the revision is
   * not bumped: a name refresh is not a policy edit. UUIDs absent from
   * the catalog keep their stored name. With `callerId`, only that row
   * is refreshed; otherwise every row.
   */
  refreshNames({ callerId, catalog } = {}) {
    if (!catalog || !(catalog.byId instanceof Map)) {
      fail("validation", "refreshNames requires a parsed deck catalog (see parseDeckCatalog)");
    }
    const only = callerId !== undefined ? normalizeDeckId(callerId) : null;
    if (callerId !== undefined && !only) fail("validation", "refreshNames callerId must be a deck UUID");
    return this.#tx(() => {
      const rows = only
        ? [this.#requireRow(only)]
        : this.#db.prepare("SELECT * FROM worker_deck_policies ORDER BY caller_id").all().map(rowRecord);
      const refreshed = [];
      for (const row of rows) {
        const callerName = catalog.byId.get(row.callerId) ?? row.caller.name;
        const workers = row.workers.map((w) => ({ id: w.id, name: catalog.byId.get(w.id) ?? w.name }));
        const at = this.#now();
        this.#db.prepare(
          "UPDATE worker_deck_policies SET caller_name = ?, workers_json = ?, updated_at = ? WHERE caller_id = ?",
        ).run(callerName, JSON.stringify(workers), at, row.callerId);
        refreshed.push(this.#requireRow(row.callerId));
      }
      return refreshed;
    });
  }

  /** Whether atomic migration import has completed in this store. */
  isMigrationComplete() {
    return workerDeckMigrationComplete(this.#db);
  }

  /** The recorded migration completion, or null before import. */
  migrationInfo() {
    const row = this.#db.prepare("SELECT value_json FROM worker_deck_meta WHERE key = 'migration'").get();
    return row ? JSON.parse(row.value_json) : null;
  }

  /**
   * Export every caller (including self-only and dormant rows) in the
   * versioned contract shape. Round-trips through importAll.
   */
  exportAll() {
    const rows = this.#db.prepare("SELECT * FROM worker_deck_policies ORDER BY caller_id ASC")
      .all()
      .map(rowRecord);
    const info = this.migrationInfo();
    return {
      contract: WORKER_DECKS_CONTRACT,
      version: WORKER_DECKS_VERSION,
      ...(info?.migrationId ? { migrationId: info.migrationId } : {}),
      callers: rows.map((row) => ({
        caller: row.caller,
        workers: row.workers,
        revision: row.revision,
      })),
    };
  }

  /**
   * Atomically import a migration payload (any shape accepted by
   * normalizeWorkerDeckImport) in one transaction, recording migration
   * completion. Identical reruns are inert (no revision bump). Any
   * differing existing row — including rows edited in Runner after an
   * earlier import — conflicts and rolls the whole import back: import
   * never overwrites newer Runner edits; use the replace CLI for those.
   * Returns `{imported, unchanged, callers, migrationId}`.
   */
  importAll(payload, { catalog = null } = {}) {
    const normalized = normalizeWorkerDeckImport(payload, { catalog });
    return this.#tx(() => {
      let imported = 0;
      let unchanged = 0;
      const at = this.#now();
      for (const { caller, workers, revision } of normalized.callers) {
        const existing = readWorkerDeckPolicy(this.#db, caller.id);
        if (existing) {
          const sameWorkers = existing.workers.length === workers.length
            && existing.workers.every((w, i) => w.id === workers[i].id && w.name === workers[i].name);
          const sameCaller = existing.caller.name === caller.name;
          if (sameWorkers && sameCaller) {
            unchanged += 1;
            continue;
          }
          fail(
            WORKER_DECK_IMPORT_CONFLICT_CODE,
            `import conflicts with the existing policy for caller deck ${caller.id} (revision ${existing.revision}); refusing to overwrite Runner edits — the whole import was rolled back`,
          );
        }
        this.#db.prepare(
          "INSERT INTO worker_deck_policies (caller_id, caller_name, workers_json, revision, migrated, updated_at) VALUES (?, ?, ?, ?, 1, ?)",
        ).run(caller.id, caller.name, JSON.stringify(workers), revision, at);
        imported += 1;
      }
      const prior = this.migrationInfo();
      const info = {
        completed: true,
        migrationId: normalized.migrationId ?? prior?.migrationId ?? null,
        completedAt: prior?.completedAt ?? at,
        callers: normalized.callers.length,
      };
      this.#db.prepare(
        `INSERT INTO worker_deck_meta (key, value_json) VALUES ('migration', ?)
         ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json`,
      ).run(JSON.stringify(info));
      return { imported, unchanged, callers: normalized.callers.length, migrationId: info.migrationId };
    });
  }

  close() {
    if (this.ownsDb) this.#db.close();
  }
}

export function createWorkerDeckStore(options) {
  return new WorkerDeckStore(options);
}
