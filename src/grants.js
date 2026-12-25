// Durable leader grant registry for the production dispatcher.
//
// The dispatcher authenticates every owner request against this registry:
// one row per leader owner (`leader:<name>`) holding the grant id, the
// SHA-256 of the opaque grant reference (the raw reference is returned once
// at issue time and never stored) and the decks the grant authorizes
// (first the leader's own deck, then owner-approved worker decks). The deck
// binding is trusted operator configuration written by `agent-runner grant
// issue`, never taken from a submitted job or from the caller's env.
//
// The table lives in the dispatcher's SQLite file, so the operator CLI and
// the running dispatcher share it without any extra service.

import { createRequire } from "node:module";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";

import {
  LEADER_OWNER_PREFIX,
  createLeaderGrant,
  leaderGrantId,
  leaderOwnerId,
} from "./protocol.js";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS runner_grants (
  owner_id TEXT PRIMARY KEY,
  grant_id TEXT NOT NULL,
  reference_hash TEXT NOT NULL,
  deck_ids_json TEXT NOT NULL,
  issued_at INTEGER NOT NULL,
  caller_deck_id TEXT,
  caller_name TEXT
);`;

const DECK = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

/** The deck UUID pattern grant decks (and deck keys) are validated against. */
export const DECK_UUID_PATTERN = DECK;

export class GrantError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

function hashReference(reference) {
  return createHash("sha256").update(reference, "utf8").digest("hex");
}

function leaderName(ownerId) {
  if (typeof ownerId !== "string" || !ownerId.startsWith(LEADER_OWNER_PREFIX)) {
    throw new GrantError("validation", "grant owner must be leader:<name>");
  }
  const name = ownerId.slice(LEADER_OWNER_PREFIX.length);
  leaderOwnerId(name); // validates the name
  return name;
}

export class GrantStore {
  #db;
  #now;

  constructor({ path, db, now = Date.now } = {}) {
    if (db) {
      this.#db = db;
    } else {
      const { DatabaseSync } = createRequire(import.meta.url)("node:sqlite");
      this.#db = new DatabaseSync(path ?? ":memory:");
      this.#db.exec("PRAGMA journal_mode = WAL");
      this.#db.exec("PRAGMA busy_timeout = 5000");
      this.ownsDb = true;
    }
    this.#now = now;
    this.#db.exec(SCHEMA);
    // Databases created before managed-grant caller binding (NOT-1485)
    // lack the caller columns; add them in place. Existing rows stay
    // unbound (standalone/legacy) until re-provisioned with a caller.
    const columns = new Set(
      this.#db.prepare("PRAGMA table_info(runner_grants)").all().map((row) => row.name),
    );
    if (!columns.has("caller_deck_id")) this.#db.exec("ALTER TABLE runner_grants ADD COLUMN caller_deck_id TEXT");
    if (!columns.has("caller_name")) this.#db.exec("ALTER TABLE runner_grants ADD COLUMN caller_name TEXT");
  }

  #validateIssue(ownerId, deckIds, callerId, callerName) {
    const name = leaderName(ownerId);
    if (!Array.isArray(deckIds) || deckIds.length === 0 || deckIds.some((d) => typeof d !== "string" || !DECK.test(d))) {
      throw new GrantError("validation", "grant needs at least one deck (--deck <deck>), each a deck UUID");
    }
    // Deck IDs are stored exactly as provisioned (pre-binding behaviour):
    // lowercasing here would silently rewrite existing grants and drift
    // membership comparisons that are case-sensitive. Deduplicate as given.
    const decks = [...new Set(deckIds)];
    let caller = null;
    if (callerId !== undefined && callerId !== null) {
      if (typeof callerId !== "string" || !DECK.test(callerId)) {
        throw new GrantError("validation", "grant caller (--caller <deck>) must be a deck UUID");
      }
      caller = callerId;
      if (!decks.includes(caller)) {
        throw new GrantError("validation", "grant caller must be one of the grant's decks (provision with self first: --caller <self> --deck <self> [--deck <worker>...])");
      }
      if (callerName !== undefined && callerName !== null && (typeof callerName !== "string" || !callerName.trim())) {
        throw new GrantError("validation", "grant caller name (--caller-name <name>) must be a non-empty string when present");
      }
    }
    return { name, decks, caller, callerName: caller && callerName ? callerName.trim() : null };
  }

  /**
   * Issue (or rotate) the grant for `ownerId` bound to `deckIds`. Returns
   * `{ ownerId, grantId, deckIds, deckId, callerId, reference }`; the raw
   * reference is only ever returned here. `callerId`/`callerName`
   * optionally bind the grant as a managed grant to its caller deck
   * (NOT-1485): the dispatcher then derives the shared worker-deck
   * policy caller from this registration, never from the grant's deck
   * list alone. Omitting the caller leaves a standalone (legacy) grant.
   */
  issue({ ownerId, deckIds, callerId, callerName } = {}) {
    const { name, decks, caller, callerName: boundName } = this.#validateIssue(ownerId, deckIds, callerId, callerName);
    const reference = `rgr-${randomBytes(32).toString("base64url")}`;
    const grantId = leaderGrantId(name);
    this.#db.prepare(
      `INSERT INTO runner_grants (owner_id, grant_id, reference_hash, deck_ids_json, issued_at, caller_deck_id, caller_name)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(owner_id) DO UPDATE SET grant_id = excluded.grant_id,
         reference_hash = excluded.reference_hash, deck_ids_json = excluded.deck_ids_json,
         issued_at = excluded.issued_at, caller_deck_id = excluded.caller_deck_id,
         caller_name = excluded.caller_name`,
    ).run(ownerId, grantId, hashReference(reference), JSON.stringify(decks), this.#now(), caller, boundName);
    return { ownerId, grantId, deckId: decks[0], deckIds: decks, callerId: caller, reference };
  }

  /**
   * Provision like `issue`, but keep the existing reference untouched
   * when the stored grant already matches the requested deck list and
   * caller binding exactly: returns `{ unchanged: true, ... }` with no
   * `reference` (only its hash is stored; the provisioner already holds
   * the reference from the original issue). Any drift rotates like
   * `issue` and returns the fresh reference with `unchanged: false`.
   */
  ensure({ ownerId, deckIds, callerId, callerName } = {}) {
    const { decks, caller, callerName: boundName } = this.#validateIssue(ownerId, deckIds, callerId, callerName);
    const row = this.#db.prepare("SELECT * FROM runner_grants WHERE owner_id = ?").get(ownerId);
    if (row) {
      const storedDecks = JSON.parse(row.deck_ids_json);
      const sameDecks = storedDecks.length === decks.length && storedDecks.every((d, i) => d === decks[i]);
      const sameCaller = (row.caller_deck_id ?? null) === caller
        && ((row.caller_name ?? null) === boundName || boundName === null && row.caller_name == null);
      if (sameDecks && sameCaller) {
        return {
          ownerId,
          grantId: row.grant_id,
          deckId: decks[0],
          deckIds: decks,
          callerId: caller,
          unchanged: true,
        };
      }
    }
    const issued = this.issue({ ownerId, deckIds: decks, callerId: caller ?? undefined, callerName: boundName ?? undefined });
    return { ...issued, unchanged: false };
  }

  /**
   * Bind an existing grant to its caller deck without rotating its
   * reference (provisioning-time reconciliation). Returns false when no
   * grant is registered for the owner.
   */
  bindCaller({ ownerId, callerId, callerName } = {}) {
    leaderName(ownerId);
    if (typeof callerId !== "string" || !DECK.test(callerId)) {
      throw new GrantError("validation", "grant caller (--caller <deck>) must be a deck UUID");
    }
    const caller = callerId;
    const row = this.#db.prepare("SELECT deck_ids_json FROM runner_grants WHERE owner_id = ?").get(ownerId);
    if (!row) return false;
    if (!JSON.parse(row.deck_ids_json).includes(caller)) {
      throw new GrantError("validation", "grant caller must be one of the grant's decks");
    }
    return this.#db.prepare(
      "UPDATE runner_grants SET caller_deck_id = ?, caller_name = ? WHERE owner_id = ?",
    ).run(caller, callerName ? String(callerName).trim() : null, ownerId).changes > 0;
  }

  /** Remove an owner's grant. Returns true when one existed. */
  revoke({ ownerId }) {
    return this.#db.prepare("DELETE FROM runner_grants WHERE owner_id = ?").run(ownerId).changes > 0;
  }

  /** Registered grants without any secret material. */
  list() {
    return this.#db.prepare("SELECT owner_id, grant_id, deck_ids_json, issued_at, caller_deck_id, caller_name FROM runner_grants ORDER BY owner_id")
      .all()
      .map((row) => ({
        ownerId: row.owner_id,
        grantId: row.grant_id,
        deckIds: JSON.parse(row.deck_ids_json),
        callerId: row.caller_deck_id ?? null,
        callerName: row.caller_name ?? null,
        issuedAt: row.issued_at,
      }));
  }

  /**
   * Authenticate `{ ownerId, grantId, reference }`. Returns a fresh,
   * currently valid v1 leader grant built from the registry (decks from the
   * registry, never from the caller), or throws GrantError
   * `owner_unauthorized`. Error messages never echo the reference.
   */
  authenticate(auth) {
    const deny = () => { throw new GrantError("owner_unauthorized", "owner authentication failed"); };
    if (!auth || typeof auth !== "object") deny();
    const { ownerId, grantId, reference } = auth;
    if (typeof ownerId !== "string" || typeof grantId !== "string" || typeof reference !== "string" || !reference) deny();
    const row = this.#db.prepare("SELECT * FROM runner_grants WHERE owner_id = ?").get(ownerId);
    if (!row || row.grant_id !== grantId) deny();
    const presented = Buffer.from(hashReference(reference), "hex");
    const stored = Buffer.from(row.reference_hash, "hex");
    if (presented.length !== stored.length || !timingSafeEqual(presented, stored)) deny();
    const now = this.#now();
    return createLeaderGrant(leaderName(ownerId), {
      reference,
      deckIds: JSON.parse(row.deck_ids_json),
      ...(row.caller_deck_id ? { callerDeckId: row.caller_deck_id, ...(row.caller_name ? { callerName: row.caller_name } : {}) } : {}),
      issuedAt: now,
      expiresAt: now + 3_600_000,
      now: () => now,
    });
  }

  close() {
    if (this.ownsDb) this.#db.close();
  }
}

export function createGrantStore(options) {
  return new GrantStore(options);
}
