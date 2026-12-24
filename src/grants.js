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
  issued_at INTEGER NOT NULL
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
  }

  /**
   * Issue (or rotate) the grant for `ownerId` bound to `deckIds`. Returns
   * `{ ownerId, grantId, deckIds, deckId, reference }`; the raw reference
   * is only ever returned here.
   */
  issue({ ownerId, deckIds }) {
    const name = leaderName(ownerId);
    if (!Array.isArray(deckIds) || deckIds.length === 0 || deckIds.some((d) => typeof d !== "string" || !DECK.test(d))) {
      throw new GrantError("validation", "grant needs at least one deck (--deck <deck>), each a deck UUID");
    }
    const decks = [...new Set(deckIds)];
    const reference = `rgr-${randomBytes(32).toString("base64url")}`;
    const grantId = leaderGrantId(name);
    this.#db.prepare(
      `INSERT INTO runner_grants (owner_id, grant_id, reference_hash, deck_ids_json, issued_at)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(owner_id) DO UPDATE SET grant_id = excluded.grant_id,
         reference_hash = excluded.reference_hash, deck_ids_json = excluded.deck_ids_json,
         issued_at = excluded.issued_at`,
    ).run(ownerId, grantId, hashReference(reference), JSON.stringify(decks), this.#now());
    return { ownerId, grantId, deckId: decks[0], deckIds: decks, reference };
  }

  /** Remove an owner's grant. Returns true when one existed. */
  revoke({ ownerId }) {
    return this.#db.prepare("DELETE FROM runner_grants WHERE owner_id = ?").run(ownerId).changes > 0;
  }

  /** Registered grants without any secret material. */
  list() {
    return this.#db.prepare("SELECT owner_id, grant_id, deck_ids_json, issued_at FROM runner_grants ORDER BY owner_id")
      .all()
      .map((row) => ({
        ownerId: row.owner_id,
        grantId: row.grant_id,
        deckIds: JSON.parse(row.deck_ids_json),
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
