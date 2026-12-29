// Durable standing Deck key store for the production dispatcher.
//
// One row per deck UUID (`deck_id` PRIMARY KEY) in the dispatcher's own
// SQLite file, holding that deck's one standing Deck key (`adg_...`, an
// Agent Deck agent grant) plus the time it was set. The raw key is stored
// as-is — the dispatcher must be able to read it back and send it to a
// node with the job later — so opening this store tightens the database
// file (and its WAL sidecars, when present) to mode 0600 as defense in
// depth on top of the state directory's 0700 mode.
//
// Setting a key for a deck that already has one replaces it. Deck UUIDs
// are normalized to lowercase before every database operation, so the
// uppercase and lowercase spellings of a UUID are the same deck and never
// two rows. `list` never returns key material. Error messages never echo
// the deck or the key: both are operator-supplied and the key is a secret.
// A Runner grant (`rgr_...`, src/grants.js) is a different credential and
// never belongs in this table.

import { chmodSync } from "node:fs";
import { createRequire } from "node:module";

import { DECK_UUID_PATTERN } from "../src/grants.js";

export { DECK_UUID_PATTERN };

const SCHEMA = `
CREATE TABLE IF NOT EXISTS deck_keys (
  deck_id TEXT PRIMARY KEY,
  deck_key TEXT NOT NULL,
  set_at INTEGER NOT NULL
);`;

export class DeckKeyError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "DeckKeyError";
    this.code = code;
  }
}

function requireDeckId(deckId) {
  if (typeof deckId !== "string" || !DECK_UUID_PATTERN.test(deckId)) {
    throw new DeckKeyError("validation", "deck-key requires --deck <deck UUID>");
  }
  return deckId.toLowerCase();
}

// Rows written before this normalization may carry an uppercase or mixed
// spelling. Fold each onto its lowercase deck_id on open, keeping the
// most recently set key when two spellings of one deck both exist.
function normalizeExistingRows(db) {
  const rows = db.prepare("SELECT deck_id, deck_key, set_at FROM deck_keys WHERE deck_id != lower(deck_id)").all();
  for (const row of rows) {
    const normalized = row.deck_id.toLowerCase();
    const existing = db.prepare("SELECT deck_key, set_at FROM deck_keys WHERE deck_id = ?").get(normalized);
    if (!existing) {
      db.prepare("UPDATE deck_keys SET deck_id = ? WHERE deck_id = ?").run(normalized, row.deck_id);
    } else if (row.set_at > existing.set_at) {
      db.prepare("UPDATE deck_keys SET deck_key = ?, set_at = ? WHERE deck_id = ?")
        .run(row.deck_key, row.set_at, normalized);
      db.prepare("DELETE FROM deck_keys WHERE deck_id = ?").run(row.deck_id);
    } else {
      db.prepare("DELETE FROM deck_keys WHERE deck_id = ?").run(row.deck_id);
    }
  }
}

function requireKey(key) {
  if (typeof key !== "string" || key.length === 0 || /\s/.test(key)) {
    throw new DeckKeyError("validation", "deck key must be one non-empty token with no whitespace (read from stdin)");
  }
  return key;
}

export class DeckKeyStore {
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
    normalizeExistingRows(this.#db);
    // The file (and WAL sidecars) hold raw Deck keys: owner-only mode,
    // best-effort for sidecars that SQLite may not have created yet.
    if (path && path !== ":memory:") {
      for (const file of [path, `${path}-wal`, `${path}-shm`]) {
        try { chmodSync(file, 0o600); } catch { /* absent sidecar is fine */ }
      }
    }
  }

  /**
   * Store `key` as the one standing Deck key for `deckId`, replacing any
   * key already stored for that deck. Returns `{ deckId, setAt }` (never
   * the key).
   */
  set({ deckId, key } = {}) {
    const normalizedDeckId = requireDeckId(deckId);
    requireKey(key);
    const setAt = this.#now();
    this.#db.prepare(
      `INSERT INTO deck_keys (deck_id, deck_key, set_at)
       VALUES (?, ?, ?)
       ON CONFLICT(deck_id) DO UPDATE SET deck_key = excluded.deck_key,
         set_at = excluded.set_at`,
    ).run(normalizedDeckId, key, setAt);
    return { deckId: normalizedDeckId, setAt };
  }

  /** The raw stored key for `deckId`, or null when none is stored. */
  get({ deckId } = {}) {
    const normalizedDeckId = requireDeckId(deckId);
    const row = this.#db.prepare("SELECT deck_key FROM deck_keys WHERE deck_id = ?").get(normalizedDeckId);
    return row ? row.deck_key : null;
  }

  /** Stored decks without any key material: `[{ deckId, setAt }]`. */
  list() {
    return this.#db.prepare("SELECT deck_id, set_at FROM deck_keys ORDER BY deck_id")
      .all()
      .map((row) => ({ deckId: row.deck_id, setAt: row.set_at }));
  }

  /** Remove the stored key for `deckId`. Returns true when one existed. */
  remove({ deckId } = {}) {
    const normalizedDeckId = requireDeckId(deckId);
    return this.#db.prepare("DELETE FROM deck_keys WHERE deck_id = ?").run(normalizedDeckId).changes > 0;
  }

  close() {
    if (this.ownsDb) this.#db.close();
  }
}

export function createDeckKeyStore(options) {
  return new DeckKeyStore(options);
}
