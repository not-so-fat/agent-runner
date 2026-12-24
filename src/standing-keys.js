// Durable standing Deck key store for the production dispatcher.
//
// One row per deck UUID (`deck_id` PRIMARY KEY) in the dispatcher's own
// SQLite file, holding that deck's one standing Deck key (`adg_...`, an
// Agent Deck agent grant) plus the time it was set. The raw key is stored
// as-is — the dispatcher must be able to read it back and send it to a
// node with the job later — so this table's file keeps the dispatcher
// database's existing mode; nothing here tightens or loosens it.
//
// Setting a key for a deck that already has one replaces it. `list`
// never returns key material. Error messages never echo the deck or the
// key: both are operator-supplied and the key is a secret. A Runner grant
// (`rgr_...`, src/grants.js) is a different credential and never belongs
// in this table.

import { createRequire } from "node:module";

import { DECK_UUID_PATTERN } from "./grants.js";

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
  return deckId;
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
  }

  /**
   * Store `key` as the one standing Deck key for `deckId`, replacing any
   * key already stored for that deck. Returns `{ deckId, setAt }` (never
   * the key).
   */
  set({ deckId, key } = {}) {
    requireDeckId(deckId);
    requireKey(key);
    const setAt = this.#now();
    this.#db.prepare(
      `INSERT INTO deck_keys (deck_id, deck_key, set_at)
       VALUES (?, ?, ?)
       ON CONFLICT(deck_id) DO UPDATE SET deck_key = excluded.deck_key,
         set_at = excluded.set_at`,
    ).run(deckId, key, setAt);
    return { deckId, setAt };
  }

  /** The raw stored key for `deckId`, or null when none is stored. */
  get({ deckId } = {}) {
    requireDeckId(deckId);
    const row = this.#db.prepare("SELECT deck_key FROM deck_keys WHERE deck_id = ?").get(deckId);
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
    requireDeckId(deckId);
    return this.#db.prepare("DELETE FROM deck_keys WHERE deck_id = ?").run(deckId).changes > 0;
  }

  close() {
    if (this.ownsDb) this.#db.close();
  }
}

export function createDeckKeyStore(options) {
  return new DeckKeyStore(options);
}
