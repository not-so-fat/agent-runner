// Operator-supplied repository credentials for the dispatcher claim.
//
// One row per pattern in the dispatcher's own SQLite file, separate from
// every job row: a pattern is either an exact `owner/repo` or the owner
// wildcard `owner/*`, and its value is the raw token the operator
// supplied for repositories matching that pattern. The dispatcher reads
// the store fresh on every claim and attaches only the one match for
// the claimed job's repository (exact before wildcard) to the
// authenticated claim — alongside the standing Deck key — so the token
// never rides the submitted/stored job, events, status/list snapshots
// or logs. The claiming node holds it in memory only, for that run's
// clone and push (see src/service.js).
//
// Matching is case-insensitive: patterns and repositories are
// normalized (lowercased) before every operation, so `Owner/Repo`,
// `owner/repo` and `https://github.com/Owner/Repo.git` are one
// repository. `list` never returns token material; error messages
// never echo the token (a stored token may be a bad — missing-shaped,
// classic or refused — credential the node must reject by name, and
// only the owner is ever named).

import { chmodSync } from "node:fs";
import { createRequire } from "node:module";

import { normalizeRepository } from "./workspace.js";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS repository_credentials (
  pattern TEXT PRIMARY KEY,
  token TEXT NOT NULL,
  can_push INTEGER NOT NULL DEFAULT 1,
  set_at INTEGER NOT NULL
);`;

export class RepositoryCredentialError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "RepositoryCredentialError";
    this.code = code;
  }
}

const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/**
 * Canonical pattern for an operator-supplied repository credential:
 * an exact `owner/repo` (any spelling `normalizeRepository` accepts)
 * or the owner wildcard `owner/*`. Matching folds case, so patterns
 * are stored lowercase. Throws `RepositoryCredentialError` with code
 * `validation` naming only the pattern shape — never a token.
 */
export function normalizeRepositoryPattern(pattern) {
  const invalid = (message) => new RepositoryCredentialError("validation", message);
  if (!isNonEmptyString(pattern) || pattern.trim() !== pattern) {
    throw invalid("repository credential pattern must be a non-empty string without surrounding whitespace: owner/repo or owner/*");
  }
  if (pattern.endsWith("/*")) {
    const owner = pattern.slice(0, -2);
    // Reuse the repository grammar for the owner half (`owner/repo`
    // with a stub repo), then keep only the owner.
    let normalized;
    try {
      normalized = normalizeRepository(`${owner}/repo`);
    } catch {
      throw invalid(`repository credential wildcard must be owner/*, got ${pattern}`);
    }
    return `${normalized.split("/")[0]}/*`;
  }
  if (pattern.includes("*")) {
    throw invalid(`repository credential pattern must be owner/repo or owner/*, got ${pattern}`);
  }
  try {
    return normalizeRepository(pattern);
  } catch {
    throw invalid(`repository credential pattern must be owner/repo or owner/*, got ${pattern}`);
  }
}

/** The repository owner (`owner` of `owner/repo`) for a canonical repository or pattern, or null. */
export function repositoryOwner(repository) {
  if (!isNonEmptyString(repository)) return null;
  const owner = String(repository).split("/")[0].trim().toLowerCase();
  return owner.length > 0 ? owner : null;
}

function requirePattern(pattern) {
  return normalizeRepositoryPattern(pattern);
}

function requireToken(token) {
  if (!isNonEmptyString(token) || /\s/.test(token)) {
    throw new RepositoryCredentialError("validation", "repository credential token must be one non-empty token with no whitespace (read from stdin)");
  }
  return token;
}

export class RepositoryCredentialStore {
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
    // The file (and WAL sidecars) hold raw tokens: owner-only mode,
    // best-effort for sidecars that SQLite may not have created yet.
    if (path && path !== ":memory:") {
      for (const file of [path, `${path}-wal`, `${path}-shm`]) {
        try { chmodSync(file, 0o600); } catch { /* absent sidecar is fine */ }
      }
    }
  }

  /**
   * Store `token` as the operator credential for `pattern` (exact
   * `owner/repo` or wildcard `owner/*`), replacing any credential
   * already stored for that pattern. `canPush` defaults true and only
   * narrows what the carrying node may attempt; GitHub remains the
   * authority. Returns `{ pattern, setAt }` (never the token).
   */
  set({ pattern, repository, token, credential, canPush } = {}) {
    const normalizedPattern = requirePattern(pattern ?? repository);
    const rawToken = token ?? (isNonEmptyString(credential) ? credential : credential?.token);
    requireToken(rawToken);
    const push = canPush === false || credential?.canPush === false ? 0 : 1;
    const setAt = this.#now();
    this.#db.prepare(
      `INSERT INTO repository_credentials (pattern, token, can_push, set_at)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(pattern) DO UPDATE SET token = excluded.token,
         can_push = excluded.can_push, set_at = excluded.set_at`,
    ).run(normalizedPattern, rawToken, push, setAt);
    return { pattern: normalizedPattern, setAt };
  }

  /** The raw stored token for an exact `pattern`, or null when none is stored. */
  get({ pattern, repository } = {}) {
    const normalizedPattern = requirePattern(pattern ?? repository);
    const row = this.#db.prepare("SELECT token FROM repository_credentials WHERE pattern = ?").get(normalizedPattern);
    return row ? row.token : null;
  }

  /**
   * The one credential matching `repository`: the exact `owner/repo`
   * pattern when stored, otherwise the `owner/*` wildcard, otherwise
   * null (no match — the claiming node keeps its own login). Returns
   * `{ pattern, token, canPush, setAt }` for the match only.
   */
  resolveForRepository(repository) {
    let normalized;
    try {
      normalized = normalizeRepository(repository);
    } catch {
      return null;
    }
    const exact = this.#db.prepare(
      "SELECT pattern, token, can_push, set_at FROM repository_credentials WHERE pattern = ?",
    ).get(normalized);
    if (exact) return rowToCredential(exact);
    const owner = normalized.split("/")[0];
    const wildcard = this.#db.prepare(
      "SELECT pattern, token, can_push, set_at FROM repository_credentials WHERE pattern = ?",
    ).get(`${owner}/*`);
    return wildcard ? rowToCredential(wildcard) : null;
  }

  /** Alias for `resolveForRepository` (the claim-time match). */
  match(repository) {
    return this.resolveForRepository(repository);
  }

  /** Stored patterns without any token material: `[{ pattern, setAt }]`. */
  list() {
    return this.#db.prepare("SELECT pattern, set_at FROM repository_credentials ORDER BY pattern")
      .all()
      .map((row) => ({ pattern: row.pattern, setAt: row.set_at }));
  }

  /** Remove the stored credential for `pattern`. Returns true when one existed. */
  remove({ pattern, repository } = {}) {
    const normalizedPattern = requirePattern(pattern ?? repository);
    return this.#db.prepare("DELETE FROM repository_credentials WHERE pattern = ?").run(normalizedPattern).changes > 0;
  }

  close() {
    if (this.ownsDb) this.#db.close();
  }
}

function rowToCredential(row) {
  return {
    pattern: row.pattern,
    token: row.token,
    canPush: row.can_push !== 0,
    setAt: row.set_at,
  };
}

export function createRepositoryCredentialStore(options) {
  return new RepositoryCredentialStore(options);
}

/**
 * The repository credential carried on an authenticated claim, when
 * the dispatcher attached one (`repositoryCredential` on the claim
 * return, or nested on the protocol claim as `claim.repositoryCredential`).
 * Only the documented field is read — no aliases, and never off the
 * submitted/stored job (`job.repositoryCredential` is deliberately not
 * read). Returns the credential object as carried — including a
 * present-but-tokenless or refused match, which the node must reject
 * by name rather than fall back — or null when the claim carries no
 * repository credential at all (no match: the node keeps its login).
 */
export function claimRepositoryCredential(claim) {
  for (const candidate of [claim?.repositoryCredential, claim?.claim?.repositoryCredential]) {
    if (candidate !== undefined && candidate !== null) return candidate;
  }
  return null;
}
