// Optional private owner features, loaded only when present on disk.
//
// The concerning owner modules live in the repository's `private/`
// directory (fenced outbox publishing, the signed tailnet transport,
// the Deck MCP endpoint client, and the durable standing Deck key
// store). They are deliberately NOT part of the public npm tarball:
// `package.json` `files` ships only `src/`, `bin/` and `contract/`, and
// no public subpath export names a private module, so a stranger's
// install fetches no private code and declares no private dependency.
//
// This loader is the boundary. When the private modules sit beside
// this file's parent directory (an owner checkout running from the
// repository tree), they are loaded and the public core behaves
// exactly as before. When they are absent (the public tarball), every
// private entry point fails closed with
// `PrivateModuleUnavailableError`, except the small pure helpers the
// public core needs on its default paths (artifact-kind constants,
// SHA-256 hex, staged-reference formatting, claim key extraction and
// the retired-variable notice), which are reproduced here so local
// dispatch works with no private module present. The default
// dispatcher Deck key store degrades to a non-persistent in-memory
// store: a fresh public dispatcher starts empty (submits requiring a
// standing key refuse `deck_key_missing`, exactly as with a freshly
// initialized private store), nothing is written to disk, and the
// operator `deck-key` CLI refuses to run at all.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";

export class PrivateModuleUnavailableError extends Error {
  constructor(feature) {
    super(
      `${feature} is a private owner feature that is not included in the ` +
      `public @not-so-fat/agent-runner package; install it from a private ` +
      `checkout of the repository instead`,
    );
    this.name = "PrivateModuleUnavailableError";
    this.code = "private_module_unavailable";
    this.feature = feature;
  }
}

const unavailable = (feature) => () => {
  throw new PrivateModuleUnavailableError(feature);
};

async function loadPrivateModule(name) {
  const url = new URL(`../private/${name}.js`, import.meta.url);
  if (!existsSync(url)) return null;
  return import(url.href);
}

const outboxModule = await loadPrivateModule("outbox");
const tailnetModule = await loadPrivateModule("tailnet");
const deckEndpointModule = await loadPrivateModule("mcp-endpoint");
const standingKeysModule = await loadPrivateModule("standing-keys");

/** True when the private owner modules are present beside this package. */
export const PRIVATE_FEATURES_AVAILABLE = Boolean(
  outboxModule && tailnetModule && deckEndpointModule && standingKeysModule,
);

// --- Fenced outbox (private/outbox.js) -------------------------------------
export const RESULT_KIND = outboxModule?.RESULT_KIND ?? "result";
export const TRANSCRIPT_KIND = outboxModule?.TRANSCRIPT_KIND ?? "transcript";
export const sha256Hex = outboxModule?.sha256Hex
  ?? ((bytes) => createHash("sha256").update(bytes).digest("hex"));
export const stagedArtifactRef = outboxModule?.stagedArtifactRef
  ?? ((jobId, kind) => {
    if (typeof jobId !== "string" || jobId.length === 0) {
      throw new TypeError("jobId must be a non-empty string");
    }
    if (kind !== RESULT_KIND && kind !== TRANSCRIPT_KIND) {
      throw new TypeError(`unknown outbox artifact kind: ${kind}`);
    }
    return `outbox:${jobId}:${kind}`;
  });
export const createFencedOutbox = outboxModule?.createFencedOutbox
  ?? unavailable("the fenced outbox publisher");
export const createOutboxPreTerminalHook = outboxModule?.createOutboxPreTerminalHook
  ?? unavailable("the fenced outbox publication hook");
export const createOutboxPublicationRecoverer = outboxModule?.createOutboxPublicationRecoverer
  ?? unavailable("the fenced outbox publication recoverer");
export const assertOutboxLeaderSegment = outboxModule?.assertOutboxLeaderSegment
  ?? unavailable("the fenced outbox leader segment check");

// --- Signed tailnet transport (private/tailnet.js) --------------------------
export const resolveTailnetConfig = tailnetModule?.resolveTailnetConfig
  ?? unavailable("the signed tailnet transport");

// --- Deck MCP endpoint (private/mcp-endpoint.js) ----------------------------
export const DECK_TOKEN_TEMPLATE = deckEndpointModule?.DECK_TOKEN_TEMPLATE
  ?? "Bearer ${AGENT_DECK_RUN_TOKEN}";
export const claimDeckKey = deckEndpointModule?.claimDeckKey
  ?? ((claim) => {
    for (const candidate of [claim?.deckKey, claim?.claim?.deckKey]) {
      if (typeof candidate === "string" && candidate.length > 0) return candidate;
    }
    return null;
  });
export const ignoredDeckTokenFileNotice = deckEndpointModule?.ignoredDeckTokenFileNotice
  ?? ((env = process.env) => {
    if (typeof env?.AGENT_RUNNER_DECK_MCP_TOKEN_FILE !== "string" || env.AGENT_RUNNER_DECK_MCP_TOKEN_FILE.length === 0) {
      return null;
    }
    return "agent-runner node: AGENT_RUNNER_DECK_MCP_TOKEN_FILE is ignored — Deck keys now arrive with the job on the claim, so the key file can be deleted";
  });
export const normalizeDeckMcpUrl = deckEndpointModule?.normalizeDeckMcpUrl
  ?? unavailable("the Deck MCP endpoint client");
export const createLocalDeckPreflightClient = deckEndpointModule?.createLocalDeckPreflightClient
  ?? unavailable("the Deck MCP endpoint client");
export function resolveNodeDeckEndpoint(env = process.env) {
  if (deckEndpointModule) return deckEndpointModule.resolveNodeDeckEndpoint(env);
  const raw = env?.AGENT_RUNNER_DECK_MCP_URL || env?.AGENT_RUNNER_CLAUDE_MCP_URL;
  if (typeof raw !== "string" || raw.length === 0) return null;
  // An endpoint is configured but the client that would talk to it is a
  // private module: fail closed at startup rather than silently
  // running bearer-free against an endpoint nobody validated.
  throw new PrivateModuleUnavailableError("the Deck MCP endpoint client");
}

// --- Standing Deck key store (private/standing-keys.js) ---------------------
// The public fallback is a plain in-memory store: the dispatcher
// constructs it by default, keys set programmatically (the fixture
// smoke path) work for the life of the process, and a fresh public
// dispatcher starts empty so key-requiring submits refuse
// `deck_key_missing`. Nothing is persisted to disk and the operator
// `deck-key` CLI factory below still refuses, so no standing key can
// be entered, stored durably, or relayed by the public package.
import { DECK_UUID_PATTERN } from "./grants.js";

export const DeckKeyStore = standingKeysModule?.DeckKeyStore ?? class {
  #keys = new Map();
  #now;
  constructor({ now = Date.now } = {}) {
    this.#now = now;
  }
  set({ deckId, key } = {}) {
    if (typeof deckId !== "string" || !DECK_UUID_PATTERN.test(deckId)) {
      const error = new Error("deck-key requires --deck <deck UUID>");
      error.code = "validation";
      throw error;
    }
    if (typeof key !== "string" || key.length === 0 || /\s/.test(key)) {
      const error = new Error("deck key must be one non-empty token with no whitespace (read from stdin)");
      error.code = "validation";
      throw error;
    }
    const normalized = deckId.toLowerCase();
    const setAt = this.#now();
    this.#keys.set(normalized, { key, setAt });
    return { deckId: normalized, setAt };
  }
  get({ deckId } = {}) {
    if (typeof deckId !== "string" || !DECK_UUID_PATTERN.test(deckId)) return null;
    return this.#keys.get(deckId.toLowerCase())?.key ?? null;
  }
  list() {
    return [...this.#keys.entries()].map(([deckId, { setAt }]) => ({ deckId, setAt }));
  }
  remove({ deckId } = {}) {
    if (typeof deckId !== "string") return false;
    return this.#keys.delete(deckId.toLowerCase());
  }
  close() {}
};
export const createDeckKeyStore = standingKeysModule?.createDeckKeyStore
  ?? unavailable("the standing Deck key store");
