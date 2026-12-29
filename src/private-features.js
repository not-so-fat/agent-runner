// Optional private owner features, loaded only when present on disk.
//
// The concerning owner modules that remain private live in the
// repository's `private/` directory (fenced outbox publishing and the
// signed tailnet transport). They are deliberately NOT part of the
// public npm tarball: `package.json` `files` ships only `src/`, `bin/`
// and `contract/`, and no public subpath export names a private module,
// so a stranger's install fetches no private code and declares no
// private dependency.
//
// The Deck MCP endpoint client and the standing Deck key store are NOT
// private (NOT-1671): they are generic public core in src/deck-mcp.js
// and src/deck-keys.js — they carry no owner data, only the documented
// AGENT_RUNNER_DECK_MCP_URL wiring and the dispatcher's own deck_keys
// table — so a clean public install can bind a job's deck and read its
// skills exactly like an owner checkout. The private/ paths of those
// two modules are now compatibility re-exports of the public files.
//
// This loader is the boundary for the remaining private modules. When
// they sit beside this file's parent directory (an owner checkout
// running from the repository tree), they are loaded and the public
// core behaves exactly as before. When they are absent (the public
// tarball), every private entry point fails closed with
// `PrivateModuleUnavailableError`, except the small pure helpers the
// public core needs on its default paths (artifact-kind constants,
// SHA-256 hex, staged-reference formatting, claim key extraction and
// the retired-variable notice), which are reproduced here so local
// dispatch works with no private module present.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";

import {
  DECK_TOKEN_TEMPLATE as PUBLIC_DECK_TOKEN_TEMPLATE,
  claimDeckKey as publicClaimDeckKey,
  createDeckMcpClient as publicCreateDeckMcpClient,
  createLocalDeckPreflightClient as publicCreateLocalDeckPreflightClient,
  ignoredDeckTokenFileNotice as publicIgnoredDeckTokenFileNotice,
  normalizeDeckMcpUrl as publicNormalizeDeckMcpUrl,
  resolveNodeDeckEndpoint as publicResolveNodeDeckEndpoint,
} from "./deck-mcp.js";
import {
  DeckKeyStore as PublicDeckKeyStore,
  createDeckKeyStore as publicCreateDeckKeyStore,
} from "./deck-keys.js";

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

/** True when the remaining private owner modules are present on disk. */
export const PRIVATE_FEATURES_AVAILABLE = Boolean(outboxModule && tailnetModule);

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

// --- Deck MCP endpoint (public core: src/deck-mcp.js) -----------------------
// The endpoint client is part of the public package (NOT-1671), so the
// documented AGENT_RUNNER_DECK_MCP_URL node wiring works identically in a
// clean public install and an owner checkout. These names are re-exported
// here because the public core imports them through this loader module.
export const DECK_TOKEN_TEMPLATE = PUBLIC_DECK_TOKEN_TEMPLATE;
export const claimDeckKey = publicClaimDeckKey;
export const ignoredDeckTokenFileNotice = publicIgnoredDeckTokenFileNotice;
export const normalizeDeckMcpUrl = publicNormalizeDeckMcpUrl;
export const createDeckMcpClient = publicCreateDeckMcpClient;
export const createLocalDeckPreflightClient = publicCreateLocalDeckPreflightClient;
export const resolveNodeDeckEndpoint = publicResolveNodeDeckEndpoint;

// --- Standing Deck key store (public core: src/deck-keys.js) ----------------
// Durable in the dispatcher's own SQLite file (mode 0600), shared by the
// running dispatcher and the operator `deck-key` CLI exactly as in an
// owner checkout. A fresh public dispatcher starts empty, so submits
// requiring a standing key refuse `deck_key_missing` until the operator
// seeds one — nothing is written anywhere unexpected.
export const DeckKeyStore = PublicDeckKeyStore;
export const createDeckKeyStore = publicCreateDeckKeyStore;
