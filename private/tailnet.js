// Authenticated tailnet transport for remote (Mac) pull nodes.
//
// The dispatcher bind is explicit: `resolveTailnetConfig` requires a
// concrete host:port bind, a dispatcher `serverId` and `allowRemote:
// true`, and fails closed on anything missing or wildcarded — before
// any listener factory is touched. `startTailnetListener` hands the
// resolved bind to an injected `listen` factory (production wiring
// owns the real socket; tests pass a recording double), so importing
// this module opens nothing.
//
// The worker side is outbound-only: `createTailnetNodeClient` exposes
// the dispatcher node surface PullNode needs (enrol, heartbeat, claim,
// sequenced writes, complete, drain) over an injected `send(request)`
// duplex, and has no listener at all — a worker never accepts inbound
// connections. Enrol and claim additionally require explicit remote
// opt-in (`remoteOptIn: true`) and a configured worker MCP endpoint,
// checked before anything is sent.
//
// Authentication is layered and every layer fails closed:
//   - the server handler authenticates the requested server identity
//     (`serverId` must equal the configured dispatcher identity), so a
//     node talking to the wrong server is refused before dispatch;
//   - the peer identity is whatever the injected `verifyPeer` attests
//     for the connection, and connection metadata reaches the handler
//     only as a separate listener-supplied argument
//     (`handle(request, connection)`), never inside the wire request:
//     the node client sends no peer identity at all, the handler
//     ignores any `peer` a wire request carries, and the production
//     listener derives the connection's Tailscale peer from the
//     socket itself — so a stolen credential plus a claimed peer id
//     on the wire attests nobody. The handler overwrites any payload
//     peer with the verified one;
//   - the dispatcher binds that verified peer to the single-use
//     enrolment and to the issued credential (see src/jobs.js), so a
//     replayed token or credential from another peer is refused;
//   - the client authenticates the server cryptographically in every
//     response: the handler signs each result with the dispatcher's
//     Ed25519 `serverSigningKey` over a transcript binding the
//     `serverId`, the RPC, a fresh client nonce (challenge) and the
//     result itself, and the client verifies the signature against
//     its configured `expectedServerPublicKey` before adopting
//     anything. A wrong or malicious server that merely echoes the
//     public `expectedServerId` back cannot forge that proof, and a
//     replayed signed response fails the fresh nonce; the echoed
//     `serverId` string alone is never trusted.
// Node RPCs are fenced from submit/admin traffic by an allowlist: the
// handler serves only node enrol/heartbeat/claim, fenced worker writes
// (including job files in both directions: fenced input-file reads and
// fenced outbox artifact staging, each in pieces), and node drain/undrain. Job
// submit, enrolment issuance, node removal
// and fleet reads over this transport are refused before dispatch.
// Revocation is dispatcher-side (`removeNode` revokes the credential
// and unbinds the peer); a revoked node's later RPCs fail there.

import {
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  randomBytes,
  sign as cryptoSign,
  verify as cryptoVerify,
} from "node:crypto";

import { TAILNET_NODE_KIND } from "../src/protocol.js";

export { TAILNET_NODE_KIND };

export class TailnetError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "TailnetError";
    this.code = code;
  }
}

function fail(code, message) {
  throw new TailnetError(code, message);
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/** Node RPCs the tailnet handler serves; everything else is fenced off. */
export const NODE_RPC_ALLOWLIST = Object.freeze([
  "node.enrol",
  "node.heartbeat",
  "node.claim",
  "job.appendLog",
  "job.appendArtifact",
  "job.stageOutboxArtifact",
  "job.readInputFile",
  "job.complete",
  "job.releaseClaim",
  "node.drain",
  "node.undrain",
  "node.getProfile",
]);
const NODE_RPC_SET = new Set(NODE_RPC_ALLOWLIST);

const WILDCARD_HOSTS = new Set(["0.0.0.0", "::", "*", "[::]"]);

/**
 * Parse a tailnet bind (`"host:port"` or `{ host, port }`) into
 * `{ host, port }`. The host must be an explicit, non-wildcard tailnet
 * host (a tailnet IP or advertised tailnet hostname); a missing bind,
 * a wildcard host or a bad port fails closed.
 */
export function parseTailnetBind(bind) {
  if (bind === undefined || bind === null || bind === "") {
    fail("tailnet_not_configured", "tailnet listener config is missing: an explicit bind (host:port) is required");
  }
  let host;
  let port;
  if (typeof bind === "string") {
    const trimmed = bind.trim();
    const sep = trimmed.lastIndexOf(":");
    if (sep <= 0) fail("validation", `tailnet bind must be host:port, got ${JSON.stringify(bind)}`);
    host = trimmed.slice(0, sep);
    port = Number(trimmed.slice(sep + 1));
  } else if (isObject(bind)) {
    host = bind.host;
    port = bind.port;
  } else {
    fail("validation", "tailnet bind must be a host:port string or a { host, port } object");
  }
  if (typeof host === "string" && host.startsWith("[") && host.endsWith("]")) {
    host = host.slice(1, -1);
  }
  if (!isNonEmptyString(host) || /[\s/@]/.test(host) || host.includes("://")) {
    fail("validation", "tailnet bind host must be an explicit tailnet host name or address");
  }
  if (WILDCARD_HOSTS.has(host)) {
    fail("validation", `tailnet bind host ${JSON.stringify(host)} is a wildcard; bind an explicit tailnet host`);
  }
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    fail("validation", "tailnet bind port must be an integer in 1..65535");
  }
  return Object.freeze({ host, port });
}

/**
 * Resolve and validate the explicit tailnet dispatcher config
 * (`{ bind, serverId, allowRemote }`, or `{ tailnet: { ... } }`).
 * Remote access exists only with `allowRemote: true`; anything partial
 * throws `tailnet_not_configured`/`validation` before any socket opens.
 */
export function resolveTailnetConfig(config) {
  const cfg = isObject(config?.tailnet) && config.bind === undefined ? config.tailnet : config;
  if (!isObject(cfg)) {
    fail("tailnet_not_configured", "tailnet listener config is missing: pass { bind, serverId, allowRemote: true }");
  }
  if (cfg.allowRemote !== true) {
    fail("tailnet_not_configured", "tailnet remote access requires explicit opt-in (allowRemote: true)");
  }
  if (!isNonEmptyString(cfg.serverId)) {
    fail("tailnet_not_configured", "tailnet listener config is missing: serverId (the authenticated dispatcher identity) is required");
  }
  const { host, port } = parseTailnetBind(cfg.bind);
  return Object.freeze({
    host,
    port,
    bind: `${host}:${port}`,
    serverId: cfg.serverId,
    allowRemote: true,
  });
}

/**
 * The peer id of a peer claim (`"peer-id"` or `{ peerId }` / `{ id }`),
 * or null when the claim carries none. This reads a claim only;
 * trusting it is the verifier's — and ultimately the dispatcher's
 * bound-peer comparison's — job.
 */
export function peerIdOf(peer) {
  if (isNonEmptyString(peer)) return peer;
  if (isObject(peer)) {
    if (isNonEmptyString(peer.peerId)) return peer.peerId;
    if (isNonEmptyString(peer.id)) return peer.id;
  }
  return null;
}

/** Normalized verified-peer shape, or null when no peer id is present. */
export function normalizePeerIdentity(peer) {
  const peerId = peerIdOf(peer);
  return peerId === null ? null : Object.freeze({ peerId });
}

/**
 * The peer id attested by listener-supplied connection metadata (a
 * peer-id string, `{ peerId }`/`{ id }`, `{ peer: ... }`, or
 * `{ verifiedPeerId }`), or null when the connection carries none.
 * Listeners build this from the socket's verified Tailscale peer —
 * never from wire-request fields, which the handler ignores.
 */
export function connectionPeerId(connection) {
  if (isNonEmptyString(connection)) return connection;
  if (isObject(connection)) {
    if (isNonEmptyString(connection.verifiedPeerId)) return connection.verifiedPeerId;
    if (connection.connection !== undefined) return connectionPeerId(connection.connection);
    const nested = peerIdOf(connection.peer ?? connection.verifiedPeer);
    if (nested !== null) return nested;
  }
  return peerIdOf(connection);
}

// -- server proof (cryptographic server authentication) ------------------------

/**
 * Generate an Ed25519 keypair for tailnet server proofs: the private
 * key is the dispatcher's `serverSigningKey`; the public key is the
 * `expectedServerPublicKey` a node client is configured with (its
 * trust anchor for the dispatcher identity), distributed out of band
 * exactly like the expected `serverId` it binds.
 */
export function generateTailnetServerKeys() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  return Object.freeze({ publicKey, privateKey });
}

function stableStringify(value) {
  if (value === undefined) return "undefined";
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "undefined";
  // JSON wire semantics: undefined-valued object properties are
  // dropped and undefined array entries become null, so the
  // transcript must canonicalize the same way or a genuine proof
  // stops verifying after serialization (e.g. a terminal event
  // completed without an exitCode).
  if (Array.isArray(value)) {
    return `[${value.map((entry) => (entry === undefined ? "null" : stableStringify(entry))).join(",")}]`;
  }
  const keys = Object.keys(value).filter((key) => value[key] !== undefined).sort();
  return `{${keys.map((key) => `${JSON.stringify(key)}:${stableStringify(value[key])}`).join(",")}}`;
}

/**
 * The exact result representation that survives the wire, via a
 * JSON round-trip (a top-level `undefined` result canonicalizes to
 * `null`, matching the transcript). Signer and verifier both
 * canonicalize through this before signing/verifying.
 */
function toWireSafeResult(result) {
  if (result === undefined) return null;
  return JSON.parse(JSON.stringify(result));
}

/**
 * The exact transcript the server proof signs: versioned, and binding
 * the server identity, the RPC, the client's per-request nonce
 * challenge and the result. Signer and verifier both rebuild it via
 * `stableStringify`, so key order in transit cannot drift it.
 */
function serverProofTranscript({ serverId, rpc, nonce, ok, result }) {
  return `tailnet-server-proof/v1:${stableStringify({ serverId, rpc, nonce, ok, result: result ?? null })}`;
}

function normalizeServerSigningKey(key) {
  if (key === undefined || key === null) {
    fail("tailnet_not_configured", "tailnet dispatcher requires serverSigningKey (the Ed25519 private key proving dispatcher identity to node clients)");
  }
  let privateKey;
  try {
    privateKey = isObject(key) && key.type === "private" ? key : createPrivateKey(key);
  } catch {
    fail("tailnet_not_configured", "serverSigningKey must be an Ed25519 private key (KeyObject or PEM)");
  }
  if (privateKey.asymmetricKeyType !== "ed25519") {
    fail("tailnet_not_configured", "serverSigningKey must be an Ed25519 private key");
  }
  return privateKey;
}

function normalizeExpectedServerPublicKey(key) {
  if (key === undefined || key === null) {
    fail("tailnet_not_configured", "tailnet node client requires expectedServerPublicKey (the dispatcher's Ed25519 public key) before any RPC is sent; a self-asserted serverId is never trusted");
  }
  let publicKey;
  try {
    publicKey = isObject(key) && key.type === "public" ? key : createPublicKey(key);
  } catch {
    fail("tailnet_not_configured", "expectedServerPublicKey must be an Ed25519 public key (KeyObject or PEM)");
  }
  if (publicKey.asymmetricKeyType !== "ed25519") {
    fail("tailnet_not_configured", "expectedServerPublicKey must be an Ed25519 public key");
  }
  return publicKey;
}

// -- dispatcher side -----------------------------------------------------------

const DISPATCHER_METHODS = [
  "enrolNodeWithToken", "heartbeatNode", "claimNext",
  "appendLog", "appendArtifact", "readInputFile", "complete", "releaseClaim", "drainNode", "undrainNode",
];

/**
 * Create the tailnet dispatcher handler over a JobDispatcher-shaped
 * `dispatcher`. The bind config is resolved eagerly (missing listener
 * config throws here, before any listener exists), `verifyPeer` —
 * `(connection) => verifiedPeer | null`, sync or async — is required
 * (only peer identities it attests reach the dispatcher, bound-peer
 * checks included), and `serverSigningKey` (Ed25519 private key) is
 * required to sign server proofs. `handle(request, connection)`
 * takes the wire request `{ rpc, serverId, nonce, nodeId,
 * credential, payload }` and, separately, listener-supplied
 * connection metadata attesting the socket's Tailscale peer (e.g.
 * `{ peerId }` derived by the listener from the verified socket
 * peer). Peer identity is read only from that connection argument
 * via `verifyPeer(connection)`; any `peer`/`peerId` inside the wire
 * request is caller-claimed and ignored, and a missing connection
 * fails closed. The handler requires the client's per-request
 * `nonce` challenge and resolves to `{ ok: true, serverId, result,
 * proof }`, where `proof` is the base64 Ed25519 signature over the
 * server-proof transcript binding serverId, RPC, nonce and result;
 * wrong server, missing nonce, unverified peer and non-node RPCs
 * throw TailnetError before dispatch, and dispatcher JobErrors
 * propagate unchanged.
 */
export function createTailnetDispatcher({ dispatcher, tailnet, bind, serverId, allowRemote, verifyPeer, serverSigningKey } = {}) {
  const config = resolveTailnetConfig(tailnet ?? { bind, serverId, allowRemote });
  if (!dispatcher || DISPATCHER_METHODS.some((m) => typeof dispatcher[m] !== "function")) {
    fail("tailnet_not_configured", `tailnet dispatcher requires a dispatcher with ${DISPATCHER_METHODS.join(", ")}`);
  }
  if (typeof verifyPeer !== "function") {
    fail("tailnet_not_configured", "tailnet dispatcher requires a verifyPeer attesting the verified Tailscale peer of each connection");
  }
  const signingKey = normalizeServerSigningKey(serverSigningKey);

  async function handle(request = {}, connection = undefined) {
    if (!isObject(request)) fail("validation", "tailnet request must be an object");
    const { rpc } = request;
    const payload = isObject(request.payload) ? request.payload : {};
    if (typeof rpc !== "string" || !NODE_RPC_SET.has(rpc)) {
      fail(
        "forbidden",
        `tailnet node RPC fence: ${JSON.stringify(rpc ?? null)} is not a node RPC and is refused on the tailnet transport`,
      );
    }
    if (request.serverId !== config.serverId) {
      fail("wrong_server", `tailnet server identity mismatch: expected dispatcher ${config.serverId}`);
    }
    if (!isNonEmptyString(request.nonce) || request.nonce.length > 256) {
      fail("validation", "tailnet request requires a nonce (server-proof challenge) of 1..256 characters");
    }
    // Peer identity comes only from listener-supplied connection
    // metadata (second argument, derived from the socket's verified
    // Tailscale peer) — never from the wire request, whose `peer`
    // field is caller-claimed and ignored here.
    let verifiedPeerId = null;
    try {
      const verified = await verifyPeer(connection);
      verifiedPeerId = verified === true ? connectionPeerId(connection) : peerIdOf(verified);
    } catch {
      verifiedPeerId = null;
    }
    if (verifiedPeerId === null) {
      fail("unauthorized", "unverified tailnet peer: the connection peer could not be attested");
    }
    const nodeId = request.nodeId ?? payload.nodeId;
    const credential = request.credential ?? payload.credential;
    let result;
    switch (rpc) {
      case "node.enrol":
        result = await dispatcher.enrolNodeWithToken({
          ...payload, nodeId: payload.nodeId ?? nodeId, peerId: verifiedPeerId,
        });
        break;
      case "node.heartbeat":
        result = await dispatcher.heartbeatNode({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "node.claim":
        result = await dispatcher.claimNext({ nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.appendLog":
        result = await dispatcher.appendLog({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.appendArtifact":
        result = await dispatcher.appendArtifact({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.stageOutboxArtifact":
        // Fenced file return (result/transcript bytes, whole or in
        // pieces): the same verified peer, node identity and
        // credential as every other fenced worker write.
        if (typeof dispatcher.stageOutboxArtifact !== "function") {
          fail("validation", "this dispatcher does not accept outbox artifacts");
        }
        result = await dispatcher.stageOutboxArtifact({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.readInputFile":
        result = await dispatcher.readInputFile({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.complete":
        result = await dispatcher.complete({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "job.releaseClaim":
        result = await dispatcher.releaseClaim({ ...payload, nodeId, credential, peerId: verifiedPeerId });
        break;
      case "node.drain":
        result = await dispatcher.drainNode({ nodeId, credential, peerId: verifiedPeerId });
        break;
      case "node.undrain":
        result = await dispatcher.undrainNode({ nodeId, credential, peerId: verifiedPeerId });
        break;
      case "node.getProfile":
        if (typeof dispatcher.getNodeProfile !== "function") {
          fail("validation", "this dispatcher does not serve a node profile");
        }
        result = await dispatcher.getNodeProfile({ nodeId, credential, peerId: verifiedPeerId });
        break;
      default:
        fail("forbidden", `tailnet node RPC fence: ${rpc} is refused`);
    }
    // Sign (and return) the wire-safe canonicalization, so the
    // proof verifies identically before and after JSON serialization.
    const wireResult = toWireSafeResult(result);
    const transcript = serverProofTranscript({
      serverId: config.serverId, rpc, nonce: request.nonce, ok: true, result: wireResult,
    });
    const proof = cryptoSign(null, Buffer.from(transcript, "utf8"), signingKey).toString("base64");
    return { ok: true, serverId: config.serverId, result: wireResult, proof };
  }

  return Object.freeze({
    config,
    allowlist: NODE_RPC_ALLOWLIST,
    handle,
    // The public half of `serverSigningKey`, for wiring clients'
    // `expectedServerPublicKey` trust anchor.
    serverPublicKey: createPublicKey(signingKey),
  });
}

/**
 * Start the dispatcher listener on the explicit tailnet bind through
 * an injected `listen({ host, port, bind, serverId, allowRemote,
 * handler })` factory, which owns the real socket and returns its
 * server handle. Config is validated first: with a missing/invalid
 * listener config this throws and `listen` is never called, so no
 * socket opens. The listener factory must call
 * `handler.handle(wireRequest, connection)` with connection metadata
 * derived from the socket's verified Tailscale peer (never from
 * wire-request fields) — that separate argument is the only peer
 * identity the handler trusts.
 */
export function startTailnetListener(options = {}) {
  const { handler, listen } = options;
  const config = resolveTailnetConfig(options);
  if (!handler || typeof handler.handle !== "function") {
    fail("tailnet_not_configured", "tailnet listener requires a handler from createTailnetDispatcher");
  }
  if (typeof listen !== "function") {
    fail("tailnet_not_configured", "tailnet listener requires an injected listen factory owning the socket");
  }
  return listen({ ...config, handler });
}

// -- node (worker) side: outbound only ----------------------------------------

/**
 * Create the outbound-only tailnet node client: the dispatcher-shaped
 * surface `PullNode` uses (`enrolNodeWithToken`, `heartbeatNode`,
 * `claimNext`, `appendLog`, `appendArtifact`, `readInputFile`,
 * `complete`, `drainNode`, `undrainNode`) over an injected
 * `send(request)` duplex. The client holds no listener and opens no
 * inbound socket; it only sends.
 *
 * Fail-closed configuration: every RPC requires a peer identity, an
 * `expectedServerId` and an `expectedServerPublicKey` (the dispatcher
 * Ed25519 public key); enrol and claim additionally require
 * `remoteOptIn: true` and a non-empty `workerMcpEndpoint`. Violations
 * throw before `send` is called. The configured peer identity is a
 * local fail-closed gate only: it is never serialized onto the wire
 * (peer identity reaches the dispatcher solely as listener-attested
 * connection metadata on the server side). Each request carries a fresh random
 * `nonce` challenge, and every response must carry a valid server
 * proof — an Ed25519 signature by the expected server key over the
 * transcript binding serverId, RPC, that nonce and the result. A
 * missing/invalid proof (including a wrong server merely echoing the
 * public `expectedServerId`, or a replayed proof bound to another
 * nonce) throws `wrong_server` and the result is discarded, so a
 * credential from a wrong server is never adopted.
 */
export function createTailnetNodeClient({
  send, peer, expectedServerId, expectedServerPublicKey, workerMcpEndpoint, remoteOptIn = false, nodeId,
} = {}) {
  const peerId = peerIdOf(peer);

  async function call(rpc, args = {}, { requireRemote = false } = {}) {
    if (peerId === null) {
      fail("unauthorized", "tailnet node client requires a verified peer identity");
    }
    if (!isNonEmptyString(expectedServerId)) {
      fail("wrong_server", "tailnet node client requires an expected server identity (expectedServerId)");
    }
    if (requireRemote) {
      if (remoteOptIn !== true) {
        fail("remote_not_opted_in", "remote tailnet work requires explicit opt-in (remoteOptIn: true)");
      }
      if (!isNonEmptyString(workerMcpEndpoint)) {
        fail("mcp_not_configured", "remote tailnet work requires a configured worker MCP endpoint (workerMcpEndpoint)");
      }
    }
    const serverPublicKey = normalizeExpectedServerPublicKey(expectedServerPublicKey);
    if (typeof send !== "function") {
      fail("tailnet_not_configured", "tailnet node client requires an injected send(request) transport");
    }
    const payload = { ...(isObject(args) ? args : {}) };
    delete payload.peerId;
    delete payload.peer;
    delete payload.credential;
    if (rpc === "node.enrol" && payload.mcpEndpoint === undefined) {
      payload.mcpEndpoint = workerMcpEndpoint;
    }
    const requestNodeId = (isObject(args) ? args.nodeId : undefined) ?? nodeId;
    const nonce = randomBytes(16).toString("hex");
    const response = await send({
      rpc,
      serverId: expectedServerId,
      nonce,
      nodeId: requestNodeId,
      credential: isObject(args) ? args.credential : undefined,
      payload,
    });
    // The echoed `serverId` string is public and proves nothing on its
    // own; trust comes only from the Ed25519 proof over the transcript
    // binding this request's nonce. Anything else discards the result.
    let proofValid = false;
    if (isObject(response) && response.serverId === expectedServerId && isNonEmptyString(response.proof)) {
      try {
        proofValid = cryptoVerify(
          null,
          Buffer.from(serverProofTranscript({
            serverId: response.serverId, rpc, nonce, ok: response.ok === true,
            result: toWireSafeResult(response.result),
          }), "utf8"),
          serverPublicKey,
          Buffer.from(response.proof, "base64"),
        );
      } catch {
        proofValid = false;
      }
    }
    if (!proofValid) {
      fail(
        "wrong_server",
        `tailnet server proof invalid for expected dispatcher ${expectedServerId} (got serverId ${JSON.stringify(response?.serverId ?? null)}); response discarded`,
      );
    }
    if (response.ok === false) {
      fail("validation", `tailnet RPC ${rpc} refused by the dispatcher`);
    }
    return response.result;
  }

  return {
    get peerId() { return peerId; },
    get expectedServerId() { return expectedServerId; },
    get expectedServerPublicKey() { return expectedServerPublicKey; },
    get workerMcpEndpoint() { return workerMcpEndpoint; },
    get remoteOptIn() { return remoteOptIn; },
    enrolNodeWithToken: (args) => call("node.enrol", args, { requireRemote: true }),
    heartbeatNode: (args) => call("node.heartbeat", args),
    claimNext: (args) => call("node.claim", args, { requireRemote: true }),
    appendLog: (args) => call("job.appendLog", args),
    appendArtifact: (args) => call("job.appendArtifact", args),
    stageOutboxArtifact: (args) => call("job.stageOutboxArtifact", args),
    readInputFile: (args) => call("job.readInputFile", args),
    complete: (args) => call("job.complete", args),
    releaseClaim: (args) => call("job.releaseClaim", args),
    drainNode: (args) => call("node.drain", args),
    undrainNode: (args) => call("node.undrain", args),
    getNodeProfile: (args) => call("node.getProfile", args),
  };
}

export default createTailnetDispatcher;
