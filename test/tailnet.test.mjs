// Focused checks for authenticated remote (tailnet Mac) pulls (NOT-1288,
// NOT-1761).
//
// Four deterministic cases, doubles and virtual time only, no live
// service calls and no real sockets:
//   (1) replay with another identity (peer identity comes only from
//       listener-attested connection metadata, never the wire), a
//       peer-unbound enrolment token, a revoked node, the wrong
//       server and missing listener config all fail closed — before
//       any send/listen — and the worker client opens no inbound
//       socket; node RPCs are fenced from submit/admin traffic.
//   (2) a healthy labelled Mac gets only matching opt-in work by
//       default: unlabelled and
//       host:vps jobs stay on the VPS, a host:mac job without the
//       remote flag fits nowhere remote.
//   (3) lease renewal survives a reconnect (fresh client + pull
//       node, same verified peer and credential) without a second
//       claim of the running job; a JSON-round-tripped transport
//       (what a real socket does) keeps genuine server proofs
//       verifying, including a completion without an exitCode.
//   (4) a claimed job's staged PNG input file reads back exact bytes
//       through the tailnet node client -> handler -> dispatcher
//       `readInputFile` route (NOT-1761).

import { test } from "node:test";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher, JobError } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import {
  TailnetError,
  connectionPeerId,
  createTailnetDispatcher,
  createTailnetNodeClient,
  generateTailnetServerKeys,
  resolveTailnetConfig,
  startTailnetListener,
} from "../private/tailnet.js";
import { discoverLocalCapabilities } from "../src/adapters.js";
import { RESULT_KIND, TRANSCRIPT_KIND, createFencedOutbox } from "../private/outbox.js";
import { createRemoteOutboxClient } from "../src/service.js";
import { OUTBOX_ARTIFACT_CHUNK_BYTES } from "../src/protocol.js";

// Compatible node report (see jobs.test.mjs): fixture nodes enrol
// with a capability report and the current runnerVersion.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    OPENAI_API_KEY: "fixture-openai-key",
    CURSOR_API_KEY: "fixture-cursor-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});

const NOW = 1_700_000_000_000;
const OWNER = { ownerId: "owner-a", sessionId: "s1" };
const CLIENT = "claude";
const ACCOUNT = "acct-deck-1";
const PEER_MAC = "peer-mac-1";
const PEER_OTHER = "peer-mac-2";
const SERVER_ID = "dispatcher-vps-1";
// The dispatcher's Ed25519 server proof keypair: the handler signs
// with the private key; clients trust only the public key.
const SERVER_KEYS = generateTailnetServerKeys();
let nonceCounter = 0;
const nextNonce = () => `nonce-${++nonceCounter}`;
const BIND = "100.64.1.2:8443";
const MCP_ENDPOINT = "https://mac-1.tailnet.example.test/mcp";
const MAC_SNAPSHOT = {
  os: "darwin/arm64",
  freeCpu: 4,
  freeRamMb: 8192,
  freeSlots: 2,
  load: 0.1,
  cliLogin: "mac-user",
  cliAccount: ACCOUNT,
};

function harness() {
  let t = NOW;
  let n = 0;
  const outboxRoot = mkdtempSync(join(tmpdir(), "agent-runner-tailnet-outbox-"));
  const dispatcher = createJobDispatcher({
    now: () => t,
    idGenerator: () => `id-${++n}`,
    tailnet: { bind: BIND, serverId: SERVER_ID, allowRemote: true },
    // Mac-placement jobs declare an outbox return (v2 door rule), so the
    // harness dispatcher carries a fenced outbox for their completion.
    outbox: createFencedOutbox({
      root: join(outboxRoot, "staging"),
      briefsRoot: join(outboxRoot, "briefs"),
      allowedSourceRoots: [outboxRoot],
      now: () => t,
    }),
  });
  seedDeckKey(dispatcher, GOLDEN_VECTORS.deckEditJob.deckId);
  return {
    dispatcher,
    tick(ms = 1_000) { t += ms; return t; },
    now: () => t,
  };
}

// Verified-peer double: attests the two known tailnet peers and nobody
// else, from listener-supplied connection metadata only (the
// production verifier attests the socket's Tailscale peer; wire
// requests carry no peer identity for it to read).
const verifyPeer = (connection) => {
  const id = connectionPeerId(connection);
  return id === PEER_MAC || id === PEER_OTHER ? { peerId: id } : null;
};

function makeJob(id, { placement } = {}) {
  const g = GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: CLIENT,
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: g.workspace.path },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    ...(placement !== undefined ? { placement } : {}),
    // A non-default host requires an outbox return at the door.
    ...(placement?.host !== undefined && placement.host !== "vps" ? { outboxReturn: { destination: "briefs" } } : {}),
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

function grantWithAccount() {
  return { ...structuredClone(GOLDEN_VECTORS.deckEditGrant), accountId: ACCOUNT };
}

const isJobCode = (code) => (error) => error instanceof JobError && error.code === code;
const isTailnetCode = (code) => (error) => error instanceof TailnetError && error.code === code;
const nodeEval = (evaluation, nodeId) => evaluation.nodes.find((n) => n.nodeId === nodeId);

async function enrolMacDirect(d, { nodeId = "node-mac-1", peerId = PEER_MAC, token } = {}) {
  const issued = token ?? await d.createEnrolmentToken({ nodeId, peerId });
  return d.enrolNodeWithToken({
    enrolmentToken: issued.enrolmentToken,
    nodeId,
    kind: "tailnet-mac",
    peerId,
    mcpEndpoint: MCP_ENDPOINT,
    capabilities: ["read", "write"],
    capacity: { totalWeight: 10, availableWeight: 10 },
    labels: { host: "mac" },
    ...MAC_SNAPSHOT,
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
}

async function enrolVpsDirect(d, nodeId = "node-vps-1") {
  const token = await d.createEnrolmentToken({ nodeId });
  return d.enrolNodeWithToken({
    enrolmentToken: token.enrolmentToken,
    nodeId,
    kind: "local-vps",
    capabilities: ["read", "write"],
    capacity: { totalWeight: 10, availableWeight: 10 },
    labels: { host: "vps" },
    os: "linux/x64",
    freeCpu: 8,
    freeRamMb: 16384,
    freeSlots: 3,
    load: 0.1,
    cliLogin: "runner",
    cliAccount: ACCOUNT,
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
  });
}

// In-memory duplex double: client send -> listener double -> tailnet
// handler, recording sends. The listener double attests the
// connection peer for the socket it serves (`sendFor(peerId)`) and
// passes it to the handler as the separate connection argument —
// exactly what the production listener does with the socket's
// verified Tailscale peer. The wire request itself carries no peer.
function tailnetStack(d, { peerId = PEER_MAC } = {}) {
  const handler = createTailnetDispatcher({
    dispatcher: d,
    tailnet: { bind: BIND, serverId: SERVER_ID, allowRemote: true },
    verifyPeer,
    serverSigningKey: SERVER_KEYS.privateKey,
  });
  const sends = [];
  const sendFor = (connectionPeerIdValue) => async (request) => {
    sends.push(request);
    return handler.handle(request, { peerId: connectionPeerIdValue });
  };
  const send = sendFor(peerId);
  const client = createTailnetNodeClient({
    send,
    peer: { peerId },
    expectedServerId: SERVER_ID,
    expectedServerPublicKey: SERVER_KEYS.publicKey,
    workerMcpEndpoint: MCP_ENDPOINT,
    remoteOptIn: true,
    nodeId: "node-mac-1",
  });
  return { handler, client, sends, send, sendFor };
}

function macPullNode(client, enrolmentToken, { credential, snapshot } = {}) {
  return createPullNode({
    dispatcher: client,
    nodeId: "node-mac-1",
    credential,
    enrolmentToken,
    peerId: PEER_MAC,
    mcpEndpoint: MCP_ENDPOINT,
    enrol: {
      kind: "tailnet-mac",
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { host: "mac" },
      ...MAC_SNAPSHOT,
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    },
    snapshot: snapshot ?? (() => ({
      capacity: { totalWeight: 10, availableWeight: 10 },
      freeSlots: 2,
      cliLogin: "mac-user",
      cliAccount: ACCOUNT,
    })),
  });
}

test("replay, revoked node, wrong server and missing listener config fail closed; no worker socket opens", async () => {
  const { dispatcher: d } = harness();
  try {
    const { handler, client, sends } = tailnetStack(d);

    // Missing listener config fails before any listen factory runs.
    assert.throws(
      () => resolveTailnetConfig({ serverId: SERVER_ID, allowRemote: true }),
      isTailnetCode("tailnet_not_configured"),
    );
    assert.throws(
      () => resolveTailnetConfig({ bind: BIND, serverId: SERVER_ID }),
      isTailnetCode("tailnet_not_configured"),
    );
    assert.throws(
      () => resolveTailnetConfig({ bind: "0.0.0.0:8443", serverId: SERVER_ID, allowRemote: true }),
      isTailnetCode("validation"),
    );
    assert.throws(() => createJobDispatcher({ tailnet: { bind: BIND } }), TailnetError);
    assert.throws(
      () => createTailnetDispatcher({ dispatcher: d, verifyPeer }),
      isTailnetCode("tailnet_not_configured"),
    );
    // Without the server signing key the handler cannot prove its
    // identity to clients, so construction fails closed too.
    assert.throws(
      () => createTailnetDispatcher({
        dispatcher: d, verifyPeer,
        tailnet: { bind: BIND, serverId: SERVER_ID, allowRemote: true },
      }),
      isTailnetCode("tailnet_not_configured"),
    );
    const listenCalls = [];
    const fakeListen = (cfg) => { listenCalls.push(cfg); return { close() {} }; };
    assert.throws(
      () => startTailnetListener({ handler, listen: fakeListen, serverId: SERVER_ID, allowRemote: true }),
      isTailnetCode("tailnet_not_configured"),
    );
    assert.equal(listenCalls.length, 0);
    const listener = startTailnetListener({
      handler, listen: fakeListen, bind: BIND, serverId: SERVER_ID, allowRemote: true,
    });
    assert.equal(listenCalls.length, 1);
    assert.equal(listenCalls[0].host, "100.64.1.2");
    assert.equal(listenCalls[0].port, 8443);
    assert.equal(listenCalls[0].serverId, SERVER_ID);
    listener.close();

    // Enrolment tokens bind the verified peer: a replay presenting the
    // token from another identity is refused and does not consume it.
    const token = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    await assert.rejects(
      enrolMacDirect(d, { peerId: PEER_OTHER, token }),
      isJobCode("enrolment_invalid"),
    );
    const enrolled = await enrolMacDirect(d, { token });
    const credential = enrolled.credential;
    assert.equal(typeof credential, "string");
    assert.equal(enrolled.peerId, PEER_MAC);
    assert.equal(enrolled.peerBound, true);
    assert.equal(enrolled.mcpEndpoint, MCP_ENDPOINT);
    assert.ok(!JSON.stringify(await d.getNode({ nodeId: "node-mac-1" })).includes(credential));
    // The token is single-use even for the bound peer.
    await assert.rejects(enrolMacDirect(d, { token }), isJobCode("enrolment_reused"));
    // A tailnet enrolment without a worker MCP endpoint fails closed.
    const tokenNoMcp = await d.createEnrolmentToken({ nodeId: "node-mac-2", peerId: PEER_MAC });
    await assert.rejects(
      d.enrolNodeWithToken({
        enrolmentToken: tokenNoMcp.enrolmentToken, nodeId: "node-mac-2", kind: "tailnet-mac",
        peerId: PEER_MAC, capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
        labels: { host: "mac" },
      }),
      isJobCode("validation"),
    );
    // A peer-unbound token (issued without `peerId`) cannot create a
    // remote node for anyone — neither an attacker peer nor the peer
    // enrolment later expects — while local enrolment retains it.
    const unboundToken = await d.createEnrolmentToken({ nodeId: "node-mac-unbound" });
    assert.equal(unboundToken.peerId, null);
    await assert.rejects(
      enrolMacDirect(d, { nodeId: "node-mac-unbound", peerId: "attacker-peer", token: unboundToken }),
      isJobCode("enrolment_invalid"),
    );
    await assert.rejects(
      enrolMacDirect(d, { nodeId: "node-mac-unbound", peerId: PEER_MAC, token: unboundToken }),
      isJobCode("enrolment_invalid"),
    );
    await assert.rejects(d.getNode({ nodeId: "node-mac-unbound" }), isJobCode("not_found"));
    const localUnbound = await d.enrolNodeWithToken({
      enrolmentToken: unboundToken.enrolmentToken, nodeId: "node-mac-unbound", kind: "local-vps",
      capabilities: ["read", "write"], capacity: { totalWeight: 1, availableWeight: 1 },
      labels: { host: "vps" }, os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    });
    assert.equal(localUnbound.peerId, null);
    assert.equal(localUnbound.peerBound, false);

    // Queue order puts the host:vps remote job first: the claim must
    // skip it on labels and take only the matching host:mac opt-in job.
    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: makeJob("job-tailnet-0-vps", { placement: { host: "vps", remote: true } }),
    });
    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: makeJob("job-tailnet-1", { placement: { host: "mac", remote: true } }),
    });

    // Replay with the right credential from another verified identity —
    // and from an unverified peer — fails before any state changes.
    // Peer identity arrives only as the listener-supplied connection
    // argument, never inside the wire request.
    const heartbeatAt = (await d.getNode({ nodeId: "node-mac-1" })).heartbeatAt;
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: {},
      }, { peerId: PEER_OTHER }),
      isJobCode("unauthorized"),
    );
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: {},
      }, { peerId: "peer-attacker" }),
      isTailnetCode("unauthorized"),
    );
    await assert.rejects(
      handler.handle({
        rpc: "node.claim", serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", payload: {},
      }, { peerId: PEER_MAC }),
      isJobCode("unauthorized"),
    );
    // A peer claimed inside the wire request attests nobody: with no
    // listener connection metadata the call fails closed, and with a
    // different attested connection peer the stolen credential plus
    // forged wire peer still mismatches the bound peer.
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", peer: { peerId: PEER_MAC }, serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: {},
      }),
      isTailnetCode("unauthorized"),
    );
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", peer: { peerId: PEER_MAC }, serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: { peerId: PEER_MAC },
      }, { peerId: PEER_OTHER }),
      isJobCode("unauthorized"),
    );
    // Wrong server identity is refused at the handler before dispatch.
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", serverId: "dispatcher-evil", nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: {},
      }, { peerId: PEER_MAC }),
      isTailnetCode("wrong_server"),
    );
    assert.equal((await d.getNode({ nodeId: "node-mac-1" })).heartbeatAt, heartbeatAt);

    // The bound peer claims normally through the outbound-only client,
    // which exposes no listener of its own and sends no peer identity
    // on the wire. The claim skips the queued host:vps remote job on
    // labels (eligibility host check) and takes only the
    // matching host:mac opt-in job; a second claim gets nothing.
    assert.equal(client.listen, undefined);
    const claimed = await client.claimNext({ nodeId: "node-mac-1", credential });
    assert.equal(claimed.jobId, "job-tailnet-1");
    assert.equal(claimed.nodeId, "node-mac-1");
    assert.ok(sends.length > 0);
    assert.ok(sends.every((r) => r.peer === undefined && r.payload?.peerId === undefined && r.payload?.peer === undefined));
    assert.equal(await client.claimNext({ nodeId: "node-mac-1", credential }), null);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-tailnet-0-vps" })).status, "queued");

    // Wrong server at the client: a rogue that reads the (public)
    // expected serverId out of the request and echoes it back still
    // cannot forge the Ed25519 server proof, so its response is
    // discarded wholesale — the credential is never adopted and
    // nothing is enrolled. A client with no configured server public
    // key likewise fails closed before sending.
    const rogueClient = createTailnetNodeClient({
      send: async (request) => ({
        ok: true, serverId: request.serverId, result: { credential: "leaked" },
      }),
      peer: { peerId: PEER_MAC },
      expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT,
      remoteOptIn: true,
      nodeId: "node-mac-9",
    });
    const token9 = await d.createEnrolmentToken({ nodeId: "node-mac-9", peerId: PEER_MAC });
    await assert.rejects(
      rogueClient.enrolNodeWithToken({
        enrolmentToken: token9.enrolmentToken, nodeId: "node-mac-9", kind: "tailnet-mac",
        capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
      }),
      isTailnetCode("wrong_server"),
    );
    await assert.rejects(d.getNode({ nodeId: "node-mac-9" }), isJobCode("not_found"));
    let unkeyedSends = 0;
    const unkeyedClient = createTailnetNodeClient({
      send: async () => { unkeyedSends += 1; return { ok: true, serverId: SERVER_ID, result: {} }; },
      peer: { peerId: PEER_MAC },
      expectedServerId: SERVER_ID,
      workerMcpEndpoint: MCP_ENDPOINT,
      remoteOptIn: true,
      nodeId: "node-mac-9",
    });
    await assert.rejects(
      unkeyedClient.enrolNodeWithToken({
        enrolmentToken: token9.enrolmentToken, nodeId: "node-mac-9", kind: "tailnet-mac",
        capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
      }),
      isTailnetCode("tailnet_not_configured"),
    );
    assert.equal(unkeyedSends, 0);
    // A genuine signed response replayed against a different request
    // (fresh nonce) is likewise discarded.
    let capturedResponse;
    const capturingClient = createTailnetNodeClient({
      send: async (request) => { capturedResponse = await handler.handle(request, { peerId: PEER_MAC }); return capturedResponse; },
      peer: { peerId: PEER_MAC },
      expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT,
      remoteOptIn: true,
      nodeId: "node-mac-1",
    });
    await capturingClient.heartbeatNode({ nodeId: "node-mac-1", credential });
    assert.equal(typeof capturedResponse.proof, "string");
    const replayClient = createTailnetNodeClient({
      send: async () => capturedResponse,
      peer: { peerId: PEER_MAC },
      expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT,
      remoteOptIn: true,
      nodeId: "node-mac-1",
    });
    await assert.rejects(
      replayClient.heartbeatNode({ nodeId: "node-mac-1", credential }),
      isTailnetCode("wrong_server"),
    );

    // Client-side opt-in/MCP gates fire before anything is sent.
    let gateSends = 0;
    const countingSend = async () => { gateSends += 1; return { ok: true, serverId: SERVER_ID, result: null }; };
    const noMcpClient = createTailnetNodeClient({
      send: countingSend, peer: { peerId: PEER_MAC }, expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      remoteOptIn: true, nodeId: "node-mac-1",
    });
    await assert.rejects(
      noMcpClient.claimNext({ nodeId: "node-mac-1", credential }),
      isTailnetCode("mcp_not_configured"),
    );
    const noOptInClient = createTailnetNodeClient({
      send: countingSend, peer: { peerId: PEER_MAC }, expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT, remoteOptIn: false, nodeId: "node-mac-1",
    });
    await assert.rejects(
      noOptInClient.claimNext({ nodeId: "node-mac-1", credential }),
      isTailnetCode("remote_not_opted_in"),
    );
    assert.equal(gateSends, 0);

    // Node RPCs are fenced from submit/admin traffic on this transport.
    for (const rpc of ["job.submit", "enrolment.issue", "node.remove", "fleet.snapshot"]) {
      await assert.rejects(
        handler.handle({ rpc, serverId: SERVER_ID, nonce: nextNonce(), payload: {} }, { peerId: PEER_MAC }),
        isTailnetCode("forbidden"),
      );
    }
    assert.equal((await d.list({ principal: OWNER })).length, 2);
    assert.ok(sends.length > 0);

    // The generic submit/admin surface never trusts a body-claimed
    // peerId: tailnet enrolment there requires trusted transport
    // context (`verifiedPeerId`, supplied by the hosting server from
    // the verified connection peer), so a stolen token or credential
    // plus a stated peerId cannot bypass the tailnet handler.
    const genericToken = await d.createEnrolmentToken({ nodeId: "node-mac-generic", peerId: PEER_MAC });
    const genericEnrol = await d.handle({
      method: "POST", path: "/nodes/enrol",
      body: {
        enrolmentToken: genericToken.enrolmentToken, nodeId: "node-mac-generic",
        kind: "tailnet-mac", peerId: PEER_MAC, mcpEndpoint: MCP_ENDPOINT,
        capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
        labels: { host: "mac" }, os: "darwin/arm64",
      },
    });
    assert.equal(genericEnrol.status, 401);
    await assert.rejects(d.getNode({ nodeId: "node-mac-generic" }), isJobCode("not_found"));
    // The refused generic enrol did not consume the token: enrolment
    // through the attested tailnet transport still succeeds.
    const trustedEnrol = await handler.handle({
      rpc: "node.enrol", serverId: SERVER_ID, nonce: nextNonce(),
      payload: {
        enrolmentToken: genericToken.enrolmentToken, nodeId: "node-mac-generic",
        kind: "tailnet-mac", mcpEndpoint: MCP_ENDPOINT,
        capabilities: ["read"], capacity: { totalWeight: 1, availableWeight: 1 },
        labels: { host: "mac" }, os: "darwin/arm64",
      },
    }, { peerId: PEER_MAC });
    assert.equal(typeof trustedEnrol.result.credential, "string");
    assert.equal(trustedEnrol.result.peerId, PEER_MAC);
    // Token issuance on the generic surface likewise binds only the
    // trusted context peer, never a body-claimed one.
    const genericIssued = await d.handle({
      method: "POST", path: "/enrolments", principal: OWNER,
      body: { nodeId: "node-mac-issued", peerId: PEER_MAC },
    });
    assert.equal(genericIssued.status, 201);
    assert.equal(genericIssued.body.peerId, null);
    // Claimed-peer heartbeat/claim on the generic surface fail closed;
    // the same calls with trusted transport context succeed.
    const claimedHeartbeat = await d.handle({
      method: "POST", path: "/nodes/node-mac-1/heartbeat",
      body: { credential, peerId: PEER_MAC },
    });
    assert.equal(claimedHeartbeat.status, 401);
    const claimedClaim = await d.handle({
      method: "POST", path: "/nodes/node-mac-1/claim",
      body: { credential, peerId: PEER_MAC },
    });
    assert.equal(claimedClaim.status, 401);
    const trustedHeartbeat = await d.handle({
      method: "POST", path: "/nodes/node-mac-1/heartbeat", verifiedPeerId: PEER_MAC,
      body: { credential },
    });
    assert.equal(trustedHeartbeat.status, 200);

    // Revocation: removal revokes credential + peer binding together;
    // later RPCs fail even with the formerly bound identity.
    const removed = await d.removeNode({ nodeId: "node-mac-1", credential, peerId: PEER_MAC });
    assert.equal(removed.state, "removed");
    assert.deepEqual(removed.lostJobIds, ["job-tailnet-1"]);
    await assert.rejects(
      handler.handle({
        rpc: "node.heartbeat", serverId: SERVER_ID, nonce: nextNonce(),
        nodeId: "node-mac-1", credential, payload: {},
      }, { peerId: PEER_MAC }),
      isJobCode("unauthorized"),
    );
    await assert.rejects(
      client.claimNext({ nodeId: "node-mac-1", credential }),
      isJobCode("unauthorized"),
    );
  } finally {
    d.close();
  }
});

test("a healthy labelled Mac gets only matching opt-in work; default and host:vps stay on the VPS", async () => {
  const { dispatcher: d } = harness();
  try {
    const vps = await enrolVpsDirect(d);
    const { client } = tailnetStack(d);
    const macToken = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    const macPull = macPullNode(client, macToken.enrolmentToken);
    await macPull.enrol();
    assert.equal(macPull.credential !== undefined, true);
    const vpsPull = createPullNode({ dispatcher: d, nodeId: "node-vps-1", credential: vps.credential });

    const jobDefault = makeJob("job-default-1");
    const jobVps = makeJob("job-vps-1", { placement: { host: "vps" } });
    const jobMac = makeJob("job-mac-1", { placement: { host: "mac", remote: true } });
    const jobMacNoOpt = makeJob("job-mac-noopt-1", { placement: { host: "mac" } });
    for (const job of [jobDefault, jobVps, jobMac]) {
      await d.submit({ principal: OWNER, grant: grantWithAccount(), job });
    }
    // A host:mac job without the remote opt-in answers `never` on every
    // node (Mac: remote opt-in required; VPS: host mismatch), so submit
    // rejects it unschedulable and stores nothing.
    await assert.rejects(
      d.submit({ principal: OWNER, grant: grantWithAccount(), job: jobMacNoOpt }),
      (error) => error.code === "unschedulable" && /remote opt-in/.test(error.message),
    );
    await assert.rejects(
      d.status({ principal: OWNER, jobId: "job-mac-noopt-1" }),
      isJobCode("not_found"),
    );

    // The one eligibility rule conceives default work as host:vps: the
    // Mac is never eligible for it.
    const evalDefault = await d.capacity({ job: jobDefault });
    assert.equal(evalDefault.chosenNodeId, "node-vps-1");
    assert.equal(nodeEval(evalDefault, "node-mac-1").eligible, false);
    assert.match(nodeEval(evalDefault, "node-mac-1").reason, /host mismatch/);

    const evalVps = await d.capacity({ job: jobVps });
    assert.equal(evalVps.chosenNodeId, "node-vps-1");
    assert.equal(nodeEval(evalVps, "node-mac-1").eligible, false);

    const evalMac = await d.capacity({ job: jobMac });
    assert.equal(evalMac.chosenNodeId, "node-mac-1");
    assert.match(nodeEval(evalMac, "node-vps-1").reason, /host mismatch/);

    const evalNoOpt = await d.capacity({ job: jobMacNoOpt });
    assert.equal(evalNoOpt.admissible, false);
    assert.match(nodeEval(evalNoOpt, "node-mac-1").reason, /remote opt-in/);

    // Claims through the real pull paths obey the same boundary.
    const macClaim = await macPull.claimNext();
    assert.equal(macClaim.jobId, "job-mac-1");
    assert.equal(await macPull.claimNext(), null);

    assert.equal((await vpsPull.claimNext()).jobId, "job-default-1");
    assert.equal((await vpsPull.claimNext()).jobId, "job-vps-1");
    assert.equal(await vpsPull.claimNext(), null);

    assert.equal((await d.status({ principal: OWNER, jobId: "job-mac-1" })).currentNodeId, "node-mac-1");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-default-1" })).currentNodeId, "node-vps-1");
    assert.equal((await d.status({ principal: OWNER, jobId: "job-vps-1" })).currentNodeId, "node-vps-1");
  } finally {
    d.close();
  }
});

test("lease renewal survives reconnect without a second claim", async () => {
  const { dispatcher: d, tick } = harness();
  try {
    const { client, handler, sendFor } = tailnetStack(d);
    const macToken = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    const pull1 = macPullNode(client, macToken.enrolmentToken);
    await pull1.enrol();
    const credential = pull1.credential;
    assert.equal(typeof credential, "string");

    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: makeJob("job-mac-live-1", { placement: { host: "mac", remote: true } }),
    });
    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: makeJob("job-mac-live-2", { placement: { host: "mac", remote: true } }),
    });

    const claimed = await pull1.claimNext();
    assert.equal(claimed.jobId, "job-mac-live-1");
    const eventsBefore = (await d.readEvents({ principal: OWNER, jobId: "job-mac-live-1" })).events.length;

    // Reconnect: a fresh client + pull node presenting the same verified
    // peer and credential renews the running job's lease in place.
    tick(15_000);
    const reconnectClient = createTailnetNodeClient({
      send: sendFor(PEER_MAC), peer: { peerId: PEER_MAC }, expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT, remoteOptIn: true, nodeId: "node-mac-1",
    });
    const pull2 = macPullNode(reconnectClient, undefined, {
      credential,
      snapshot: () => ({
        capacity: { totalWeight: 10, availableWeight: 9 },
        freeSlots: 1,
        cliLogin: "mac-user",
        cliAccount: ACCOUNT,
        runningJobIds: ["job-mac-live-1"],
      }),
    });
    const beaten = await pull2.heartbeatNow();
    assert.deepEqual(beaten.renewedJobIds, ["job-mac-live-1"]);
    const held = await d.status({ principal: OWNER, jobId: "job-mac-live-1" });
    assert.equal(held.leaseExpiresAt, claimed.lease.expiresAt + 15_000);
    assert.equal(held.attemptId, claimed.attemptId);
    assert.equal(held.fencingToken, claimed.fencingToken);
    assert.equal(held.status, "running");
    // Renewal is not a claim: no new event for the running job.
    assert.equal(
      (await d.readEvents({ principal: OWNER, jobId: "job-mac-live-1" })).events.length,
      eventsBefore,
    );

    // A reconnect presenting another peer cannot renew the lease.
    tick(15_000);
    const wrongClient = createTailnetNodeClient({
      send: sendFor(PEER_OTHER), peer: { peerId: PEER_OTHER }, expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT, remoteOptIn: true, nodeId: "node-mac-1",
    });
    const wrongPull = macPullNode(wrongClient, undefined, {
      credential,
      snapshot: () => ({ runningJobIds: ["job-mac-live-1"] }),
    });
    await assert.rejects(wrongPull.heartbeatNow(), isJobCode("unauthorized"));
    assert.equal((await d.status({ principal: OWNER, jobId: "job-mac-live-1" })).leaseExpiresAt, held.leaseExpiresAt);

    // The reconnected pull's next claim is the next job — never a
    // second claim of the still-running first job.
    const second = await pull2.claimNext();
    assert.equal(second.jobId, "job-mac-live-2");
    const firstAfter = await d.status({ principal: OWNER, jobId: "job-mac-live-1" });
    assert.equal(firstAfter.status, "running");
    assert.equal(firstAfter.attemptId, claimed.attemptId);
    assert.equal(firstAfter.fencingToken, claimed.fencingToken);

    // Over a JSON-round-tripped transport (what a real socket does),
    // a genuine server proof still verifies when the result carries
    // undefined-valued properties: completing without an exitCode
    // yields a terminal event with payload.exitCode undefined in
    // memory, dropped by JSON in transit. The completion is
    // accepted, not discarded as wrong_server.
    const jsonClient = createTailnetNodeClient({
      send: async (request) => JSON.parse(JSON.stringify(
        await handler.handle(JSON.parse(JSON.stringify(request)), { peerId: PEER_MAC }),
      )),
      peer: { peerId: PEER_MAC }, expectedServerId: SERVER_ID,
      expectedServerPublicKey: SERVER_KEYS.publicKey,
      workerMcpEndpoint: MCP_ENDPOINT, remoteOptIn: true, nodeId: "node-mac-1",
    });
    const staged = await d.stageOutboxArtifact({
      jobId: second.jobId, nodeId: "node-mac-1", credential, peerId: PEER_MAC,
      attemptId: second.attemptId, fencingToken: second.fencingToken,
      kind: RESULT_KIND, dataBase64: Buffer.from("done\n", "utf8").toString("base64"),
      destination: "briefs", resultFileName: "result.json",
    });
    const completed = await jsonClient.complete({
      nodeId: "node-mac-1", credential, jobId: second.jobId,
      attemptId: second.attemptId, fencingToken: second.fencingToken, status: "completed",
      artifactRefs: [staged.stagedRef],
    });
    assert.equal(completed.status, "completed");
    assert.equal(completed.event.payload.exitCode, undefined);
    assert.equal((await d.status({ principal: OWNER, jobId: "job-mac-live-2" })).status, "completed");
  } finally {
    d.close();
  }
});

test("a claimed job's PNG input file reads back exact bytes through the tailnet handler", async () => {
  const { dispatcher: d } = harness();
  try {
    const { client } = tailnetStack(d);
    const macToken = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    const macPull = macPullNode(client, macToken.enrolmentToken);
    await macPull.enrol();
    const credential = macPull.credential;
    assert.equal(typeof credential, "string");

    // A real 1x1 PNG; the staged bytes must survive the round trip
    // byte-for-byte, including across chunk boundaries.
    const png = Buffer.from(
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8Xw8AAwMCAO+ip1sAAAAASUVORK5CYII=",
      "base64",
    );
    const sha256 = createHash("sha256").update(png).digest("hex");
    const staged = await d.stageInputFile({
      principal: OWNER, sha256, sizeBytes: png.length, offset: 0,
      dataBase64: png.toString("base64"),
    });
    assert.equal(staged.complete, true);

    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: {
        ...makeJob("job-tailnet-png-1", { placement: { host: "mac", remote: true } }),
        workspace: {
          repository: "not-so-fat/agent-runner",
          ref: "b".repeat(40),
          sha: "b".repeat(40),
        },
        inputFiles: [{ path: "screenshot.png", sha256, sizeBytes: png.length }],
      },
    });

    const claimed = await macPull.claimNext();
    assert.equal(claimed.jobId, "job-tailnet-png-1");
    assert.equal(typeof client.readInputFile, "function");

    // Read in two chunks through the tailnet node client (which routes
    // over the tailnet handler to the dispatcher under the claim fence,
    // with the verified peer and node identity preserved).
    const fence = {
      jobId: claimed.jobId, nodeId: "node-mac-1", credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const first = await client.readInputFile({ ...fence, sha256, offset: 0, length: 16 });
    assert.equal(first.sha256, sha256);
    assert.equal(first.sizeBytes, png.length);
    assert.equal(first.eof, false);
    const second = await client.readInputFile({
      ...fence, sha256, offset: 16, length: png.length - 16,
    });
    assert.equal(second.eof, true);
    const readBack = Buffer.concat([
      Buffer.from(first.dataBase64, "base64"),
      Buffer.from(second.dataBase64, "base64"),
    ]);
    assert.deepEqual(readBack, png);
  } finally {
    d.close();
  }
});

// Job file transfer (2026-12-29-runner-file-transfer): one mechanism,
// both directions. Files longer than one signed message move as
// fenced pieces over the tailnet transport: staged input files down
// to the node (`job.readInputFile`), result and transcript up to the
// dispatcher (`job.stageOutboxArtifact`).
test("job files longer than one signed message move in full in both directions over the tailnet transport", async () => {
  const { dispatcher: d } = harness();
  const sha = (bytes) => createHash("sha256").update(bytes).digest("hex");
  try {
    const { client, sends } = tailnetStack(d);
    const macToken = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    const macPull = macPullNode(client, macToken.enrolmentToken);
    await macPull.enrol();
    const credential = macPull.credential;

    // 9 MiB of non-repeating bytes each way: three pieces.
    const MIB = 1024 * 1024;
    const filler = (seed, size) => {
      const out = Buffer.alloc(size);
      let x = seed;
      for (let i = 0; i < size; i += 1) { x = (x * 1103515245 + 12345) & 0x7fffffff; out[i] = x >>> 16; }
      return out;
    };
    const input = filler(7, 9 * MIB);
    const inputSha = sha(input);
    for (let offset = 0; offset < input.length; offset += OUTBOX_ARTIFACT_CHUNK_BYTES) {
      await d.stageInputFile({
        principal: OWNER, sha256: inputSha, sizeBytes: input.length, offset,
        dataBase64: input.subarray(offset, offset + OUTBOX_ARTIFACT_CHUNK_BYTES).toString("base64"),
      });
    }
    const summary = `blocked: ${"long owner instructions ".repeat(100)}`;
    const result = Buffer.concat([
      Buffer.from("# Result\n\n"), Buffer.from(filler(11, 9 * MIB).toString("base64")),
      Buffer.from(`\n\n\`\`\`agent-result\n${JSON.stringify({ schema: "agent-result/1", outcome: "blocked", summary })}\n\`\`\`\n`),
    ]);
    const transcript = Buffer.from(filler(13, 5 * MIB).toString("hex"));

    await d.submit({
      principal: OWNER,
      grant: grantWithAccount(),
      job: {
        ...makeJob("job-tailnet-files-1", { placement: { host: "mac", remote: true } }),
        workspace: { repository: "not-so-fat/agent-runner", ref: "b".repeat(40), sha: "b".repeat(40) },
        inputFiles: [{ path: "inputs/big.bin", sha256: inputSha, sizeBytes: input.length }],
        result: { path: "files-result.md" },
        outboxReturn: { destination: "briefs", resultFileName: "files-result.md" },
      },
    });
    const claimed = await macPull.claimNext();
    assert.equal(claimed.jobId, "job-tailnet-files-1");
    const fence = {
      jobId: claimed.jobId, nodeId: "node-mac-1", credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };

    // Down: the staged input reads back byte-for-byte, piece by piece.
    const pieces = [];
    for (let offset = 0; ;) {
      const piece = await client.readInputFile({ ...fence, sha256: inputSha, offset, length: OUTBOX_ARTIFACT_CHUNK_BYTES });
      const bytes = Buffer.from(piece.dataBase64, "base64");
      pieces.push(bytes);
      offset += bytes.length;
      if (piece.eof) break;
    }
    assert.equal(pieces.length, 3);
    assert.equal(sha(Buffer.concat(pieces)), inputSha, "input file arrives in full");

    // Up: result and transcript return through the node's outbox
    // client over the signed transport, in pieces.
    const dir = mkdtempSync(join(tmpdir(), "agent-runner-tailnet-files-"));
    writeFileSync(join(dir, "files-result.md"), result);
    writeFileSync(join(dir, "transcript.log"), transcript);
    const outbox = createRemoteOutboxClient({ dispatcher: client, nodeId: "node-mac-1", credential, retryDelayMs: 1 });
    const before = sends.length;
    const stagedTranscript = await outbox.stage({
      jobId: claimed.jobId, fence, kind: TRANSCRIPT_KIND, mediaType: "text/plain",
      sourcePath: join(dir, "transcript.log"), authorizedRoot: dir,
    });
    assert.equal(stagedTranscript.sizeBytes, transcript.length);
    const stagedResult = await outbox.stage({
      jobId: claimed.jobId, fence, kind: RESULT_KIND, mediaType: "application/json",
      sourcePath: join(dir, "files-result.md"), authorizedRoot: dir,
      destination: "briefs", resultFileName: "files-result.md",
    });
    assert.equal(stagedResult.sha256, sha(result));
    assert.equal(stagedResult.sizeBytes, result.length);
    const stageCalls = sends.slice(before);
    assert.ok(stageCalls.every((request) => request.rpc === "job.stageOutboxArtifact"));
    assert.equal(stageCalls.length, Math.ceil(transcript.length / OUTBOX_ARTIFACT_CHUNK_BYTES) + Math.ceil(result.length / OUTBOX_ARTIFACT_CHUNK_BYTES));
    assert.ok(
      stageCalls.every((request) => Buffer.byteLength(request.payload.dataBase64, "base64") <= OUTBOX_ARTIFACT_CHUNK_BYTES),
      "no single message carries more than one piece",
    );

    // A repeated last piece (lost response) is a no-op that returns the
    // staged entry; an out-of-step piece and another node are refused.
    const last = stageCalls.at(-1).payload;
    const repeat = await client.stageOutboxArtifact({ ...last, credential });
    assert.equal(repeat.deduplicated, true);
    assert.equal(repeat.sha256, sha(result));
    await assert.rejects(
      client.stageOutboxArtifact({ ...last, credential, offset: 5 }),
      (error) => /outbox_offset_mismatch/.test(String(error?.message)),
    );
    const { client: otherClient } = tailnetStack(d, { peerId: PEER_OTHER });
    await assert.rejects(otherClient.stageOutboxArtifact({ ...stageCalls[0].payload, credential }));

    // The blocked terminal publishes the full result and links it.
    const completed = await client.complete({
      ...fence, status: "failed", exitCode: 0, reason: summary.slice(0, 500),
      failure: { code: "worker_blocked", reason: summary.slice(0, 500), exitCode: 0 },
      artifactRefs: [stagedTranscript.stagedRef, stagedResult.stagedRef],
    });
    assert.equal(completed.status, "failed");
    const snapshot = await d.status({ principal: OWNER, jobId: claimed.jobId });
    assert.equal(snapshot.failure.code, "worker_blocked");
    assert.equal(snapshot.failure.reason.length, 500);
    assert.equal(snapshot.failure.result.sizeBytes, result.length);
    assert.equal(snapshot.failure.result.sha256, sha(result));
    assert.equal(sha(readFileSync(snapshot.failure.result.path)), sha(result), "the owner reads the whole result file");
  } finally {
    d.close();
  }
});

// Rollout: the agent-box 0.13.x shim carries portable uploads inside
// the one artifact RPC that release signs (`job.appendArtifact` with
// `portableUpload`) and hands them to `stageOutboxArtifact`. Pieces
// must pass through that route untouched, so a node on the new build
// returns long files through a dispatcher still wired that way.
test("pieces pass through the 0.13.x shim's appendArtifact route", async () => {
  const { dispatcher: d } = harness();
  const sha = (bytes) => createHash("sha256").update(bytes).digest("hex");
  try {
    const append = d.appendArtifact.bind(d);
    d.appendArtifact = (args) => (args.portableUpload === true ? d.stageOutboxArtifact(args) : append(args));
    const { client, sends } = tailnetStack(d);
    const macToken = await d.createEnrolmentToken({ nodeId: "node-mac-1", peerId: PEER_MAC });
    const macPull = macPullNode(client, macToken.enrolmentToken);
    await macPull.enrol();
    const credential = macPull.credential;
    await d.submit({
      principal: OWNER, grant: grantWithAccount(),
      job: makeJob("job-tailnet-shim-1", { placement: { host: "mac", remote: true } }),
    });
    const claimed = await macPull.claimNext();
    const fence = {
      jobId: claimed.jobId, nodeId: "node-mac-1", credential,
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    const bytes = Buffer.alloc(OUTBOX_ARTIFACT_CHUNK_BYTES + 4096, "r");
    const dir = mkdtempSync(join(tmpdir(), "agent-runner-tailnet-shim-"));
    writeFileSync(join(dir, "result.json"), bytes);
    const shimDispatcher = {
      ...client,
      stageOutboxArtifact: (args) => client.appendArtifact({ ...args, portableUpload: true }),
    };
    const outbox = createRemoteOutboxClient({ dispatcher: shimDispatcher, nodeId: "node-mac-1", credential, retryDelayMs: 1 });
    const before = sends.length;
    const staged = await outbox.stage({
      jobId: claimed.jobId, fence, kind: RESULT_KIND, sourcePath: join(dir, "result.json"), authorizedRoot: dir,
    });
    assert.equal(staged.sha256, sha(bytes));
    assert.deepEqual(sends.slice(before).map((request) => request.rpc), ["job.appendArtifact", "job.appendArtifact"]);

    // A dispatcher that predates pieces treats each one as a whole
    // artifact: the declared whole-file hash cannot match, so the
    // upload fails closed instead of delivering a fragment.
    const legacy = {
      stageOutboxArtifact: async (args) => {
        const got = Buffer.from(args.dataBase64, "base64");
        if (got.length !== args.sizeBytes || sha(got) !== args.sha256) {
          const error = new Error("declared length/hash does not match the uploaded bytes");
          error.code = "integrity_mismatch";
          throw error;
        }
        return { kind: args.kind, seq: 1, sha256: args.sha256, sizeBytes: got.length };
      },
    };
    const legacyOutbox = createRemoteOutboxClient({ dispatcher: legacy, nodeId: "node-mac-1", credential, retryDelayMs: 1 });
    await assert.rejects(
      legacyOutbox.stage({ jobId: claimed.jobId, fence, kind: RESULT_KIND, sourcePath: join(dir, "result.json"), authorizedRoot: dir }),
      (error) => error.code === "integrity_mismatch",
    );
    // …while a file of at most one piece is the same single call as before.
    writeFileSync(join(dir, "small.json"), "{}\n");
    const small = await legacyOutbox.stage({ jobId: claimed.jobId, fence, kind: RESULT_KIND, sourcePath: join(dir, "small.json"), authorizedRoot: dir });
    assert.equal(small.sizeBytes, 3);
  } finally {
    d.close();
  }
});
