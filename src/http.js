// Production HTTP transport for the durable dispatcher (src/jobs.js).
//
// Server side (`createRunnerHttpServer`): one node:http listener in front
// of a JobDispatcher and a GrantStore. Three surfaces, all JSON over POST:
//
//   /v1/rpc     owner protocol messages (the same typed submit messages the
//               fixture transport serves: submit, status, list, cancel,
//               resume, events.read, transfer, callback retarget, fleet).
//               Every request authenticates `payload.auth` (ownerId +
//               grantId + opaque reference) against the GrantStore; the
//               grant used to validate a submit is rebuilt from the
//               registry, never taken from the request.
//   /v1/node    pull-node RPCs (enrol with a single-use token, heartbeat,
//               claim, fenced log/artifact writes, complete, drain). The
//               dispatcher checks the node credential on every call.
//               Tailnet (remote Mac) kinds are refused here: they belong
//               on the signed tailnet transport (private/tailnet.js).
//   /v1/admin   operator calls authenticated by the local admin token
//               (issue an enrolment token, read a job status for cancel
//               propagation, drain/undrain/retire a named node without
//               its credential).
//
// Client side: `createHttpTransport` is a drop-in transport for
// SubmitClient (`send(message)` / `onMessage(handler)`); after an
// `events.read` reply it long-polls the dispatcher's resumable wait and
// emits each new event as a streamed message until the terminal one, so
// `wait` blocks without a status-polling loop. `createHttpNodeDispatcher`
// exposes the dispatcher node surface PullNode/LocalWorker need over
// /v1/node.

import { createServer } from "node:http";
import { timingSafeEqual } from "node:crypto";

import {
  CONTRACT_VERSION,
  MESSAGE_TYPES,
  PROTOCOL_NAME,
  PROTOCOL_VERSION,
  TAILNET_NODE_KIND,
  TERMINAL_JOB_STATUSES,
  grantDeckIds,
  parseCursor,
} from "./protocol.js";
import { SUBMIT_TYPES } from "./client.js";
import { GrantError } from "./grants.js";

export const DEFAULT_DISPATCHER_ENDPOINT = "127.0.0.1:2210";
export const EVENTS_WAIT = "events.wait";
const MAX_BODY_BYTES = 8 * 1024 * 1024;
const WAIT_TIMEOUT_MS = 25_000;

export const NODE_RPC_METHODS = Object.freeze([
  "enrolNodeWithToken",
  "heartbeatNode",
  "getNodeProfile",
  "claimNext",
  "appendLog",
  "appendArtifact",
  "stageOutboxArtifact",
  "readInputFile",
  "complete",
  "releaseClaim",
  "drainNode",
  "undrainNode",
]);

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);

/** Parse `host:port` (IPv6 as `[::1]:port`). Throws TypeError. */
export function parseBind(bind) {
  if (typeof bind !== "string" || bind.length === 0) throw new TypeError("bind must be host:port");
  const match = /^(?:\[([^\]]+)\]|([^:]+)):(\d{1,5})$/.exec(bind.trim());
  if (!match) throw new TypeError(`bind must be host:port, got ${JSON.stringify(bind)}`);
  const host = match[1] ?? match[2];
  const port = Number(match[3]);
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw new TypeError(`bind port out of range: ${bind}`);
  return { host, port };
}

/**
 * Loopback hosts for the HTTP dispatcher listener: `localhost`, `::1`, or
 * an `127.0.0.0/8` address. The production HTTP transport is a local
 * dispatch surface (dispatcher and its same-host clients/nodes); remote
 * nodes belong on the signed tailnet transport (private/tailnet.js), which
 * owns its own explicit non-wildcard bind rules. Refusing every other
 * host here means `dispatcher --bind` can never expose the owner, node
 * and admin surfaces to a network by accident.
 */
export function isLoopbackBindHost(host) {
  const bare = String(host ?? "").trim().toLowerCase();
  if (bare === "localhost" || bare === "::1") return true;
  const ipv4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(bare);
  return ipv4 !== null && Number(ipv4[1]) === 127 && ipv4.slice(1).every((part) => Number(part) <= 255);
}

function endpointUrl(endpoint, path) {
  const text = String(endpoint ?? DEFAULT_DISPATCHER_ENDPOINT);
  const base = /^https?:\/\//.test(text) ? text.replace(/\/+$/, "") : `http://${text}`;
  return `${base}${path}`;
}

function sameSecret(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length === 0) return false;
  const left = Buffer.from(a);
  const right = Buffer.from(b);
  return left.length === right.length && timingSafeEqual(left, right);
}

// JobError/GrantError codes -> the stable codes SubmitClient recognizes.
function clientCode(code) {
  switch (code) {
    case "owner_unauthorized":
    case "forbidden":
    case "unauthenticated":
    case "unauthorized":
      return "owner_unauthorized";
    case "not_found":
      return "job_not_found";
    case "validation":
      return "invalid_job";
    case "invalid_job":
      return "invalid_job";
    case "already_terminal":
      return "job_terminal";
    case "owner_conflict":
      return "owner_conflict";
    case "unschedulable":
      return "unschedulable";
    case "deck_key_missing":
      return "deck_key_missing";
    case "worker_deck_policy_missing":
    case "worker_deck_not_approved":
    case "worker_deck_revision_conflict":
      return code;
    case "input_file_missing":
    case "input_file_integrity_mismatch":
    case "input_file_offset_mismatch":
      return code;
    default:
      return "service_error";
  }
}

function snapshotOf(record) {
  // Preserve dispatcher placement: jobs.current_node_id reaches the
  // record as currentNodeId (and now its snapshot). An unassigned job
  // keeps null — never an invented node.
  const currentNodeId = record && "currentNodeId" in record
    ? (record.currentNodeId ?? null)
    : record?.snapshot && "currentNodeId" in record.snapshot
      ? (record.snapshot.currentNodeId ?? null)
      : (record?.nodeId ?? null);
  if (record?.snapshot) return { ...record.snapshot, currentNodeId, wakeTarget: record.wakeTarget };
  return {
    contractVersion: CONTRACT_VERSION,
    jobId: record.jobId,
    status: record.status,
    reason: record.status === "queued" ? (record.reason ?? "waiting: queued for an eligible node") : (record.reason ?? null),
    currentNodeId,
    seq: Math.max(1, record.seq ?? 1),
    ts: record.updatedAt ?? Date.now(),
    wakeTarget: record.wakeTarget,
    ...(record.failure ? { failure: record.failure } : {}),
  };
}

// Capacity queries carry a (possibly synthetic) job describing the work
// whose eligibility the operator wants inspected. Only the fields the
// eligibility rule reads are forwarded — prompts, wake targets, owner or
// credential claims in the payload are out of scope and never reach the
// dispatcher (or the response).
function sanitizeCapacityJob(job) {
  if (job === undefined || job === null) return undefined;
  if (!isObject(job)) throw new RpcFailure("invalid_job", "capacity job must be an object when present");
  const out = {};
  for (const key of ["clientId", "runtime", "model", "mode", "deckId"]) {
    if (typeof job[key] === "string" && job[key].length > 0) out[key] = job[key];
  }
  if (isObject(job.placement)) {
    out.placement = {};
    if (typeof job.placement.host === "string" && job.placement.host.length > 0) out.placement.host = job.placement.host;
    if (typeof job.placement.remote === "boolean") out.placement.remote = job.placement.remote;
    if (typeof job.placement.node === "string" && job.placement.node.length > 0) out.placement.node = job.placement.node;
  }
  if (isObject(job.labels)) out.labels = { ...job.labels };
  if (Array.isArray(job.inputFiles)) out.inputFiles = job.inputFiles.map(() => ({}));
  return out;
}

function afterSeqOf(cursor) {
  if (cursor === undefined || cursor === null) return 0;
  const parsed = typeof cursor === "string" ? parseCursor(cursor) : cursor;
  return Number.isInteger(parsed?.afterSeq) && parsed.afterSeq >= 0 ? parsed.afterSeq : 0;
}

class RpcFailure extends Error {
  constructor(code, message, extra = {}) {
    super(message);
    this.code = code;
    this.extra = extra;
  }
}

/**
 * Server-side router for owner protocol messages. Returns the response
 * payload (without `replyTo`); failures return `{ error: { code, message } }`.
 */
export function createOwnerRpcHandler({ dispatcher, grants }) {
  const authenticate = (auth) => {
    const grant = grants.authenticate(auth);
    return { grant, principal: { ownerId: grant.subject.id } };
  };

  async function route(message) {
    const payload = isObject(message?.payload) ? message.payload : {};
    const type = message?.type;
    const { grant, principal } = authenticate(payload.auth);
    switch (type) {
      case SUBMIT_TYPES.SUBMIT: {
        const { job, wakeTarget } = payload;
        if (!isObject(job)) throw new RpcFailure("invalid_job", "job must be an object");
        // A v2 job carries no owner: the dispatcher's door takes the
        // owner from the grant authenticated above, and a v1 job is
        // rejected there naming the retired contract version.
        const out = await dispatcher.submit({ principal, job, grant, wakeTarget });
        const snap = snapshotOf(out);
        return { jobId: out.jobId, runId: out.jobId, status: snap.status, reason: snap.reason, currentNodeId: snap.currentNodeId ?? null, seq: snap.seq, ts: snap.ts, wakeTarget: out.wakeTarget };
      }
      case SUBMIT_TYPES.STATUS: {
        const out = await dispatcher.status({ principal, jobId: payload.jobId });
        return { jobId: out.jobId, status: snapshotOf(out) };
      }
      case SUBMIT_TYPES.LIST: {
        const rows = await dispatcher.list({ principal });
        return { jobs: rows.map(snapshotOf) };
      }
      case SUBMIT_TYPES.CANCEL: {
        const out = await dispatcher.cancel({ principal, jobId: payload.jobId });
        const result = { jobId: out.jobId, status: snapshotOf(out) };
        if (out.event && out.event.kind === "terminal") result.event = out.event;
        return result;
      }
      case SUBMIT_TYPES.RESUME: {
        if (payload.wakeTarget !== undefined) {
          await dispatcher.retargetCallback({ principal, jobId: payload.jobId, wakeTarget: payload.wakeTarget });
        }
        const read = await dispatcher.readEvents({ principal, jobId: payload.jobId, afterSeq: afterSeqOf(payload.cursor) });
        const status = await dispatcher.status({ principal, jobId: payload.jobId });
        return { jobId: payload.jobId, events: read.events, afterSeq: read.afterSeq, status: snapshotOf(status) };
      }
      case SUBMIT_TYPES.EVENTS_READ: {
        const from = afterSeqOf(payload.cursor);
        const read = await dispatcher.readEvents({ principal, jobId: payload.jobId, afterSeq: from });
        const out = { jobId: payload.jobId, events: read.events, afterSeq: read.afterSeq, status: read.status };
        if (read.events.length === 0 && from > 0 && TERMINAL_JOB_STATUSES.includes(read.status)) {
          const prior = await dispatcher.readEvents({ principal, jobId: payload.jobId, afterSeq: from - 1 });
          const last = prior.events.at(-1);
          if (last?.kind === "terminal" && last.seq === from) out.terminal = last;
        }
        return out;
      }
      case EVENTS_WAIT: {
        const timeoutMs = Math.min(Math.max(Number(payload.timeoutMs) || WAIT_TIMEOUT_MS, 1), 60_000);
        const read = await dispatcher.wait({ principal, jobId: payload.jobId, afterSeq: afterSeqOf(payload.cursor), timeoutMs });
        return { jobId: payload.jobId, events: read.events, afterSeq: read.afterSeq, status: read.status };
      }
      case SUBMIT_TYPES.TRANSFER: {
        const out = await dispatcher.transferOwnership({
          principal,
          jobId: payload.jobId,
          newOwnerId: payload.newOwnerId,
          expectedOwnerId: payload.expectedOwnerId ?? principal.ownerId,
          wakeTarget: payload.wakeTarget,
        });
        return {
          jobId: out.jobId,
          status: snapshotOf(out),
          previousOwnerId: out.previousOwnerId,
          newOwnerId: out.newOwnerId,
          wakeTarget: out.wakeTarget,
          retargeted: out.retargeted ?? 0,
        };
      }
      case SUBMIT_TYPES.RETARGET_CALLBACK: {
        const out = await dispatcher.retargetCallback({ principal, jobId: payload.jobId, wakeTarget: payload.wakeTarget });
        return { jobId: out.jobId, wakeTarget: out.wakeTarget, retargeted: out.retargeted ?? 0 };
      }
      case SUBMIT_TYPES.FLEET_SNAPSHOT:
        return { snapshot: await dispatcher.fleetSnapshot({ principal }) };
      case SUBMIT_TYPES.CAPACITY: {
        // Authenticated scope only: `grant`/`principal` were rebuilt from
        // the registry by `authenticate` above, never taken from the
        // request. A capacity job naming a deck outside the grant's
        // provisioned decks is out of scope and fails closed with no
        // nodes exposed.
        const capacityJob = sanitizeCapacityJob(payload.job);
        if (capacityJob?.deckId !== undefined) {
          const decks = grantDeckIds(grant);
          if (decks.length === 0 || !decks.includes(capacityJob.deckId)) {
            throw new RpcFailure("owner_unauthorized", "owner authentication failed");
          }
        }
        if (payload.labels !== undefined && !isObject(payload.labels)) {
          throw new RpcFailure("invalid_job", "capacity labels must be an object when present");
        }
        const query = { principal, grant };
        if (capacityJob !== undefined) query.job = capacityJob;
        if (typeof payload.clientId === "string") query.clientId = payload.clientId;
        if (isObject(payload.labels)) query.labels = { ...payload.labels };
        const result = await dispatcher.capacity(query);
        return {
          nodes: result?.nodes ?? [],
          status: result?.status ?? null,
          admissible: result?.admissible ?? false,
          chosenNodeId: result?.chosenNodeId ?? null,
          labels: result?.labels ?? {},
          account: result?.account ?? null,
        };
      }
      case SUBMIT_TYPES.WORKER_DECKS_LIST: {
        // Scoped read (NOT-1485): the caller is derived from the grant
        // authenticated above (`grant.callerDeckId` registration), never
        // from the request; response is policy ∩ grant, caller-first.
        const scoped = await dispatcher.listWorkerDecks({ principal, grant });
        return { callerId: scoped.callerId, revision: scoped.revision, decks: scoped.decks };
      }
      case SUBMIT_TYPES.FLEET_HEALTH:
        return dispatcher.readFleetHealthEvents({ principal, cursor: payload.cursor, afterSeq: payload.afterSeq });
      case SUBMIT_TYPES.STAGE_INPUT_FILE:
      case "inputFile.stage":
      case "input-file.stage":
      case "stageInputFile": {
        // Authenticated exactly like submit: `authenticate` above verified
        // payload.auth against the grant registry, and the grant rebuilt
        // from it (never the request) is what the dispatcher validates.
        const out = await dispatcher.stageInputFile({
          principal,
          grant,
          sha256: payload.sha256,
          sizeBytes: payload.sizeBytes,
          offset: payload.offset,
          dataBase64: payload.dataBase64,
        });
        return {
          sha256: out.sha256,
          sizeBytes: out.sizeBytes,
          heldBytes: out.heldBytes,
          offset: out.offset,
          complete: out.complete,
          eof: out.eof,
          deduplicated: out.deduplicated ?? false,
        };
      }
      default:
        throw new RpcFailure("unsupported_type", `unsupported message type: ${type}`);
    }
  }

  return async function handleOwnerRpc(message) {
    try {
      return await route(message);
    } catch (error) {
      const jobId = message?.payload?.jobId ?? message?.payload?.job?.id;
      if (error instanceof RpcFailure) {
        return { error: { code: error.code, message: error.message }, ...error.extra };
      }
      if (error instanceof GrantError || typeof error?.code === "string") {
        const code = error instanceof GrantError ? error.code : clientCode(error.code);
        // Grant failures never echo detail; job errors keep their message.
        const text = code === "owner_unauthorized" ? "owner authentication failed" : String(error.message ?? code);
        return { error: { code, message: text }, ...(jobId ? { jobId } : {}) };
      }
      return { error: { code: "service_error", message: "dispatcher error" } };
    }
  };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new RpcFailure("payload_too_large", "request body too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try {
        resolve(chunks.length === 0 ? {} : JSON.parse(Buffer.concat(chunks).toString("utf8")));
      } catch {
        reject(new RpcFailure("bad_request", "request body must be JSON"));
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, body) {
  const text = JSON.stringify(body ?? null);
  res.writeHead(status, { "content-type": "application/json", "content-length": Buffer.byteLength(text) });
  res.end(text);
}

function bearer(req) {
  const header = req.headers.authorization ?? "";
  return header.startsWith("Bearer ") ? header.slice(7) : "";
}

/**
 * Build the HTTP server. `adminToken` authenticates /v1/admin calls.
 * Returns `{ server, listen(bind) -> Promise<{ host, port }>, close() }`.
 */
export function createRunnerHttpServer({ dispatcher, grants, adminToken, log = () => {} } = {}) {
  if (!dispatcher) throw new TypeError("createRunnerHttpServer requires a dispatcher");
  if (!grants) throw new TypeError("createRunnerHttpServer requires a grant store");
  const ownerRpc = createOwnerRpcHandler({ dispatcher, grants });

  async function nodeRpc(body) {
    const { method } = body ?? {};
    const args = isObject(body?.args) ? { ...body.args } : {};
    if (!NODE_RPC_METHODS.includes(method)) throw new RpcFailure("unsupported_method", `unsupported node method: ${method}`);
    // Peer identity is never caller-claimed on this surface.
    delete args.peerId;
    delete args.mcpEndpoint;
    if (args.kind === TAILNET_NODE_KIND) {
      throw new RpcFailure("unauthorized", "tailnet nodes enrol through the tailnet transport");
    }
    const result = await dispatcher[method](args);
    return { result: result ?? null };
  }

  async function adminRpc(path, body) {
    if (path === "/v1/admin/enrolment-token") {
      return dispatcher.createEnrolmentToken({ nodeId: body.nodeId, ttlMs: body.ttlMs });
    }
    if (path === "/v1/admin/job-status") {
      const out = await dispatcher.status({ principal: { ownerId: body.ownerId }, jobId: body.jobId });
      return { jobId: out.jobId, status: out.status };
    }
    if (path === "/v1/admin/node-drain") {
      return dispatcher.adminDrainNode({ nodeId: body.nodeId });
    }
    if (path === "/v1/admin/node-undrain") {
      return dispatcher.adminUndrainNode({ nodeId: body.nodeId });
    }
    if (path === "/v1/admin/node-retire" || path === "/v1/admin/node-remove") {
      if (body.force !== undefined && typeof body.force !== "boolean") {
        throw new RpcFailure("validation", "force must be a boolean when present");
      }
      return dispatcher.adminRetireNode({ nodeId: body.nodeId, force: body.force === true });
    }
    throw new RpcFailure("not_found", `no route for ${path}`);
  }

  const server = createServer(async (req, res) => {
    const path = (req.url ?? "/").split("?")[0];
    try {
      if (req.method === "GET" && path === "/healthz") {
        sendJson(res, 200, { ok: true });
        return;
      }
      if (req.method !== "POST") {
        sendJson(res, 404, { error: { code: "not_found", message: `no route for ${req.method} ${path}` } });
        return;
      }
      const body = await readBody(req);
      if (path === "/v1/rpc") {
        const payload = await ownerRpc(body);
        sendJson(res, 200, {
          protocol: PROTOCOL_NAME,
          version: PROTOCOL_VERSION,
          type: payload?.error ? MESSAGE_TYPES.JOB_ERROR : MESSAGE_TYPES.JOB_RESULT,
          payload,
        });
        return;
      }
      if (path === "/v1/node") {
        sendJson(res, 200, await nodeRpc(body));
        return;
      }
      if (path.startsWith("/v1/admin/")) {
        if (!sameSecret(bearer(req), adminToken)) {
          sendJson(res, 401, { error: { code: "unauthorized", message: "admin token required" } });
          return;
        }
        sendJson(res, 200, { result: await adminRpc(path, body) });
        return;
      }
      sendJson(res, 404, { error: { code: "not_found", message: `no route for POST ${path}` } });
    } catch (error) {
      const code = typeof error?.code === "string" ? error.code : "service_error";
      if (!(typeof error?.code === "string")) log(`request ${path} failed: ${error?.stack ?? error}`);
      const status = code === "service_error" ? 500 : 400;
      if (!res.headersSent) sendJson(res, status, { error: { code, message: String(error?.message ?? code) } });
    }
  });
  server.keepAliveTimeout = 65_000;
  server.requestTimeout = 120_000;

  return {
    server,
    listen(bind) {
      const { host, port } = parseBind(bind);
      if (!isLoopbackBindHost(host)) {
        return Promise.reject(new TypeError(
          `dispatcher bind host ${JSON.stringify(host)} is not loopback; the HTTP dispatcher listens on loopback only (127.0.0.0/8, ::1, localhost) — remote nodes use the signed tailnet transport`,
        ));
      }
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, host, () => {
          server.off("error", reject);
          const address = server.address();
          resolve({ host: address.address, port: address.port });
        });
      });
    },
    close() {
      return new Promise((resolve) => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      });
    },
  };
}

async function postJson(url, body, { fetchFn = fetch, headers = {}, signal } = {}) {
  const response = await fetchFn(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
    signal,
  });
  const text = await response.text();
  let parsed;
  try {
    parsed = text ? JSON.parse(text) : null;
  } catch {
    throw new Error(`dispatcher returned non-JSON (HTTP ${response.status})`);
  }
  return { status: response.status, body: parsed };
}

/**
 * SubmitClient transport over HTTP. Options: `endpoint` (host:port or URL,
 * default 127.0.0.1:2210), `fetchFn` (test seam), `waitTimeoutMs`.
 */
export function createHttpTransport({ endpoint = DEFAULT_DISPATCHER_ENDPOINT, fetchFn = fetch, waitTimeoutMs = WAIT_TIMEOUT_MS } = {}) {
  const handlers = new Set();
  const controllers = new Set();
  let closed = false;
  let counter = 0;
  const url = endpointUrl(endpoint, "/v1/rpc");

  const emit = (message) => {
    for (const handler of [...handlers]) {
      try { handler(message); } catch { /* isolated */ }
    }
  };

  const call = async (message) => {
    const controller = new AbortController();
    controllers.add(controller);
    try {
      const { body } = await postJson(url, message, { fetchFn, signal: controller.signal });
      if (!isObject(body) || !isObject(body.payload)) throw new Error("dispatcher returned no payload");
      return body.payload;
    } finally {
      controllers.delete(controller);
    }
  };

  const respond = (request, payload) => emit({
    protocol: PROTOCOL_NAME,
    version: PROTOCOL_VERSION,
    type: payload?.error ? MESSAGE_TYPES.JOB_ERROR : MESSAGE_TYPES.JOB_RESULT,
    id: `http-resp-${++counter}`,
    ts: Date.now(),
    payload: { ...payload, replyTo: request.id },
  });

  const emitEvent = (event) => emit({
    protocol: PROTOCOL_NAME,
    version: PROTOCOL_VERSION,
    type: MESSAGE_TYPES[`EVENT_${String(event.kind).toUpperCase()}`] ?? MESSAGE_TYPES.EVENT_STATUS,
    id: `http-evt-${++counter}`,
    ts: Date.now(),
    payload: event,
  });

  // Follow a job's events after `afterSeq` until its terminal event.
  async function follow(request, afterSeq) {
    let from = afterSeq;
    while (!closed) {
      let payload;
      try {
        payload = await call({
          ...request,
          type: EVENTS_WAIT,
          id: `${request.id}-wait-${++counter}`,
          payload: { jobId: request.payload.jobId, auth: request.payload.auth, cursor: { jobId: request.payload.jobId, afterSeq: from }, timeoutMs: waitTimeoutMs },
        });
      } catch {
        if (closed) return;
        await new Promise((resolve) => setTimeout(resolve, 1_000));
        continue;
      }
      if (payload.error) return;
      for (const event of payload.events ?? []) {
        emitEvent(event);
        if (event.kind === "terminal") return;
      }
      from = Number.isInteger(payload.afterSeq) ? payload.afterSeq : from;
      if (TERMINAL_JOB_STATUSES.includes(payload.status) && (payload.events ?? []).length === 0) return;
    }
  }

  return {
    async send(message) {
      if (closed) throw new Error("transport closed");
      const payload = await call(message);
      respond(message, payload);
      if (message.type === SUBMIT_TYPES.EVENTS_READ && !payload.error) {
        const events = payload.events ?? [];
        const done = payload.terminal || events.some((event) => event.kind === "terminal");
        if (!done) {
          const afterSeq = Number.isInteger(payload.afterSeq) ? payload.afterSeq : afterSeqOf(message.payload?.cursor);
          void follow(message, afterSeq);
        }
      }
      return message;
    },
    onMessage(handler) {
      handlers.add(handler);
      return () => handlers.delete(handler);
    },
    close() {
      closed = true;
      for (const controller of controllers) controller.abort();
      handlers.clear();
    },
  };
}

class NodeRpcError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

/**
 * Dispatcher node surface over /v1/node for PullNode/LocalWorker. With an
 * `adminToken`, the admin calls (`createEnrolmentToken`, `status` for
 * cancel propagation, and `adminDrainNode`/`adminUndrainNode`/
 * `adminRetireNode`) are available; the node-credential drain/undrain
 * stay on `drainNode`/`undrainNode` over /v1/node.
 */
export function createHttpNodeDispatcher({ endpoint = DEFAULT_DISPATCHER_ENDPOINT, adminToken = null, fetchFn = fetch } = {}) {
  const nodeUrl = endpointUrl(endpoint, "/v1/node");
  const adminHeaders = adminToken ? { authorization: `Bearer ${adminToken}` } : {};
  const unwrap = ({ status, body }) => {
    if (status >= 400 || isObject(body?.error)) {
      throw new NodeRpcError(body?.error?.code ?? "service_error", body?.error?.message ?? `HTTP ${status}`);
    }
    return body?.result ?? null;
  };
  const rpc = async (method, args) => unwrap(await postJson(nodeUrl, { method, args }, { fetchFn }));
  const admin = async (path, body) => unwrap(await postJson(endpointUrl(endpoint, path), body, { fetchFn, headers: adminHeaders }));
  const surface = {};
  for (const method of NODE_RPC_METHODS) {
    surface[method] = (args = {}) => rpc(method, args);
  }
  surface.createEnrolmentToken = ({ nodeId, ttlMs } = {}) => admin("/v1/admin/enrolment-token", { nodeId, ttlMs });
  if (adminToken) {
    surface.status = async ({ principal, jobId } = {}) => admin("/v1/admin/job-status", { ownerId: principal?.ownerId, jobId });
    surface.adminDrainNode = ({ nodeId } = {}) => admin("/v1/admin/node-drain", { nodeId });
    surface.adminUndrainNode = ({ nodeId } = {}) => admin("/v1/admin/node-undrain", { nodeId });
    surface.adminRetireNode = ({ nodeId, force } = {}) => admin("/v1/admin/node-retire", { nodeId, force: force === true });
    surface.adminRemoveNode = surface.adminRetireNode;
  }
  return surface;
}
