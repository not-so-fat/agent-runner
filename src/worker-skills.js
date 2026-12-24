// Thin consumer of the merged Deck worker MCP HTTP contract
// (agent-deck docs/WORKER_MCP_HTTP_CONTRACT.md, PR #332): streamable HTTP
// MCP on the VPS tailnet address at port 2211, path `/mcp`, scoped per-run
// bearer in the Authorization header only. Remote nodes without a local
// Deck opt in with AGENT_DECK_WORKER_MCP_URL; without it, launches use
// the single normal local Deck MCP endpoint (see src/service.js).
//
// Contract, unchanged from the producer:
//   POST   http://<vps-tailnet-ip>:2211/mcp   initialize / tools/list / tools/call
//   GET    http://<vps-tailnet-ip>:2211/mcp   server->client stream
//   DELETE http://<vps-tailnet-ip>:2211/mcp   close the session
//   every /mcp request: Authorization: Bearer <per-run runner-grant token>
//   plus the mcp-session-id returned by initialize on follow-ups, and the
//   optional scope headers x-agent-deck-deck-id / x-agent-deck-workspace
//   (checked by the producer against the grant, never trusted).
//
// Safety rules enforced here, fail closed with no fallback to broad Deck
// access: the endpoint must be a tailnet (100.64.0.0/10, fd7a:115c:a1e0::/48,
// *.ts.net) or loopback (isolated fixtures) http(s) URL at path /mcp with
// no userinfo, query or fragment (tokens never travel in URLs); redirects
// are never followed with scoped credentials; a missing per-run token is
// an error before any request; errors are sanitized (the bearer never
// appears in messages, logs, argv or retained workspace files — runtimes
// receive the header as a ${AGENT_DECK_RUN_TOKEN} env template, see
// src/adapters.js).

import { MCP_PROTOCOL_VERSION } from "./mcp.js";
import { PROTOCOL_VERSION } from "./protocol.js";

export const WORKER_MCP_PATH = "/mcp";
export const WORKER_MCP_DEFAULT_PORT = 2211;
export const WORKER_SKILL_SERVER_NAME = "agent-deck";
export const WORKER_TOKEN_ENV = "AGENT_DECK_RUN_TOKEN";
export const WORKER_TOKEN_TEMPLATE = `Bearer \${${WORKER_TOKEN_ENV}}`;
export const WORKER_SKILL_TOOL = "get_playbook";

export class WorkerSkillError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "WorkerSkillError";
    this.code = code;
  }
}

const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/** Strip IPv6 brackets and lowercase a URL hostname for class checks. */
function bareHost(hostname) {
  return String(hostname ?? "").trim().toLowerCase().replace(/^\[|\]$/g, "");
}

/** Tailscale CGNAT IPv4 (100.64.0.0/10) or ULA IPv6 (fd7a:115c:a1e0::/48). */
export function isTailnetHost(hostname) {
  const host = bareHost(hostname);
  const ipv4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  if (ipv4) {
    const [a, b] = [Number(ipv4[1]), Number(ipv4[2])];
    return a === 100 && b >= 64 && b <= 127;
  }
  if (host.includes(":")) return host.startsWith("fd7a:115c:a1e0:");
  return host.endsWith(".ts.net") && host.length > ".ts.net".length;
}

/** Loopback hosts exist for isolated fixtures only. */
export function isLoopbackHost(hostname) {
  const host = bareHost(hostname);
  if (host === "localhost" || host === "::1") return true;
  const ipv4 = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  return ipv4 !== null && ipv4.slice(1).every((part) => Number(part) <= 255);
}

/**
 * Validate and normalize a configured worker MCP endpoint. Accepts a bare
 * `host[:port]`, an origin, or the full `.../mcp` URL; the result always
 * ends at the published `/mcp` path. Throws WorkerSkillError with a
 * sanitized message (the raw input is never echoed: it may carry a token).
 */
export function normalizeWorkerMcpUrl(value) {
  if (!isNonEmptyString(value?.trim?.())) {
    throw new WorkerSkillError("worker_skill_invalid_target", "worker MCP endpoint must be a non-empty string");
  }
  const raw = value.trim();
  let url;
  try {
    url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(raw) ? raw : `http://${raw}`);
  } catch {
    throw new WorkerSkillError("worker_skill_invalid_target", "worker MCP endpoint is not a valid URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new WorkerSkillError("worker_skill_invalid_target", "worker MCP endpoint must use http or https");
  }
  if (url.username || url.password) {
    throw new WorkerSkillError(
      "worker_skill_invalid_target",
      "worker MCP endpoint URL must not embed credentials; the per-run token travels in the Authorization header only",
    );
  }
  if (url.search) {
    throw new WorkerSkillError(
      "worker_skill_invalid_target",
      "worker MCP endpoint URL must not carry a query string; tokens never belong in URLs",
    );
  }
  if (url.hash) {
    throw new WorkerSkillError("worker_skill_invalid_target", "worker MCP endpoint URL must not carry a fragment");
  }
  if (!["", "/", WORKER_MCP_PATH].includes(url.pathname)) {
    throw new WorkerSkillError(
      "worker_skill_invalid_target",
      `worker MCP endpoint path must be ${WORKER_MCP_PATH} (the published Deck worker contract); got a different path`,
    );
  }
  const host = bareHost(url.hostname);
  if (!isTailnetHost(host) && !isLoopbackHost(host)) {
    throw new WorkerSkillError(
      "worker_skill_invalid_target",
      `worker MCP endpoint host ${host} is not a tailnet address (100.64.0.0/10, fd7a:115c:a1e0::/48, *.ts.net) or loopback; refusing to send scoped credentials to an unconfigured target`,
    );
  }
  if (!url.port) url.port = String(WORKER_MCP_DEFAULT_PORT);
  url.pathname = WORKER_MCP_PATH;
  return { href: url.href, origin: url.origin, host, port: Number(url.port) };
}

/**
 * The HTTP MCP server handed to a launch adapter in worker-HTTP mode. The
 * bearer is an env template (`Bearer ${AGENT_DECK_RUN_TOKEN}`), never the
 * token itself: adapters keep the template in argv/config and only the
 * child env carries the per-run value (Codex maps it to
 * `bearer_token_env_var`). Scope headers carry the job's deck/workspace.
 */
export function workerSkillServerSpec({ url, deckId, workspaceRoot } = {}) {
  const endpoint = normalizeWorkerMcpUrl(url);
  const headers = { Authorization: WORKER_TOKEN_TEMPLATE };
  if (isNonEmptyString(deckId)) headers["x-agent-deck-deck-id"] = deckId;
  if (isNonEmptyString(workspaceRoot)) headers["x-agent-deck-workspace"] = workspaceRoot;
  return { name: WORKER_SKILL_SERVER_NAME, url: endpoint.href, headers };
}

/**
 * Per-run credential resolution for HTTP mode: only a credential scoped
 * to this job/run itself qualifies (the job's own grant reference,
 * distinct per run, so concurrent runs cannot reuse each other's
 * bearer). Node-wide credentials — `AGENT_RUNNER_GRANT_REFERENCE` and
 * `AGENT_DECK_WORKER_MCP_TOKEN` — are deliberately NOT consulted here:
 * a grant (and any node-configured reference for it) is reusable across
 * jobs, so either would hand concurrent runs the same bearer and could
 * carry broader Deck access than this run's grant. Returns null when
 * the job carries no run-scoped credential — callers must fail closed
 * (a claim-carried credential, resolved by the node daemon per claim,
 * is the other run-scoped source; see src/service.js).
 */
export function resolveWorkerSkillToken({ job } = {}) {
  for (const candidate of [job?.grantRef, job?.grantReference]) {
    if (isNonEmptyString(candidate)) return candidate;
  }
  return null;
}

/**
 * Resolve the opt-in HTTP binding from node environment. Unset
 * AGENT_DECK_WORKER_MCP_URL => null (local Deck MCP endpoint applies).
 * An invalid endpoint throws here, at node startup, with no fallback.
 */
export function resolveWorkerSkillBinding(env = process.env) {
  const raw = env.AGENT_DECK_WORKER_MCP_URL;
  if (!isNonEmptyString(raw?.trim?.())) return null;
  const endpoint = normalizeWorkerMcpUrl(raw);
  return {
    url: endpoint.href,
    origin: endpoint.origin,
    tokenFor: (job) => resolveWorkerSkillToken({ job, env }),
    serverFor: (ctx = {}) =>
      workerSkillServerSpec({
        url: endpoint.href,
        deckId: ctx.deckId ?? ctx.job?.deckId,
        workspaceRoot: ctx.workspaceRoot,
      }),
    clientFor: (ctx = {}) =>
      createWorkerSkillClient({
        url: endpoint.href,
        // ctx.grantRef is the worker's per-run resolved credential
        // (claim/job-scoped only in HTTP mode — never a per-grant or
        // node-wide shared reference), so concurrent runs each
        // authenticate with their own scoped credential.
        token: ctx.token ?? ctx.grantRef ?? resolveWorkerSkillToken({ job: ctx.job }),
        deckId: ctx.deckId ?? ctx.job?.deckId,
        workspaceRoot: ctx.workspaceRoot,
      }),
  };
}

function redactToken(text, token) {
  let out = String(text ?? "");
  if (isNonEmptyString(token)) out = out.split(token).join("[REDACTED]");
  return out;
}

/**
 * Streamable-HTTP MCP client for one run's session against the Deck worker
 * endpoint, speaking exactly the published contract. Used by the node for
 * launch preflight (initialize + tools/list, session closed on every
 * path). Redirects are refused (never follow with scoped credentials),
 * the bearer stays in the Authorization header only, and every error is
 * sanitized before it can reach a log, outcome or job record.
 */
export function createWorkerSkillClient({
  url,
  token,
  deckId,
  workspaceRoot,
  fetchFn = fetch,
  timeoutMs = 5_000,
  requireToken = true,
  initializeOnly = false,
} = {}) {
  const endpoint = normalizeWorkerMcpUrl(url);
  let bearer = isNonEmptyString(token) ? token : null;
  let sessionId = null;
  let closed = false;
  let nextId = 1;

  const fail = (code, message) => new WorkerSkillError(code, redactToken(message, bearer));

  // Deck's own message from an error envelope (`error.message`, a string
  // `error`, or a top-level `message`), else the plain trimmed body.
  // Surfaced verbatim on the thrown error (`deckMessage`) so a local-mode
  // preflight can report it as the job's `deck_bind_failed` reason.
  function deckMessageFrom(text) {
    const raw = String(text ?? "").trim();
    if (!raw) return null;
    try {
      const parsed = JSON.parse(raw);
      const message = typeof parsed?.error === "string" ? parsed.error
        : parsed?.error?.message ?? parsed?.message ?? null;
      if (typeof message === "string" && message.trim().length > 0) {
        return redactToken(message.trim().slice(0, 500), bearer);
      }
    } catch { /* plain-text body below */ }
    return redactToken(raw.slice(0, 500), bearer);
  }

  function failWithDeckMessage(code, message) {
    const error = fail(code, message);
    error.deckMessage = message;
    return error;
  }

  function headersFor(session) {
    return {
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      ...(bearer ? { Authorization: `Bearer ${bearer}` } : {}),
      ...(isNonEmptyString(deckId) ? { "x-agent-deck-deck-id": deckId } : {}),
      ...(isNonEmptyString(workspaceRoot) ? { "x-agent-deck-workspace": workspaceRoot } : {}),
      ...(session && sessionId ? { "mcp-session-id": sessionId } : {}),
    };
  }

  async function request(body, { session = false, signal: callerSignal, timeout = timeoutMs } = {}) {
    if (requireToken && !bearer) {
      throw fail(
        "worker_skill_auth_missing",
        "no per-run credential configured for the worker skill endpoint; refusing unauthenticated access with no fallback to broad Deck access",
      );
    }
    if (closed) throw fail("worker_skill_closed", "worker skill session is already closed");
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeout);
    timer.unref?.();
    const onCallerAbort = () => controller.abort();
    callerSignal?.addEventListener?.("abort", onCallerAbort, { once: true });
    let res;
    try {
      res = await fetchFn(endpoint.href, {
        method: body === null ? "DELETE" : "POST",
        headers: headersFor(session),
        ...(body === null ? {} : { body: JSON.stringify(body) }),
        redirect: "manual",
        signal: controller.signal,
      });
    } catch (error) {
      if (callerSignal?.aborted || error?.name === "AbortError") {
        throw fail("worker_skill_aborted", `worker MCP request aborted (${endpoint.origin}${WORKER_MCP_PATH})`);
      }
      const cause = error?.cause?.code ?? error?.code ?? "network error";
      throw fail(
        "worker_skill_unavailable",
        `worker MCP endpoint unavailable at ${endpoint.origin}${WORKER_MCP_PATH} (${redactToken(cause, bearer)})`,
      );
    } finally {
      clearTimeout(timer);
      callerSignal?.removeEventListener?.("abort", onCallerAbort);
    }
    if (res?.type === "opaqueredirect" || (res?.status >= 300 && res?.status < 400)) {
      throw fail(
        "worker_skill_redirect",
        `worker MCP endpoint at ${endpoint.origin}${WORKER_MCP_PATH} answered a redirect; refusing to follow redirects with scoped credentials`,
      );
    }
    return res;
  }

  function parseBody(text, id) {
    if (!text?.trim()) return null;
    try {
      const parsed = JSON.parse(text);
      if (Array.isArray(parsed)) return parsed.find((entry) => entry?.id === id) ?? parsed[0] ?? null;
      return parsed;
    } catch {
      // Server-sent events: last data frame for this id (or the last frame).
      let found = null;
      for (const line of text.split(/\r?\n/)) {
        if (!line.startsWith("data:")) continue;
        try {
          const parsed = JSON.parse(line.slice(5).trim());
          if (id === undefined || parsed?.id === id) found = parsed;
        } catch { /* keep scanning */ }
      }
      return found;
    }
  }

  async function rpc(method, params, { signal } = {}) {
    const id = nextId++;
    const res = await request(
      { jsonrpc: "2.0", id, method, params },
      { session: true, signal },
    );
    const text = await res.text().catch(() => "");
    const envelopeMessage = (() => {
      try { return JSON.parse(text)?.error?.message ?? null; } catch { return null; }
    })();
    if (res.status === 401) {
      throw fail(
        "worker_skill_auth_rejected",
        `worker MCP endpoint rejected the per-run credential (401${envelopeMessage ? ` ${envelopeMessage}` : ""}); the token may be missing, expired or revoked`,
      );
    }
    if (res.status === 403) {
      throw fail(
        "worker_skill_out_of_scope",
        `worker MCP endpoint refused the request as outside the run grant scope (403${envelopeMessage ? ` ${envelopeMessage}` : ""})`,
      );
    }
    if (res.status === 404) {
      throw fail("worker_skill_session_stale", "worker MCP session is unknown or stale (404); initialize a fresh session");
    }
    if (!res.ok) {
      throw fail("worker_skill_unavailable", `worker MCP endpoint returned HTTP ${res.status} at ${endpoint.origin}${WORKER_MCP_PATH}`);
    }
    const parsed = parseBody(text, id);
    if (parsed?.error) {
      throw fail(
        "worker_skill_protocol",
        `worker MCP ${method} failed: ${redactToken(parsed.error.message ?? "unknown error", bearer)}`,
      );
    }
    return parsed?.result ?? null;
  }

  const client = {
    get sessionId() { return sessionId; },
    get closed() { return closed; },

    async initialize({ signal } = {}) {
      const res = await request(
        {
          jsonrpc: "2.0",
          id: nextId++,
          method: "initialize",
          params: {
            protocolVersion: MCP_PROTOCOL_VERSION,
            capabilities: {},
            clientInfo: { name: "agent-runner", version: PROTOCOL_VERSION },
          },
        },
        { signal },
      );
      const text = await res.text().catch(() => "");
      const deckMessage = deckMessageFrom(text);
      if (res.status === 401) {
        throw fail(
          "worker_skill_auth_rejected",
          `worker MCP endpoint rejected the per-run credential (401${deckMessage ? ` ${deckMessage}` : ""}); the token may be missing, expired or revoked`,
        );
      }
      if (res.status === 403) {
        const message = deckMessage ?? "worker MCP endpoint refused initialize as outside the run grant scope (403 RESOURCE_OUT_OF_SCOPE)";
        throw failWithDeckMessage("worker_skill_out_of_scope", message);
      }
      if (res.status === 404) {
        throw failWithDeckMessage(
          "worker_skill_unavailable",
          deckMessage ?? `worker MCP endpoint not found (404) at ${endpoint.origin}${WORKER_MCP_PATH}`,
        );
      }
      if (!res.ok) {
        throw failWithDeckMessage(
          "worker_skill_unavailable",
          deckMessage ?? `worker MCP endpoint returned HTTP ${res.status} at ${endpoint.origin}${WORKER_MCP_PATH}`,
        );
      }
      sessionId = res.headers?.get?.("mcp-session-id") ?? null;
      if (!isNonEmptyString(sessionId)) {
        throw fail("worker_skill_protocol", "worker MCP initialize response carried no mcp-session-id");
      }
      // Notifications answer 202 with no body; a failure here fails the run.
      const note = await request(
        { jsonrpc: "2.0", method: "notifications/initialized" },
        { session: true, signal },
      ).catch((error) => { throw error; });
      if (!note.ok && note.status !== 202) {
        throw fail("worker_skill_protocol", `worker MCP notifications/initialized returned HTTP ${note.status}`);
      }
      return { sessionId, protocolVersion: MCP_PROTOCOL_VERSION };
    },

    async listTools(options = {}) {
      const result = await rpc("tools/list", {}, options);
      return (result?.tools ?? []).map((tool) => tool?.name).filter(isNonEmptyString);
    },

    async callTool(name, args = {}, options = {}) {
      return rpc("tools/call", { name, arguments: args }, options);
    },

    /** Initialize and confirm the permitted skill tool is advertised. */
    async verify({ signal } = {}) {
      await client.initialize({ signal });
      if (initializeOnly) return { tools: [] };
      const tools = await client.listTools({ signal });
      if (!tools.includes(WORKER_SKILL_TOOL)) {
        throw fail(
          "worker_skill_tool_unavailable",
          `worker MCP endpoint does not advertise ${WORKER_SKILL_TOOL} for this run's grant profile`,
        );
      }
      return { tools };
    },

    /** Best-effort DELETE of the session; drops the bearer either way. */
    async close() {
      if (closed) return;
      try {
        if (sessionId) await request(null, { session: true, timeout: 2_000 });
      } catch { /* cleanup is best-effort; the bearer is dropped below */ }
      closed = true;
      sessionId = null;
      bearer = null;
    },
  };
  return client;
}

/**
 * Local-mode Deck preflight client: the same streamable-HTTP client with
 * no bearer (the local endpoint carries no Authorization header) whose
 * `verify()` is exactly the bind check — `initialize` with the job's
 * `x-agent-deck-deck-id` / `x-agent-deck-workspace` scope headers, then
 * close the session. A Deck rejection (e.g. 404
 * `LAUNCH_DECK_INVALID: Deck not found`) throws with that message on
 * `error.deckMessage` so the node can fail the job `deck_bind_failed`
 * with Deck's own words, before any CLI starts.
 */
export function createLocalDeckPreflightClient({
  url,
  deckId,
  workspaceRoot,
  fetchFn = fetch,
  timeoutMs = 5_000,
} = {}) {
  const client = createWorkerSkillClient({
    url,
    token: null,
    deckId,
    workspaceRoot,
    fetchFn,
    timeoutMs,
    requireToken: false,
    initializeOnly: true,
  });
  client.deckPreflight = true;
  return client;
}
