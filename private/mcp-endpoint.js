// The node's one Deck MCP endpoint: loopback on a host that runs Deck, or
// a remote Deck reached over Tailscale (the key arrives with the job).
//
//   AGENT_RUNNER_DECK_MCP_URL         the endpoint (legacy alias:
//                                     AGENT_RUNNER_CLAUDE_MCP_URL)
//
// The node's Deck key comes only from the claim: the dispatcher sends
// each job's standing key (`deckKey` on the authenticated claim) and the
// node uses it for that job only. A claim with no key gives a
// bearer-free entry and bind check, and Deck's own answer decides. The
// retired per-node key-file variable (see
// `ignoredDeckTokenFileNotice`) is never read or opened.
//
// Safety rules: the endpoint is http(s) at path /mcp with no userinfo,
// query or fragment — enforced at node startup by
// `resolveNodeDeckEndpoint`; and whenever a claim carries a key, plain
// http is allowed only to a loopback or tailnet host (100.64.0.0/10,
// fd7a:115c:a1e0::/48, *.ts.net), enforced before any request is sent,
// so the key never leaves Tailscale in clear text. Redirects are never
// followed; errors are sanitized (the bearer never appears in messages,
// logs, argv or MCP config — runtimes receive it as a
// `${AGENT_DECK_RUN_TOKEN}` env template, see src/adapters.js).

import { MCP_PROTOCOL_VERSION } from "../src/mcp.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";

const RETIRED_TOKEN_FILE_ENV = "AGENT_RUNNER_DECK_MCP_TOKEN_FILE";

export const DECK_MCP_PATH = "/mcp";
export const DECK_MCP_SERVER_NAME = "agent-deck";
export const DECK_TOKEN_ENV = "AGENT_DECK_RUN_TOKEN";
export const DECK_TOKEN_TEMPLATE = `Bearer \${${DECK_TOKEN_ENV}}`;

export class DeckMcpError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "DeckMcpError";
    this.code = code;
  }
}

const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/**
 * The one-line startup notice for the retired per-node key-file
 * variable, or null when it is unset. The variable is ignored entirely
 * — the named file is never opened — because Deck keys now arrive with
 * the job on the claim. The notice carries no file content.
 */
export function ignoredDeckTokenFileNotice(env = process.env) {
  if (!isNonEmptyString(env?.[RETIRED_TOKEN_FILE_ENV])) return null;
  return `agent-runner node: ${RETIRED_TOKEN_FILE_ENV} is ignored — Deck keys now arrive with the job on the claim, so the key file can be deleted`;
}

/**
 * The standing Deck key carried on an authenticated claim, when the
 * dispatcher attached one (`deckKey` on the claim return, or nested on
 * the protocol claim as `claim.deckKey`). Only the documented
 * `deckKey` field is read — no aliases. The key never rides the
 * submitted/stored job, so a `job.deckKey` is deliberately not read.
 * Returns null when the claim carries no key (older dispatcher, or a
 * deck with no stored key) — the node then runs that job bearer-free
 * and Deck's own answer decides.
 */
export function claimDeckKey(claim) {
  for (const candidate of [claim?.deckKey, claim?.claim?.deckKey]) {
    if (isNonEmptyString(candidate)) return candidate;
  }
  return null;
}

/** Strip IPv6 brackets and lowercase a URL hostname for class checks. */
function bareHost(hostname) {
  return String(hostname ?? "").trim().toLowerCase().replace(/^\[|\]$/g, "");
}

/** Tailscale CGNAT IPv4 (100.64.0.0/10), ULA IPv6 (fd7a:115c:a1e0::/48) or MagicDNS. */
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

export function isLoopbackHost(hostname) {
  const host = bareHost(hostname);
  if (host === "localhost" || host === "::1") return true;
  const ipv4 = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  return ipv4 !== null && ipv4.slice(1).every((part) => Number(part) <= 255);
}

/**
 * Validate and normalize a Deck MCP endpoint. Accepts a bare
 * `host[:port]`, an origin, or the full `.../mcp` URL; the result always
 * ends at `/mcp`. Throws DeckMcpError with a sanitized message (the raw
 * input is never echoed: it may carry a secret).
 *
 * With `requireSafeTransport` (the default) plain http is refused to a
 * host that is neither loopback nor tailnet. Node startup resolves the
 * endpoint with that check deferred (`false`): no key exists at startup
 * any more, so the clear-text rule applies per job whenever a claim
 * carries a key (see src/service.js `nodeDeckOptions`).
 */
export function normalizeDeckMcpUrl(value, { requireSafeTransport = true } = {}) {
  const invalid = (message) => new DeckMcpError("deck_mcp_invalid_target", message);
  if (!isNonEmptyString(value?.trim?.())) throw invalid("Deck MCP endpoint must be a non-empty string");
  const raw = value.trim();
  let url;
  try {
    url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(raw) ? raw : `http://${raw}`);
  } catch {
    throw invalid("Deck MCP endpoint is not a valid URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") throw invalid("Deck MCP endpoint must use http or https");
  if (url.username || url.password) {
    throw invalid("Deck MCP endpoint URL must not embed credentials; the grant travels in the Authorization header only");
  }
  if (url.search) throw invalid("Deck MCP endpoint URL must not carry a query string; secrets never belong in URLs");
  if (url.hash) throw invalid("Deck MCP endpoint URL must not carry a fragment");
  if (!["", "/", DECK_MCP_PATH].includes(url.pathname)) throw invalid(`Deck MCP endpoint path must be ${DECK_MCP_PATH}`);
  const host = bareHost(url.hostname);
  if (requireSafeTransport && url.protocol === "http:" && !isTailnetHost(host) && !isLoopbackHost(host)) {
    throw invalid(
      `Deck MCP endpoint host ${host} is plain http to a host that is neither loopback nor a tailnet address (100.64.0.0/10, fd7a:115c:a1e0::/48, *.ts.net); use https or a tailnet address`,
    );
  }
  url.pathname = DECK_MCP_PATH;
  return { href: url.href, origin: url.origin, host };
}

/**
 * The node's Deck MCP endpoint from env, validated: `{ url, token }`
 * with `token` always null (the node's Deck key comes only from each
 * job's claim — there is no per-node key file any more); null when no
 * endpoint is configured (no Deck server is launched at all). The
 * endpoint shape (scheme, path /mcp, no userinfo/query/fragment) is
 * enforced here at startup; the plain-http clear-text host rule is
 * deferred to per-job claim-key handling. The retired key-file
 * variable is ignored entirely: never read, never opened (see
 * `ignoredDeckTokenFileNotice`, printed once by the node at startup).
 */
export function resolveNodeDeckEndpoint(env = process.env) {
  const raw = env?.AGENT_RUNNER_DECK_MCP_URL || env?.AGENT_RUNNER_CLAUDE_MCP_URL;
  if (!isNonEmptyString(raw)) return null;
  const endpoint = normalizeDeckMcpUrl(raw, { requireSafeTransport: false });
  return { url: endpoint.href, token: null };
}

function redactToken(text, token) {
  let out = String(text ?? "");
  if (isNonEmptyString(token)) out = out.split(token).join("[REDACTED]");
  return out;
}

/**
 * Streamable-HTTP MCP client for one Deck session. `verify()` is the bind
 * check: `initialize` with the job's `x-agent-deck-deck-id` /
 * `x-agent-deck-workspace` scope headers (plus the claim key as a bearer
 * when the claim carries one). Redirects are refused, the bearer stays in the
 * Authorization header only, and every error is sanitized. A Deck
 * rejection carries Deck's own message on `error.deckMessage`.
 */
export function createDeckMcpClient({
  url,
  token = null,
  deckId,
  workspaceRoot,
  fetchFn = fetch,
  timeoutMs = 5_000,
} = {}) {
  const endpoint = normalizeDeckMcpUrl(url);
  let bearer = isNonEmptyString(token) ? token : null;
  let sessionId = null;
  let closed = false;
  let nextId = 1;
  const where = `${endpoint.origin}${DECK_MCP_PATH}`;

  const fail = (code, message) => new DeckMcpError(code, redactToken(message, bearer));

  // Deck's own message from an error envelope (`error.message`, a string
  // `error`, or a top-level `message`), else the plain trimmed body.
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
    error.deckMessage = error.message;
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
    if (closed) throw fail("deck_mcp_closed", "Deck MCP session is already closed");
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
        throw fail("deck_mcp_aborted", `Deck MCP request aborted (${where})`);
      }
      const cause = error?.cause?.code ?? error?.code ?? "network error";
      throw fail("deck_mcp_unavailable", `Deck MCP endpoint unavailable at ${where} (${redactToken(cause, bearer)})`);
    } finally {
      clearTimeout(timer);
      callerSignal?.removeEventListener?.("abort", onCallerAbort);
    }
    if (res?.type === "opaqueredirect" || (res?.status >= 300 && res?.status < 400)) {
      throw fail("deck_mcp_redirect", `Deck MCP endpoint at ${where} answered a redirect; refusing to follow it`);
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

  function httpFailure(status, deckMessage) {
    if (status === 401) {
      return failWithDeckMessage(
        "deck_mcp_auth_rejected",
        deckMessage ?? "Deck MCP endpoint rejected the request (401); the job's Deck key is missing, wrong or revoked",
      );
    }
    if (status === 403) {
      return failWithDeckMessage("deck_mcp_out_of_scope", deckMessage ?? "Deck MCP endpoint refused the deck (403)");
    }
    if (status === 404) {
      return failWithDeckMessage("deck_mcp_unavailable", deckMessage ?? `Deck MCP endpoint not found (404) at ${where}`);
    }
    return failWithDeckMessage("deck_mcp_unavailable", deckMessage ?? `Deck MCP endpoint returned HTTP ${status} at ${where}`);
  }

  async function rpc(method, params, { signal } = {}) {
    const id = nextId++;
    const res = await request({ jsonrpc: "2.0", id, method, params }, { session: true, signal });
    const text = await res.text().catch(() => "");
    if (!res.ok) throw httpFailure(res.status, deckMessageFrom(text));
    const parsed = parseBody(text, id);
    if (parsed?.error) {
      throw fail("deck_mcp_protocol", `Deck MCP ${method} failed: ${redactToken(parsed.error.message ?? "unknown error", bearer)}`);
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
      if (!res.ok) throw httpFailure(res.status, deckMessageFrom(text));
      sessionId = res.headers?.get?.("mcp-session-id") ?? null;
      if (!isNonEmptyString(sessionId)) {
        throw fail("deck_mcp_protocol", "Deck MCP initialize response carried no mcp-session-id");
      }
      const note = await request({ jsonrpc: "2.0", method: "notifications/initialized" }, { session: true, signal });
      if (!note.ok && note.status !== 202) {
        throw fail("deck_mcp_protocol", `Deck MCP notifications/initialized returned HTTP ${note.status}`);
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

    /** The bind check: initialize with this job's scope headers. */
    async verify({ signal } = {}) {
      await client.initialize({ signal });
      return { tools: [] };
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
 * Pre-launch Deck bind check for one job: initialize against the node's
 * endpoint with the job's scope headers (and the claim key, when the claim carries one),
 * then close the session. A Deck rejection (e.g. 404
 * `LAUNCH_DECK_INVALID: Deck not found`, or the key's out-of-scope
 * refusal) throws with Deck's message on `error.deckMessage`, so the node
 * fails the job `deck_bind_failed` before any CLI starts.
 */
export function createLocalDeckPreflightClient({
  url,
  token = null,
  deckId,
  workspaceRoot,
  fetchFn = fetch,
  timeoutMs = 5_000,
} = {}) {
  return createDeckMcpClient({ url, token, deckId, workspaceRoot, fetchFn, timeoutMs });
}
