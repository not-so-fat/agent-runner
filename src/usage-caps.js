// Node-side usage-limit caps, re-checked against live provider usage.
//
// A launch that ends on the provider's usage limit caps that runtime on
// the node until the reset the error announced (or the default backoff).
// That record can outlive the real limit: the provider may lift it early
// (a reset credit, a plan change, a shorter real window), and a parsed or
// defaulted reset can simply be wrong. Holding a cap that live usage has
// already cleared parks every queued job for that client for hours.
//
// So an active cap is re-checked against a live usage reading, at most
// once per `recheckIntervalMs` per runtime. A reading clears the cap only
// when it is (a) definitely usable (`usable === true`) and (b) observed
// after the cap was recorded; an unusable, unknown or failed reading
// keeps the cap. The cap otherwise still lifts at its reset time.
//
// Probe contract: `probe(runtime)` (sync or async) returns
// `{ usable: true | false | null, observedAt?: ms }` or null when it has
// no reading for that runtime. It never sees credentials from here.
//
// The Codex probe reads `account/rateLimits/read` from the Codex App
// Server — the same read-only account call the Codex CLI and Dealer's
// capacity view use. It never starts a thread or a turn.

import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join } from "node:path";

/** Minimum gap between live re-checks of one capped runtime (60s). */
export const USAGE_CAP_RECHECK_INTERVAL_MS = 60_000;

/** Bound on one Codex App Server usage read (10s). */
export const CODEX_USAGE_READ_TIMEOUT_MS = 10_000;

/**
 * Usage verdict from an `account/rateLimits/read` result: true when the
 * account can run ordinary work now, false when a limit is reached, null
 * when the payload says neither.
 */
export function codexUsableFromRateLimits(result) {
  if (result === null || typeof result !== "object") return null;
  if (typeof result.ordinaryUsageAllowed === "boolean") return result.ordinaryUsageAllowed;
  const limits = result.rateLimits;
  if (limits === null || typeof limits !== "object") return null;
  if (limits.rateLimitReachedType !== null && limits.rateLimitReachedType !== undefined) return false;
  const used = [limits.primary, limits.secondary]
    .map((w) => (w && Number.isFinite(w.usedPercent) ? w.usedPercent : null))
    .filter((v) => v !== null);
  if (used.length === 0) return null;
  return used.every((v) => v < 100);
}

/**
 * One read-only Codex usage read through `codex app-server`: initialize,
 * then `account/rateLimits/read`. Resolves `{ usable, observedAt }`, or
 * null on any failure (missing binary, no login, timeout, bad payload).
 * Never rejects.
 */
export function readCodexUsage({
  binary = "codex",
  env = process.env,
  spawnFn = spawn,
  now = Date.now,
  timeoutMs = CODEX_USAGE_READ_TIMEOUT_MS,
  clientVersion = "0.0.0",
} = {}) {
  return new Promise((resolve) => {
    let child;
    let settled = false;
    let timer = null;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      try { child?.kill(); } catch { /* already gone */ }
      resolve(value);
    };
    try {
      child = spawnFn(binary, ["app-server"], { env, stdio: ["pipe", "pipe", "ignore"] });
    } catch {
      finish(null);
      return;
    }
    timer = setTimeout(() => finish(null), timeoutMs);
    timer.unref?.();
    child.on?.("error", () => finish(null));
    child.on?.("exit", () => finish(null));
    child.stdin?.on?.("error", () => finish(null));
    const send = (message) => {
      try { child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`); } catch { finish(null); }
    };
    let buffer = "";
    child.stdout?.setEncoding?.("utf8");
    child.stdout?.on("data", (chunk) => {
      buffer += chunk;
      let newline;
      while ((newline = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        let message;
        try { message = JSON.parse(line); } catch { continue; }
        if (message?.id === 1) {
          if (message.error) { finish(null); return; }
          send({ method: "initialized", params: {} });
          send({ id: 2, method: "account/rateLimits/read", params: {} });
        } else if (message?.id === 2) {
          if (message.error) { finish(null); return; }
          const usable = codexUsableFromRateLimits(message.result);
          finish(usable === null ? null : { usable, observedAt: now() });
          return;
        }
      }
    });
    send({
      id: 1,
      method: "initialize",
      params: { clientInfo: { name: "agent-runner", title: "agent-runner", version: clientVersion } },
    });
  });
}

/**
 * Default live usage probe for a node: Codex through its App Server;
 * other runtimes report no reading (their caps lift at the reset).
 */
export function createLiveUsageProbe(options = {}) {
  return (runtime) => (runtime === "codex" ? readCodexUsage(options) : null);
}

// ---------------------------------------------------------------------------
// Per-runtime login fingerprints (NOT-1541)
//
// A usage cap belongs to the login it was observed on. The fingerprint is
// a short hash of non-secret identity material only (account/org/user ids,
// plan names, a config-dir path, or a hash of a Meta key) — never a token,
// API key or any other secret field, so it is safe to store on a cap
// record, carry in a capability report (`capLogin` / `loginFingerprint`)
// and print in a log line (short form). `null` means no readable identity
// for that runtime; caps then keep today's login-agnostic behavior.

const LOGIN_FINGERPRINT_RE = /^[a-z][a-z0-9_-]*:[0-9a-f]{16}$/;

/** True for a fingerprint in the one shape this module mints. */
export function isLoginFingerprint(value) {
  return typeof value === "string" && LOGIN_FINGERPRINT_RE.test(value);
}

function hashLoginMaterial(material) {
  return createHash("sha256").update(material).digest("hex").slice(0, 16);
}

function loginMaterialValue(value) {
  if (typeof value === "string" && value.trim()) return value.trim();
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  return null;
}

function fingerprintFromParts(runtime, parts) {
  const seen = [];
  for (const part of parts) {
    const value = loginMaterialValue(part);
    if (value !== null && !seen.includes(value)) seen.push(value);
  }
  if (seen.length === 0) return null;
  return `${runtime}:${hashLoginMaterial(seen.join("|"))}`;
}

/** Short form for log lines (`codex:0123abc`), or `"none"` for null. */
export function shortLoginFingerprint(fingerprint) {
  if (typeof fingerprint !== "string" || fingerprint.length === 0) return "none";
  const colon = fingerprint.indexOf(":");
  if (colon < 0) return fingerprint.slice(0, 13);
  return `${fingerprint.slice(0, colon + 1)}${fingerprint.slice(colon + 1, colon + 8)}`;
}

const pickFields = (obj, fields) => fields.map((f) => (obj && typeof obj === "object" ? obj[f] : null));

function decodeJwtClaims(token) {
  try {
    const part = String(token).split(".")[1];
    if (!part) return null;
    const parsed = JSON.parse(Buffer.from(part, "base64url").toString("utf8"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

/**
 * Codex login fingerprint from parsed `~/.codex/auth.json`: the account
 * id plus plan type, wherever the CLI records them (top level, `tokens`,
 * `account`, or the id-token claims). Token strings are never read into
 * the fingerprint — only the two identity fields are hashed.
 */
export function codexLoginFingerprint(auth) {
  if (!auth || typeof auth !== "object") return null;
  const claims = decodeJwtClaims(auth.tokens?.id_token ?? auth.id_token);
  const claimAuth = claims?.["https://api.openai.com/auth"];
  // Account ids first, then plans, from every source — so the same
  // login hashes identically wherever this CLI version records them.
  const parts = [
    auth.account_id, auth.accountId,
    auth.tokens?.account_id, auth.tokens?.accountId,
    auth.account?.id, auth.account?.account_id, auth.account?.accountId,
    claims?.account_id, claims?.chatgpt_account_id,
    claimAuth?.account_id, claimAuth?.chatgpt_account_id,
    auth.plan_type, auth.planType,
    auth.tokens?.plan_type, auth.tokens?.planType,
    auth.account?.plan, auth.account?.plan_type, auth.account?.planType,
    auth.plan && typeof auth.plan === "object" ? auth.plan.type : auth.plan,
    claims?.plan_type, claims?.chatgpt_plan_type,
    claimAuth?.plan_type, claimAuth?.chatgpt_plan_type,
  ];
  return fingerprintFromParts("codex", parts);
}

/**
 * Claude login fingerprint: the node's `CLAUDE_CONFIG_DIR` (when set)
 * plus the account/org ids from `claude auth status --json`. Either
 * part alone identifies the login location; neither readable -> null.
 */
export function claudeLoginFingerprint(status, configDir = null) {
  const parts = [
    configDir,
    ...pickFields(status, [
      "account_id", "accountId", "org_id", "orgId", "organization_id", "organizationId",
      "user_id", "userId", "id", "email", "subscriptionType", "subscription_type", "plan", "planType",
    ]),
    ...pickFields(status?.account, ["id", "account_id", "accountId", "email"]),
    ...pickFields(status?.organization, ["id", "org_id", "orgId"]),
    ...pickFields(status?.user, ["id", "user_id", "userId", "email"]),
  ];
  return fingerprintFromParts("claude", parts);
}

/** Cursor login fingerprint from `cursor-agent status --format json`. */
export function cursorLoginFingerprint(status) {
  if (!status || typeof status !== "object") return null;
  const parts = [
    ...pickFields(status, [
      "user_id", "userId", "account_id", "accountId", "id", "email",
      "plan", "planType", "subscription", "subscriptionType",
    ]),
    ...pickFields(status.user, ["id", "user_id", "userId", "email"]),
    ...pickFields(status.account, ["id", "account_id", "accountId", "email", "plan", "planType"]),
  ];
  return fingerprintFromParts("cursor", parts);
}

/** Muse/Ember login fingerprint: a hash of the Meta API key itself. */
export function metaLoginFingerprint(key) {
  const value = typeof key === "string" ? key.trim() : null;
  if (!value) return null;
  return `muse:${hashLoginMaterial(value)}`;
}

const LOGIN_FINGERPRINT_TIMEOUT_MS = 5_000;

function parseJsonText(text) {
  if (text && typeof text === "object" && !Buffer.isBuffer(text)) return text;
  try {
    const parsed = JSON.parse(Buffer.isBuffer(text) ? text.toString("utf8") : String(text ?? ""));
    return parsed && typeof parsed === "object" ? parsed : null;
  } catch {
    return null;
  }
}

function readJsonFile(path, readFile) {
  try {
    return parseJsonText(readFile(path, "utf8"));
  } catch {
    return null;
  }
}

function execStatusJson(binary, args, { env, execFileSyncFn, timeoutMs }) {
  try {
    const out = execFileSyncFn(binary, args, {
      env, timeout: timeoutMs, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"], windowHide: true,
    });
    return parseJsonText(out);
  } catch {
    return null;
  }
}

/**
 * Read one runtime's current login fingerprint locally. Never throws and
 * never returns secret material: identity fields are hashed, status
 * output is parsed for ids/plan only and discarded otherwise. Returns
 * null when the runtime has no readable identity.
 */
export function readLoginFingerprint(runtime, {
  env = process.env,
  readFile = readFileSync,
  execFileSyncFn = execFileSync,
  timeoutMs = LOGIN_FINGERPRINT_TIMEOUT_MS,
} = {}) {
  try {
    if (runtime === "codex") {
      const codexHome = env?.CODEX_HOME?.trim()
        || join(env?.HOME || homedir(), ".codex");
      return codexLoginFingerprint(readJsonFile(join(codexHome, "auth.json"), readFile));
    }
    if (runtime === "claude") {
      const rawDir = env?.AGENT_RUNNER_CLAUDE_CONFIG_DIR?.trim();
      const configDir = rawDir && isAbsolute(rawDir) ? rawDir : null;
      const status = execStatusJson("claude", ["auth", "status", "--json"], {
        env: configDir ? { ...env, CLAUDE_CONFIG_DIR: configDir } : env, execFileSyncFn, timeoutMs,
      });
      return claudeLoginFingerprint(status, configDir);
    }
    if (runtime === "cursor") {
      const status = execStatusJson("cursor-agent", ["status", "--format", "json"], {
        env, execFileSyncFn, timeoutMs,
      });
      return cursorLoginFingerprint(status);
    }
    if (runtime === "muse") {
      const fromEnv = env?.META_API_KEY?.trim();
      if (fromEnv) return metaLoginFingerprint(fromEnv);
      const configHome = env?.XDG_CONFIG_HOME?.trim() || join(env?.HOME || homedir(), ".config");
      const parsed = readJsonFile(join(configHome, "muse", "auth.json"), readFile);
      return metaLoginFingerprint(parsed?.providers?.meta?.api_key);
    }
  } catch {
    return null;
  }
  return null;
}

/**
 * A `loginFor(runtime)` reader with an optional per-runtime cache
 * (`cacheMs`, default 0 = read fresh every call). The node service
 * caches briefly so heartbeat/claim polls do not exec a status command
 * on every pass, while a login switch is still picked up promptly.
 */
export function createLoginFingerprintReader({
  cacheMs = 0, now = Date.now, ...readOptions
} = {}) {
  const cache = new Map();
  return (runtime) => {
    const hit = cache.get(runtime);
    if (hit && cacheMs > 0 && now() - hit.at < cacheMs) return hit.value;
    let value = null;
    try { value = readLoginFingerprint(runtime, readOptions); } catch { value = null; }
    if (cacheMs > 0) cache.set(runtime, { at: now(), value });
    return value;
  };
}

/**
 * Per-node usage caps with live re-check. `apply(report)` overlays every
 * active cap on a capability report (state `unknown`, `cappedUntil`,
 * `capLogin`/`capNodeId` when known, `available: false`) and, for each,
 * starts a throttled background re-check; a cap the re-check clears is
 * gone from the next `apply`.
 *
 * A cap record is `{ resetAt, setAt, nodeId, login }`: the login
 * fingerprint (see above) and node it was observed on. Before a cap
 * blocks anything its stored login is compared with the current one
 * (`loginFor(runtime)`, or the report client's `loginFingerprint` in
 * `apply`); a different fingerprint drops the cap, logs the change and
 * runs one fresh live-usage probe where a probe exists. An unreadable
 * (`null`) fingerprint on either side keeps the old behavior.
 */
export function createUsageCapTracker({
  now = Date.now,
  probe = null,
  recheckIntervalMs = USAGE_CAP_RECHECK_INTERVAL_MS,
  log = () => {},
  nodeId = null,
  loginFor = null,
} = {}) {
  if (typeof now !== "function") throw new TypeError("now must be a function");
  if (probe !== null && typeof probe !== "function") throw new TypeError("probe must be a function");
  if (loginFor !== null && typeof loginFor !== "function") throw new TypeError("loginFor must be a function");
  const trackerNodeId = typeof nodeId === "string" && nodeId.length > 0 ? nodeId : null;
  // runtime -> { resetAt, setAt, nodeId, login, checkedAt, inflight }
  const caps = new Map();

  const safeLoginFor = (runtime) => {
    if (loginFor === null) return null;
    try {
      const value = loginFor(runtime);
      return typeof value === "string" && value.length > 0 ? value : null;
    } catch {
      return null;
    }
  };

  const fireFreshProbe = (runtime) => {
    if (probe === null) return;
    try {
      const reading = probe(runtime);
      if (reading && typeof reading.then === "function") reading.catch(() => {});
    } catch { /* a failed fresh probe never reinstates a cleared cap */ }
  };

  const clearForLoginChange = (runtime, cap, current) => {
    caps.delete(runtime);
    log(`usage cap on ${runtime} cleared: login changed (${shortLoginFingerprint(cap.login)} -> ${shortLoginFingerprint(current)})`);
    fireFreshProbe(runtime);
  };

  const active = (runtime, loginHint = undefined) => {
    const cap = caps.get(runtime);
    if (!cap) return null;
    if (cap.resetAt <= now()) { caps.delete(runtime); return null; }
    if (cap.login !== null && cap.login !== undefined) {
      // A live `loginFor` reading wins over the report client's
      // fingerprint hint (a cached discovery report can lag a login
      // switch); the hint covers trackers built without a reader.
      const fresh = safeLoginFor(runtime);
      const current = fresh !== null ? fresh : loginHint;
      if (current !== null && current !== undefined && current !== cap.login) {
        clearForLoginChange(runtime, cap, current);
        return null;
      }
    }
    return cap;
  };

  const recheck = async (runtime) => {
    const cap = active(runtime);
    if (!cap || probe === null) return false;
    if (cap.inflight) return cap.inflight;
    cap.checkedAt = now();
    cap.inflight = (async () => {
      let reading = null;
      try { reading = await probe(runtime); } catch { reading = null; }
      cap.inflight = null;
      if (caps.get(runtime) !== cap) return false; // replaced or dropped meanwhile
      const observedAt = Number.isFinite(reading?.observedAt) ? reading.observedAt : null;
      if (reading?.usable === true && observedAt !== null && observedAt > cap.setAt) {
        caps.delete(runtime);
        log(`usage cap on ${runtime} cleared: live usage shows it usable (was capped until ${new Date(cap.resetAt).toISOString()})`);
        return true;
      }
      return false;
    })();
    return cap.inflight;
  };

  return {
    /**
     * Record a usage-limit cap on `runtime` until `resetAt` (ms epoch).
     * `options` may be `{ login, nodeId, setAt }` (a bare login string is
     * accepted too); a missing login is read from `loginFor` now.
     */
    set(runtime, resetAt, options = {}) {
      if (typeof runtime !== "string" || runtime.length === 0 || !Number.isFinite(resetAt)) return;
      const opts = typeof options === "string" ? { login: options } : (options ?? {});
      const rawLogin = opts.login ?? opts.capLogin ?? undefined;
      const login = rawLogin === undefined
        ? safeLoginFor(runtime)
        : (typeof rawLogin === "string" && rawLogin.length > 0 ? rawLogin : null);
      const rawNodeId = opts.nodeId ?? trackerNodeId;
      const capNodeId = typeof rawNodeId === "string" && rawNodeId.length > 0 ? rawNodeId : null;
      caps.set(runtime, {
        resetAt,
        setAt: Number.isFinite(opts.setAt) ? opts.setAt : now(),
        nodeId: capNodeId,
        login,
        checkedAt: now(),
        inflight: null,
      });
    },
    /** The active cap record `{ resetAt, setAt, nodeId, login }`, or null. */
    cap(runtime) {
      const found = active(runtime);
      if (!found) return null;
      return { resetAt: found.resetAt, setAt: found.setAt, nodeId: found.nodeId, login: found.login };
    },
    /** Drop any cap on `runtime`; true when one was stored. */
    clear(runtime) {
      return caps.delete(runtime);
    },
    /** The active reset time for `runtime`, or null. */
    cappedUntil(runtime) {
      return active(runtime)?.resetAt ?? null;
    },
    /** Re-check one capped runtime against live usage now; true when cleared. */
    recheck,
    /** Overlay active caps on a capability report; schedules due re-checks. */
    apply(report) {
      if (!report || caps.size === 0) return report;
      const clients = {};
      for (const [runtime, client] of Object.entries(report.clients ?? {})) {
        const hintRaw = client?.loginFingerprint;
        const hint = typeof hintRaw === "string" && hintRaw.length > 0 ? hintRaw : undefined;
        const cap = active(runtime, hint);
        if (!cap) { clients[runtime] = client; continue; }
        if (probe !== null && !cap.inflight && now() - cap.checkedAt >= recheckIntervalMs) {
          void recheck(runtime);
        }
        clients[runtime] = {
          ...client,
          available: false,
          state: "unknown",
          reason: `unknown: capped until ${new Date(cap.resetAt).toISOString()}`,
          cappedUntil: cap.resetAt,
          ...(cap.login !== null && cap.login !== undefined ? { capLogin: cap.login } : {}),
          ...(cap.nodeId !== null && cap.nodeId !== undefined ? { capNodeId: cap.nodeId } : {}),
        };
      }
      return { ...report, clients };
    },
  };
}
