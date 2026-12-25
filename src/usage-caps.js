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

import { spawn } from "node:child_process";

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

/**
 * Per-node usage caps with live re-check. `apply(report)` overlays every
 * active cap on a capability report (state `unknown`, `cappedUntil`,
 * `available: false`) and, for each, starts a throttled background
 * re-check; a cap the re-check clears is gone from the next `apply`.
 */
export function createUsageCapTracker({
  now = Date.now,
  probe = null,
  recheckIntervalMs = USAGE_CAP_RECHECK_INTERVAL_MS,
  log = () => {},
} = {}) {
  if (typeof now !== "function") throw new TypeError("now must be a function");
  if (probe !== null && typeof probe !== "function") throw new TypeError("probe must be a function");
  // runtime -> { resetAt, setAt, checkedAt, inflight }
  const caps = new Map();

  const active = (runtime) => {
    const cap = caps.get(runtime);
    if (!cap) return null;
    if (cap.resetAt <= now()) { caps.delete(runtime); return null; }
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
    /** Record a usage-limit cap on `runtime` until `resetAt` (ms epoch). */
    set(runtime, resetAt) {
      if (typeof runtime !== "string" || runtime.length === 0 || !Number.isFinite(resetAt)) return;
      caps.set(runtime, { resetAt, setAt: now(), checkedAt: now(), inflight: null });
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
        const cap = active(runtime);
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
        };
      }
      return { ...report, clients };
    },
  };
}
