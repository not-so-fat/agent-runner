// Centralized runtime quota probes by provider account.
//
// One allowance per (clientId, accountId), however many machines share
// the account: live probes and per-node account observations are
// deduplicated into a single registry entry per account, so two nodes
// running the same provider login never each spend a full quota. The
// newest reading wins (ties merge conservatively: capped status, the
// smaller cap, the larger usage), usage is counted once (max, never the
// per-node sum), and a cap reported by any machine blocks new grants
// account-wide. A cap is sticky across machines: a later active reading
// from another node (or a probe) does not clear it — only the cap's own
// `resetAt` being reached, or the reporting source itself superseding it
// after that reset, renews capacity (unknown/failure readings bypass the
// stickiness and propagate as unknown — exhaustion-derived capping
// applies only to active readings, so an unknown reading with exhausted
// counters stays unknown). A cap only gates new grants — it
// never terminates work already running; recorded usage stands until a
// reset or a fresher reading replaces it.
//
// Freshness is 60s (`QUOTA_FRESH_AFTER_MS`, the same convention as the
// fleet/placement staleness windows): a reading is fresh while its age
// is < 60s and stale at exactly 60s. Stale readings and failed probes
// propagate as `unknown` (null remainder, fail-closed) — distinctly
// from a known capped zero. A reading may carry the provider's
// `resetAt`: at that instant a capped allowance becomes fresh capacity
// again (usage resets to 0) without needing a new probe.
//
// Credentials stay local. The injected `probe` runs wherever the login
// lives and receives only `{ clientId, accountId }`; the registry reads
// an allowlist of numeric/status fields from its result and from node
// observations, so login names, tokens and any other credential fields
// are dropped at ingestion and can never appear in an observation or in
// `diagnostics()`. Consumption is through the placement-shaped
// `accountProvider(clientId, accountId)` (see src/placement.js), which
// the durable dispatcher accepts directly or via its `quotaRegistry`
// option.
//
// This module is pure: no sockets, no timers, no I/O. Clock and probe
// are injected, so tests run on doubles and virtual time.

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);

/** Age at which a quota reading stops being fresh (60s). */
export const QUOTA_FRESH_AFTER_MS = 60_000;

const STATUS_RANK = { unknown: 1, active: 2, capped: 3 };

function normalizeStatus(raw) {
  if (typeof raw !== "string") return null;
  const status = raw.toLowerCase();
  if (["capped", "disabled", "suspended", "blocked", "denied", "revoked", "exhausted"].includes(status)) return "capped";
  if (["unknown", "unavailable", "outage"].includes(status)) return "unknown";
  if (["active", "ok", "enabled", "allowed"].includes(status)) return "active";
  return null;
}

function pickNumber(raw, fields) {
  for (const field of fields) {
    if (isFiniteNumber(raw?.[field])) return raw[field];
  }
  return null;
}

/**
 * Project an untrusted probe result / node observation onto the quota
 * allowlist. Anything outside these fields — login, credential, token,
 * prompt-shaped extras — is dropped here and never stored.
 */
function projectReading(raw, nowValue) {
  const capWeight = pickNumber(raw, [
    "capWeight", "maxWeight", "weightCap", "maxRunningWeight", "limitWeight", "capacityWeight",
  ]);
  const usedWeight = pickNumber(raw, ["usedWeight", "runningWeight", "currentWeight", "used"]);
  const resetAt = pickNumber(raw, ["resetAt", "resetsAt", "quotaResetAt", "windowResetAt", "resetTime"]);
  const probedAt = pickNumber(raw, ["probedAt", "observedAt", "ts"]);
  let status = normalizeStatus(raw?.status);
  if (status === null) {
    status = capWeight !== null || usedWeight !== null ? "active" : "unknown";
  }
  return {
    status,
    capWeight: capWeight !== null && capWeight >= 0 ? capWeight : null,
    usedWeight: usedWeight !== null && usedWeight >= 0 ? usedWeight : 0,
    resetAt: resetAt !== null && resetAt >= 0 ? resetAt : null,
    probedAt: probedAt !== null ? probedAt : nowValue,
  };
}

/** Stable registry key for one provider account. */
export function quotaAccountKey(clientId, accountId) {
  return JSON.stringify([clientId ?? null, accountId ?? null]);
}

const PROBE_SOURCE = "__probe__";

function emptyEntry(clientId, accountId) {
  return {
    clientId, accountId,
    status: "unknown", capWeight: null, usedWeight: 0,
    resetAt: null, probedAt: null,
    cappedSource: null,
    nodeIds: new Set(),
  };
}

function mergeReading(entry, reading, nodeId) {
  if (isNonEmptyString(nodeId)) entry.nodeIds.add(nodeId);
  const source = isNonEmptyString(nodeId) ? nodeId : PROBE_SOURCE;
  if (entry.probedAt !== null) {
    if (reading.probedAt < entry.probedAt) return entry; // older reading: newest wins
    if (reading.probedAt === entry.probedAt) {
      // Tie: one account read twice — merge conservatively, never sum.
      const wasCapped = entry.status === "capped";
      if (entry.capWeight === null) entry.capWeight = reading.capWeight;
      else if (reading.capWeight !== null) entry.capWeight = Math.min(entry.capWeight, reading.capWeight);
      entry.usedWeight = Math.max(entry.usedWeight, reading.usedWeight);
      if ((STATUS_RANK[reading.status] ?? 0) > (STATUS_RANK[entry.status] ?? 0)) entry.status = reading.status;
      if (entry.status === "capped" && !wasCapped) entry.cappedSource = source;
      if (entry.status !== "capped") entry.cappedSource = null;
      if (reading.resetAt !== null) {
        entry.resetAt = entry.resetAt === null ? reading.resetAt : Math.min(entry.resetAt, reading.resetAt);
      }
      return entry;
    }
  }
  if (entry.status === "capped" && entry.probedAt !== null && reading.status !== "unknown") {
    // A cap on either machine blocks both: a newer reading clears it only
    // once the cap's own reset has been reached, or when the reporting
    // source itself supersedes a reset-less cap. Until then the cap
    // stands (with the fresher reading merged conservatively), so node
    // B reporting active can never erase node A's cap. Unknown readings
    // (failed probes, outage reports) bypass this stickiness below and
    // propagate as unknown, distinctly from a known capped zero.
    const resetReached = entry.resetAt !== null && reading.probedAt >= entry.resetAt;
    const sameSourceClears = entry.resetAt === null
      && entry.cappedSource === source && reading.status !== "capped";
    if (!resetReached && !sameSourceClears) {
      if (reading.status === "capped") {
        if (reading.resetAt !== null) entry.resetAt = reading.resetAt;
        entry.cappedSource = source;
      }
      if (entry.capWeight === null) entry.capWeight = reading.capWeight;
      else if (reading.capWeight !== null) entry.capWeight = Math.min(entry.capWeight, reading.capWeight);
      entry.usedWeight = Math.max(entry.usedWeight, reading.usedWeight);
      entry.probedAt = reading.probedAt;
      return entry;
    }
  }
  entry.status = reading.status;
  entry.capWeight = reading.capWeight;
  entry.usedWeight = reading.usedWeight;
  entry.resetAt = reading.resetAt;
  entry.probedAt = reading.probedAt;
  entry.cappedSource = reading.status === "capped" ? source : null;
  return entry;
}

/**
 * The effective view of one entry at `at`: stale readings read
 * `unknown` with a null remainder (last-known numbers retained for
 * diagnostics); a capped allowance whose `resetAt` has been reached
 * reads active with usage reset to 0; a known cap fully consumed by
 * an active reading reads capped even when the supplier still says
 * active — an unknown reading is never reclassified by exhaustion.
 */
function effectiveView(entry, at, freshAfterMs) {
  if (!entry) {
    return {
      clientId: null, accountId: null, status: "unknown",
      capWeight: null, usedWeight: null, remainingWeight: null,
      resetAt: null, probedAt: null, fresh: false, nodeIds: [],
    };
  }
  const fresh = entry.probedAt !== null
    && (freshAfterMs === null || at - entry.probedAt < freshAfterMs);
  let { status } = entry;
  let usedWeight = entry.usedWeight;
  const { capWeight, resetAt, probedAt } = entry;
  if (fresh && status === "active" && capWeight !== null && usedWeight >= capWeight) status = "capped";
  if (fresh && status === "capped" && resetAt !== null && at >= resetAt) {
    status = "active";
    usedWeight = 0;
  }
  let remainingWeight = null;
  if (!fresh || status === "unknown") {
    status = "unknown";
  } else if (status === "capped") {
    remainingWeight = 0;
  } else if (capWeight !== null) {
    remainingWeight = Math.max(0, capWeight - usedWeight);
  }
  return {
    clientId: entry.clientId,
    accountId: entry.accountId,
    status,
    capWeight,
    usedWeight,
    remainingWeight,
    resetAt,
    probedAt,
    fresh,
    nodeIds: [...entry.nodeIds].sort(),
  };
}

function assertAccount(clientId, accountId) {
  if (!isNonEmptyString(clientId) && !isNonEmptyString(accountId)) {
    throw new TypeError("quota requires a client and/or account id");
  }
}

/**
 * Centralized per-account quota registry. `probe({ clientId, accountId })`
 * (async or sync) is the local live probe — it holds credentials in its
 * closure and returns a reading (`{ status, capWeight, usedWeight,
 * resetAt }`, aliases accepted). With no probe, `refresh` reports the
 * last observed reading (or unknown) and `observeNode` still works.
 */
export class AccountQuotaRegistry {
  #now;
  #probe;
  #freshAfterMs;
  #entries = new Map();
  #inflight = new Map();

  constructor({ probe, now = Date.now, freshAfterMs = QUOTA_FRESH_AFTER_MS } = {}) {
    if (typeof now !== "function") throw new TypeError("now must be a function");
    if (probe !== undefined && probe !== null && typeof probe !== "function") {
      throw new TypeError("probe must be a function");
    }
    if (freshAfterMs !== null && (!isFiniteNumber(freshAfterMs) || freshAfterMs <= 0)) {
      throw new TypeError("freshAfterMs must be a positive finite number or null");
    }
    this.#now = now;
    this.#probe = probe ?? null;
    this.#freshAfterMs = freshAfterMs;
  }

  #entry(clientId, accountId) {
    return this.#entries.get(quotaAccountKey(clientId, accountId)) ?? null;
  }

  #view(clientId, accountId) {
    const view = effectiveView(this.#entry(clientId, accountId), this.#now(), this.#freshAfterMs);
    return { ...view, clientId: clientId ?? null, accountId: accountId ?? null };
  }

  /**
   * Effective observation for one account: the single allowance both
   * machines and the dispatcher read. Never probed: `unknown`.
   */
  observation(clientId, accountId) {
    return this.#view(
      isNonEmptyString(clientId) ? clientId : null,
      isNonEmptyString(accountId) ? accountId : null,
    );
  }

  /**
   * Ingest one node's account observation — from the node itself or a
   * heartbeat-shaped snapshot carrying `accountQuota`/`quota` plus
   * `cliAccount`. Login/credential fields are dropped by projection.
   * Returns the account's effective observation after merging.
   */
  observeNode(nodeIdOrObservation, maybeObservation) {
    const raw = isObject(nodeIdOrObservation) && maybeObservation === undefined
      ? nodeIdOrObservation
      : maybeObservation;
    if (!isObject(raw)) throw new TypeError("node account observation must be an object");
    const nodeId = isNonEmptyString(nodeIdOrObservation) ? nodeIdOrObservation
      : (raw.nodeId ?? raw.id ?? null);
    const nested = isObject(raw.accountQuota) ? raw.accountQuota
      : isObject(raw.quota) ? raw.quota : {};
    const merged = { ...raw, ...nested };
    const clientId = isNonEmptyString(merged.clientId) ? merged.clientId : null;
    const accountId = isNonEmptyString(merged.accountId) ? merged.accountId
      : isNonEmptyString(merged.cliAccount) ? merged.cliAccount : null;
    assertAccount(clientId, accountId);
    const key = quotaAccountKey(clientId, accountId);
    const entry = this.#entries.get(key) ?? emptyEntry(clientId, accountId);
    mergeReading(entry, projectReading(merged, this.#now()), nodeId);
    this.#entries.set(key, entry);
    return this.#view(clientId, accountId);
  }

  /**
   * Refresh one account through the local probe, deduplicated: calls
   * while a probe is in flight share it, and calls inside the
   * freshness window reuse the cached reading. A failed probe stores
   * an `unknown` reading for the window and resolves (never throws),
   * so outages fail closed without probe hammering.
   */
  async refresh(clientId, accountId) {
    assertAccount(clientId, accountId);
    const key = quotaAccountKey(clientId, accountId);
    const inflight = this.#inflight.get(key);
    if (inflight) return inflight;
    const current = this.#view(clientId, accountId);
    if (current.fresh || this.#probe === null) return current;
    const run = (async () => {
      try {
        const result = await this.#probe(Object.freeze({ clientId, accountId }));
        const reading = projectReading(isObject(result) ? result : {}, this.#now());
        const entry = this.#entries.get(key) ?? emptyEntry(clientId, accountId);
        mergeReading(entry, reading, null);
        this.#entries.set(key, entry);
      } catch {
        const entry = this.#entries.get(key) ?? emptyEntry(clientId, accountId);
        mergeReading(entry, {
          status: "unknown", capWeight: null, usedWeight: 0, resetAt: null, probedAt: this.#now(),
        }, null);
        this.#entries.set(key, entry);
      }
      return this.#view(clientId, accountId);
    })();
    this.#inflight.set(key, run);
    try {
      return await run;
    } finally {
      this.#inflight.delete(key);
    }
  }

  /** Whether a new grant of `weight` fits the account right now. */
  canGrant(clientId, accountId, weight) {
    if (!isFiniteNumber(weight) || weight <= 0) {
      throw new TypeError("grant weight must be a positive finite number");
    }
    const view = this.observation(clientId, accountId);
    return view.fresh && view.status === "active"
      && (view.remainingWeight === null || view.remainingWeight >= weight);
  }

  /**
   * Placement-shaped synchronous account entry for the dispatcher:
   * fresh active → its cap and observed usage, capped → known zero,
   * stale/unknown/none → unknown (fail closed, distinctly from capped).
   * `usedWeight` and `probedAt` travel with the cap so placement spends
   * the observed remainder (cap − observed usage) exactly once: local
   * grants made at/after `probedAt` add on top of the observed usage,
   * while local work the reading already counted does not, so capacity
   * consumed outside the dispatcher's ledger counts against the one
   * shared allowance without being re-spent by every new grant.
   */
  accountProvider(clientId, accountId) {
    const view = this.observation(clientId, accountId);
    if (view.status === "active") return { status: "active", capWeight: view.capWeight, usedWeight: view.usedWeight, probedAt: view.probedAt };
    if (view.status === "capped") return { status: "capped", capWeight: 0, usedWeight: view.usedWeight, probedAt: view.probedAt };
    return { status: "unknown", capWeight: null };
  }

  /**
   * Operator diagnostics: one allowlist-projected entry per known
   * account with the machines reporting it. Carries no login or
   * credential data of any spelling.
   */
  diagnostics() {
    const at = this.#now();
    const accounts = [...this.#entries.values()]
      .map((entry) => effectiveView(entry, at, this.#freshAfterMs))
      .sort((a, b) => quotaAccountKey(a.clientId, a.accountId)
        .localeCompare(quotaAccountKey(b.clientId, b.accountId)));
    return { ts: at, accounts };
  }
}

export function createAccountQuotaRegistry(options) {
  return new AccountQuotaRegistry(options);
}
