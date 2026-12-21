// Weighted placement: capacity, account quota and Deck-grant admission.
//
// `capacity(client, account, weight, labels)` (also accepted as one query
// object, or derived from a job) answers, for one weighted piece of work,
// which enrolled nodes could take it right now. A node only fits when every
// known dimension fits: health (active, not draining/offline, heartbeat not
// stale), a signed-in CLI whose account matches the job account,
// capabilities, label affinity (explicit job labels always win; see the
// pool modes below), resume affinity, CPU,
// memory, a free slot, free weight, and the account's remaining quota.
// Leaders are preferred, and when Dealer work is waiting one eligible slot
// is held back from non-Dealer work — per node: only a waiting Dealer
// job that actually fits that node holds its last slot there. Account
// caps are manual inputs (a
// static map or a provider function) or live readings from the
// centralized quota registry (src/quota.js, whose synchronous
// `accountProvider` deduplicates probes per account with a 60s
// freshness window); a missing or
// unknown account/probe is reported as `unknown` — distinctly from a known
// zero (a capped account yields 0 across every node) and from `no_fit`.
//
// `reserve()` is the synchronous check-and-record step: evaluation and the
// reservation ledger update happen with no `await` between them, so two
// contending claims in one process cannot both take the same capacity.
// The durable dispatcher (`src/jobs.js`) reuses the same evaluation inside
// its serialized claim transaction and records the reservation only after
// the claim commits; capacity it decrements in-node is restored on every
// terminal commit, which also releases the placement reservation.
//
// Deck is reached only through grants. `DeckGrantManager` wraps an injected
// grant client (`check`/`renew`/`revoke`, async or sync) and:
//   - decides admission as allowed / denied / unknown: an explicit denial
//     fails closed, an outage (a thrown error) is `unknown`, degrades the
//     manager (`degraded: true`) and never throws into the caller, so work
//     stays queued and the process lives;
//   - renews a grant at half its TTL, but only while its lease is live;
//   - on terminal/lost, revokes with a durable pending-revoke retry queue
//     (an injected store; the dispatcher backs it with SQLite), so an
//     outage during revoke retries later instead of leaking the grant —
//     while the node's capacity is freed by the terminal commit itself.
//
// This module opens no sockets, starts no timers and calls no live
// service: the client, clock, account provider and revoke store are all
// injected, so tests run on doubles and virtual time.
//
// Placement pools (NOT-1311). The default pool is now the fleet: an
// unlabelled job carries no required labels, so every healthy eligible
// node fits it — local VPS nodes and, once a successful remote
// rehearsal has been attested (`remoteRehearsal: true` in the placement
// config, required before remote nodes join the default pool outside
// fixtures), tailnet Mac nodes too. Explicit labels are preserved in
// both pools: `host:vps` work fits only VPS-labelled nodes and
// `host:mac` work only Mac-labelled nodes. A tailnet Mac still fits
// explicitly remote-opted-in work (`constraints.remote` or
// `constraints.allowRemote`) with matching labels in either pool, and
// a Mac-labelled job without that flag fits no Mac
// (`remote_not_opted_in`); unlabelled fleet work to an unrehearsed Mac
// is `remote_rehearsal_required`. In fleet mode the last slots/weight
// of a VPS node are held for waiting explicitly `host:vps` work that
// actually fits that node (`vpsReserveSlots`, default 1, and
// `vpsReserveWeight`), so unlabelled work spills to other healthy
// nodes while pinned capacity stays available. The migration override
// `legacyOptIn: true` (or `pool: "legacy"`) restores the pre-fleet
// default: unlabelled work defaults to `host:vps` and Macs fit only
// explicitly opted-in work. Same-node resume affinity is honoured in
// both pools: a resume target needs no label/remote re-opt-in.

import { TAILNET_NODE_KIND } from "./protocol.js";

export const DEFAULT_PLACEMENT_LABELS = Object.freeze({ host: "vps" });
/** Default pool: unlabelled work fits every healthy eligible node. */
export const PLACEMENT_POOL_FLEET = "fleet";
/** Legacy pool: unlabelled work defaults to `host:vps` (opt-in setting). */
export const PLACEMENT_POOL_LEGACY = "legacy";
/** VPS slots held for waiting pinned `host:vps` work in fleet mode. */
export const DEFAULT_VPS_RESERVE_SLOTS = 1;
/** VPS weight held for waiting pinned `host:vps` work in fleet mode. */
export const DEFAULT_VPS_RESERVE_WEIGHT = 0;
export const GRANT_RENEW_FRACTION = 0.5;
/** Heartbeat silence after which a node snapshot is stale for placement. */
export const PLACEMENT_STALE_AFTER_MS = 60_000;
export const DEFAULT_DEALER_RESERVE_WEIGHT = 1;

const HARD_REASONS = new Set([
  "node_offline", "node_draining", "node_removed", "node_unavailable",
  "node_stale", "kind_unsupported", "label_mismatch", "capability_missing",
  "affinity_mismatch", "cli_not_signed_in", "cli_account_mismatch",
  "insufficient_cpu", "insufficient_memory", "insufficient_slots",
  "insufficient_weight", "load_too_high", "dealer_reserve", "leader_preferred",
  "remote_not_opted_in", "remote_rehearsal_required", "vps_reserve",
]);
const UNKNOWN_REASONS = new Set([
  "health_unknown", "cli_login_unknown", "cli_account_unknown",
  "cpu_unknown", "memory_unknown", "slot_unknown", "weight_unknown",
]);

export class PlacementError extends Error {
  constructor(message, evaluation) {
    super(message);
    this.name = "PlacementError";
    this.code = "placement_refused";
    this.evaluation = evaluation ?? null;
  }
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);

function resolveNowValue(now) {
  if (typeof now === "function") return now();
  if (isFiniteNumber(now)) return now;
  return undefined;
}

function clonePlain(value) {
  try {
    return structuredClone(value);
  } catch {
    return isObject(value) ? { ...value } : value;
  }
}

/**
 * Whether a job (or a placement query carrying one) explicitly opted
 * into remote tailnet placement: `remote: true` or `allowRemote: true`
 * on the job or its constraints. Labels alone do not opt in — a
 * `host:mac` job without the flag fits no remote node.
 */
export function isRemoteOptInJob(input) {
  if (!isObject(input)) return false;
  const job = isObject(input.job) ? input.job : input;
  if (input.remote === true || input.allowRemote === true) return true;
  const constraints = isObject(job?.constraints) ? job.constraints : {};
  return constraints.remote === true || constraints.allowRemote === true
    || job?.remote === true || job?.allowRemote === true;
}

/** Whether a job/query is Dealer work (explicit flags, or a dealer client). */
export function isDealerWork(input) {
  if (!isObject(input)) return false;
  const job = isObject(input.job) ? input.job : input;
  if (job.dealer === true || job.constraints?.dealer === true) return true;
  if (job.source === "dealer" || job.constraints?.source === "dealer") return true;
  if (input.dealer === true) return true;
  return typeof job.clientId === "string" && /(^|[-_:])dealer($|[-_:])/i.test(job.clientId);
}

/**
 * Resolve the placement pool for a query/config pair: `"fleet"` (the
 * default — unlabelled work fits every healthy eligible node) or
 * `"legacy"` (unlabelled work defaults to `host:vps`, Macs fit only
 * explicitly opted-in work). The migration override `legacyOptIn: true`
 * (or `fleetByDefault: false`) forces the legacy pool on either a query
 * or the config, restoring the pre-fleet VPS default.
 */
export function resolvePlacementPool(query, config) {
  const rawPool = query?.pool ?? query?.placementPool ?? config?.pool ?? config?.placementPool;
  let pool = rawPool === undefined || rawPool === null ? null : String(rawPool).toLowerCase();
  if (query?.legacyOptIn === true || config?.legacyOptIn === true) pool = PLACEMENT_POOL_LEGACY;
  if (query?.fleetByDefault === false || config?.fleetByDefault === false) pool = PLACEMENT_POOL_LEGACY;
  if (pool === null) return PLACEMENT_POOL_FLEET;
  if (pool !== PLACEMENT_POOL_FLEET && pool !== PLACEMENT_POOL_LEGACY) {
    throw new TypeError(`placement pool must be "${PLACEMENT_POOL_FLEET}" or "${PLACEMENT_POOL_LEGACY}", got ${JSON.stringify(rawPool)}`);
  }
  return pool;
}

/**
 * Whether a successful remote rehearsal has been attested in the
 * trusted placement configuration (`remoteRehearsal: true` in the
 * placement config, alias `remoteRehearsalPassed`). Required before
 * tailnet Mac nodes join the fleet default pool; explicit remote
 * opt-in work needs no rehearsal. The query/job boundary can never
 * attest a rehearsal: any `remoteRehearsal` flag carried by a query
 * or job is ignored, so only the operator-configured placement
 * service can enable remote nodes outside fixtures. The `query`
 * parameter is retained for call-site compatibility and is not read.
 */
export function remoteRehearsalPassed(query, config) {
  void query;
  return config?.remoteRehearsal === true || config?.remoteRehearsalPassed === true;
}

/** Whether the query carries an explicit `host` label (pinned work). */
export function hasExplicitHostLabel(query) {
  return isObject(query?.labels) && query.labels.host !== undefined;
}

/**
 * Effective required labels for a query: explicit job labels always
 * win. Unlabelled fleet work requires no labels — a configured
 * `defaultLabels` host entry is a host default and applies only in the
 * legacy pool (the intended legacy/explicit override semantics), so
 * `defaultLabels: { host: "vps" }` cannot silently disable the fleet
 * default; non-host configured defaults still apply in both pools.
 * Unlabelled legacy work defaults to
 * `config.defaultLabels ?? DEFAULT_PLACEMENT_LABELS`. An unlabelled
 * resume (affinity) pins placement to its recorded node, so no host
 * default is layered over it in either pool.
 */
export function effectiveLabelsFor(query, config, pool = resolvePlacementPool(query, config)) {
  const explicit = isObject(query?.labels) ? query.labels : {};
  let defaults = {};
  if (Object.keys(explicit).length === 0 && query?.affinityNodeId) {
    defaults = {};
  } else if (pool === PLACEMENT_POOL_LEGACY) {
    defaults = isObject(config?.defaultLabels) ? config.defaultLabels : DEFAULT_PLACEMENT_LABELS;
  } else if (isObject(config?.defaultLabels)) {
    for (const [key, value] of Object.entries(config.defaultLabels)) {
      if (key !== "host") defaults[key] = value;
    }
  }
  return { ...defaults, ...explicit };
}

function poolContextFor(query, config, pinnedEligibleNodeIds) {
  return {
    pool: resolvePlacementPool(query, config),
    remoteRehearsal: remoteRehearsalPassed(query, config),
    explicitHost: hasExplicitHostLabel(query),
    pinnedEligibleNodeIds: pinnedEligibleNodeIds ?? null,
  };
}

function idOf(value) {
  if (typeof value === "string") return value.length > 0 ? value : null;
  if (isObject(value) && isNonEmptyString(value.id)) return value.id;
  return null;
}

function validateLabels(labels, field) {
  if (!isObject(labels)) throw new TypeError(`${field} must be an object of string labels`);
  for (const [key, value] of Object.entries(labels)) {
    if (!isNonEmptyString(key) || typeof value !== "string") {
      throw new TypeError(`${field} values must be strings`);
    }
  }
  return labels;
}

/**
 * Normalize the flexible placement inputs into one query object. Accepts
 * positional `(client, account, weight, labels)` or a single object that
 * may carry a `job` to derive client/account/weight/labels/capabilities
 * from. Throws TypeError on malformed weight/labels/nodes.
 */
export function normalizePlacementQuery(...args) {
  let raw;
  if (typeof args[0] === "string" || (args[0] && typeof args[0] === "object" && !Array.isArray(args[0]) && args[0].id !== undefined && args[1] !== undefined && !isObject(args[0].job) && args[0].weight === undefined && args[0].clientId === undefined && args[0].nodeId === undefined && args[0].nodes === undefined)) {
    // capacity(client, account, weight, labels) — client/account may be
    // id strings or { id } objects; a 5th object arg carries extra options.
    raw = {
      clientId: idOf(args[0]),
      accountId: idOf(args[1]),
      weight: args[2],
      labels: args[3],
      ...(isObject(args[4]) ? args[4] : {}),
    };
    if (raw.labels && isObject(raw.labels) && Array.isArray(raw.labels.nodes)) {
      const opts = raw.labels;
      raw = { ...opts, clientId: raw.clientId, accountId: raw.accountId, weight: raw.weight, labels: opts.labels };
    }
  } else if (isObject(args[0])) {
    raw = { ...args[0], ...(isObject(args[1]) && !Array.isArray(args[1]) ? args[1] : {}) };
    if (Array.isArray(args[1])) raw.nodes = args[1];
  } else if (args.length === 0) {
    raw = {};
  } else {
    throw new TypeError("placement query must be a query object or (client, account, weight, labels)");
  }
  const job = isObject(raw.job) ? raw.job
    : (isNonEmptyString(raw.id) && (raw.clientId !== undefined || raw.accountId !== undefined || raw.prompt !== undefined) ? raw : null);
  const constraints = isObject(job?.constraints) ? job.constraints : {};
  const query = { ...raw };
  query.job = job;
  query.jobId = raw.jobId ?? job?.id ?? null;
  query.clientId = raw.clientId ?? idOf(raw.client) ?? job?.clientId ?? null;
  query.accountId = raw.accountId ?? idOf(raw.account) ?? job?.accountId ?? null;
  query.weight = raw.weight ?? job?.weight ?? 1;
  if (!isFiniteNumber(query.weight) || query.weight <= 0) {
    throw new TypeError("weight must be a positive finite number");
  }
  query.capabilities = raw.capabilities ?? constraints.capabilities ?? [];
  if (!Array.isArray(query.capabilities) || query.capabilities.some((c) => !isNonEmptyString(c))) {
    throw new TypeError("capabilities must be an array of non-empty strings");
  }
  query.labels = raw.labels ?? raw.requiredLabels ?? constraints.labels ?? job?.labels ?? {};
  validateLabels(query.labels, "labels");
  query.affinityNodeId = raw.affinityNodeId ?? raw.originalNodeId ?? raw.resumeNodeId
    ?? constraints.affinityNodeId ?? constraints.nodeId ?? null;
  if (query.affinityNodeId !== null && !isNonEmptyString(query.affinityNodeId)) {
    throw new TypeError("affinityNodeId must be a non-empty string when present");
  }
  query.nodeId = raw.nodeId ?? raw.claimNodeId ?? null;
  if (query.nodeId !== null && !isNonEmptyString(query.nodeId)) {
    throw new TypeError("nodeId must be a non-empty string when present");
  }
  if (raw.nodes !== undefined && !Array.isArray(raw.nodes)) {
    throw new TypeError("nodes must be an array when present");
  }
  if (raw.waitingDealerJobs !== undefined && !Array.isArray(raw.waitingDealerJobs)) {
    throw new TypeError("waitingDealerJobs must be an array when present");
  }
  query.waitingDealerJobs = raw.waitingDealerJobs;
  query.waitingDealer = raw.waitingDealer === true || raw.hasWaitingDealer === true
    || (isFiniteNumber(raw.waitingDealerCount) && raw.waitingDealerCount > 0)
    || (isFiniteNumber(raw.waitingDealerWeight) && raw.waitingDealerWeight > 0)
    || (Array.isArray(raw.waitingDealerJobs) && raw.waitingDealerJobs.length > 0);
  if (raw.waitingPinnedJobs !== undefined && !Array.isArray(raw.waitingPinnedJobs)) {
    throw new TypeError("waitingPinnedJobs must be an array when present");
  }
  query.waitingPinnedJobs = raw.waitingPinnedJobs;
  query.waitingPinned = raw.waitingPinned === true || raw.hasWaitingPinned === true
    || (isFiniteNumber(raw.waitingPinnedCount) && raw.waitingPinnedCount > 0)
    || (isFiniteNumber(raw.waitingPinnedWeight) && raw.waitingPinnedWeight > 0)
    || (Array.isArray(raw.waitingPinnedJobs) && raw.waitingPinnedJobs.length > 0);
  query.dealer = raw.dealer === true || isDealerWork(job ?? raw);
  query.remote = raw.remote === true || raw.allowRemote === true
    || constraints.remote === true || constraints.allowRemote === true
    || job?.remote === true || job?.allowRemote === true;
  return query;
}

// -- account quota -----------------------------------------------------------

function normalizeAccountEntry(entry) {
  if (entry === undefined || entry === null) return null;
  if (entry === true) return { status: "active", capWeight: null, usedWeight: null, observedAt: null, rawStatus: "active" };
  if (entry === false) return { status: "capped", capWeight: 0, usedWeight: null, observedAt: null, rawStatus: "disabled" };
  if (isFiniteNumber(entry)) {
    if (entry < 0) return { status: "unknown", capWeight: null, usedWeight: null, observedAt: null, rawStatus: "unknown" };
    // A zero manual cap is a capped account (known zero), not an active
    // account that happens to have no headroom left.
    return entry === 0
      ? { status: "capped", capWeight: 0, usedWeight: null, observedAt: null, rawStatus: "capped" }
      : { status: "active", capWeight: entry, usedWeight: null, observedAt: null, rawStatus: "active" };
  }
  if (!isObject(entry)) return { status: "unknown", capWeight: null, usedWeight: null, observedAt: null, rawStatus: "unknown" };
  const rawStatus = typeof entry.status === "string" ? entry.status.toLowerCase() : "active";
  const capWeight = entry.capWeight ?? entry.maxWeight ?? entry.weightCap
    ?? entry.maxRunningWeight ?? entry.limitWeight ?? entry.capacityWeight ?? null;
  // Observed consumption reported alongside the cap (e.g. by the quota
  // registry), with the instant it was observed: effective usage adds
  // only grants made at/after that instant on top of it (see
  // effectiveAccountUsage), so the observed remainder is spent once.
  const rawUsed = entry.usedWeight ?? entry.runningWeight ?? entry.currentWeight ?? entry.used ?? null;
  const usedWeight = isFiniteNumber(rawUsed) && rawUsed >= 0 ? rawUsed : null;
  const rawObservedAt = entry.probedAt ?? entry.observedAt ?? entry.ts ?? null;
  const observedAt = isFiniteNumber(rawObservedAt) && rawObservedAt >= 0 ? rawObservedAt : null;
  if (["capped", "disabled", "suspended", "blocked", "denied", "revoked"].includes(rawStatus)) {
    return { status: "capped", capWeight: 0, usedWeight, observedAt, rawStatus };
  }
  if (["unknown", "unavailable", "outage"].includes(rawStatus)) {
    return { status: "unknown", capWeight: null, usedWeight: null, observedAt, rawStatus };
  }
  if (rawStatus === "active" || rawStatus === "ok" || rawStatus === "enabled" || rawStatus === "allowed") {
    const cap = isFiniteNumber(capWeight) && capWeight >= 0 ? capWeight : null;
    return cap === 0
      ? { status: "capped", capWeight: 0, usedWeight, observedAt, rawStatus: "capped" }
      : { status: "active", capWeight: cap, usedWeight, observedAt, rawStatus };
  }
  return { status: "unknown", capWeight: null, usedWeight: null, observedAt, rawStatus };
}

function lookupInMap(mapLike, keys) {
  if (!mapLike) return undefined;
  const get = (key) => {
    if (mapLike instanceof Map) return mapLike.get(key);
    if (isObject(mapLike)) return mapLike[key];
    return undefined;
  };
  for (const key of keys) {
    if (key == null) continue;
    const value = get(key);
    if (value !== undefined) return value;
  }
  return undefined;
}

function accountKeys(clientId, accountId) {
  const keys = [];
  if (clientId && accountId) keys.push(`${clientId}:${accountId}`, `${accountId}:${clientId}`);
  if (accountId) keys.push(accountId);
  if (clientId) keys.push(clientId);
  return keys;
}

function resolveAccount(config, clientId, accountId) {
  // Manual caps win: an explicitly supplied cap is the input. A synchronous provider function
  // `(clientId, accountId) => entry` is consulted only when no manual
  // entry matches; a provider that throws reports unknown, not a silent 0.
  const manual = lookupInMap(config.manualCapsMap, accountKeys(clientId, accountId));
  if (manual !== undefined) {
    const normalized = normalizeAccountEntry(manual);
    if (normalized) return { ...normalized, source: "manual" };
  }
  const provider = config.accountProvider;
  if (typeof provider === "function" && (clientId || accountId)) {
    try {
      const provided = provider(clientId, accountId);
      const normalized = normalizeAccountEntry(provided);
      if (normalized) return { ...normalized, source: "provider" };
    } catch {
      return { status: "unknown", capWeight: null, usedWeight: null, observedAt: null, rawStatus: "unknown", source: "provider" };
    }
  }
  if (!clientId && !accountId) return { status: "unknown", capWeight: null, rawStatus: "unknown", source: "none" };
  return { status: "unknown", capWeight: null, rawStatus: "unknown", source: "none" };
}

function usageWeightOf(value) {
  if (isFiniteNumber(value)) return Math.max(0, value);
  if (isObject(value)) {
    const weight = value.weight ?? value.usedWeight ?? value.runningWeight ?? 0;
    return isFiniteNumber(weight) ? Math.max(0, weight) : 0;
  }
  return 0;
}

function lookupUsage(usage, clientId, accountId) {
  return usageWeightOf(lookupInMap(usage, accountKeys(clientId, accountId)));
}

function usageEntryWeight(entry) {
  const weight = entry.weight ?? entry.usedWeight ?? entry.runningWeight ?? entry.currentWeight ?? 0;
  return isFiniteNumber(weight) && weight >= 0 ? weight : null;
}

function usageEntryAt(entry) {
  const at = entry.startedAt ?? entry.claimedAt ?? entry.reservedAt ?? entry.acquiredAt ?? entry.at ?? entry.ts ?? null;
  return isFiniteNumber(at) && at >= 0 ? at : null;
}

/**
 * Local weight granted at/after `observedAt` for one account, from the
 * caller's `accountUsageEntries` (`{ clientId, accountId, weight,
 * startedAt }`, e.g. the dispatcher's running jobs) or, failing that,
 * the reservation overlay's entries. Returns null when no timed split
 * is available (no observation instant, no entries, or an untimed
 * matching entry), so the caller can fall back conservatively.
 */
function accountUsageAfterObserved(query, overlay, clientId, accountId, observedAt) {
  if (!isFiniteNumber(observedAt)) return null;
  const entries = Array.isArray(query?.accountUsageEntries) ? query.accountUsageEntries
    : Array.isArray(overlay?.accountUsageEntries) ? overlay.accountUsageEntries : null;
  if (!entries) return null;
  let total = 0;
  for (const entry of entries) {
    if (!isObject(entry)) continue;
    const entryClientId = isNonEmptyString(entry.clientId) ? entry.clientId : null;
    const entryAccountId = isNonEmptyString(entry.accountId) ? entry.accountId : null;
    if (entryClientId !== (clientId ?? null) || entryAccountId !== (accountId ?? null)) continue;
    const at = usageEntryAt(entry);
    const weight = usageEntryWeight(entry);
    if (at === null || weight === null) return null;
    if (at >= observedAt) total += weight;
  }
  return total;
}

/**
 * Effective account usage against one shared allowance. The observed
 * reading already counts local work granted before it was taken, so
 * only grants made at/after the observation add on top of it — a
 * plain max would re-spend the same observed remainder on every new
 * grant. Without a timed split, every local grant is assumed to post
 * date the reading (observed + local): conservative, never over the
 * allowance. The result never drops below local usage.
 */
function effectiveAccountUsage(localUsageWeight, grantedAfterObservedWeight, observedUsageWeight) {
  if (!isFiniteNumber(observedUsageWeight)) return localUsageWeight;
  if (isFiniteNumber(grantedAfterObservedWeight)) {
    return Math.max(localUsageWeight, observedUsageWeight + Math.max(0, grantedAfterObservedWeight));
  }
  return observedUsageWeight + localUsageWeight;
}

// -- per-node evaluation -----------------------------------------------------

function nodeIdOf(node) {
  return node?.nodeId ?? node?.id ?? null;
}

function isLeaderNode(node, labels) {
  return node?.leader === true || node?.isLeader === true || node?.role === "leader"
    || labels?.role === "leader" || labels?.leader === "true";
}

function requiredCpuMilliCores(query) {
  const c = isObject(query.job?.constraints) ? query.job.constraints : {};
  const value = query.cpuMilliCores ?? query.minCpuMilliCores ?? query.requiredCpuMilliCores
    ?? c.cpuMilliCores ?? c.minCpuMilliCores ?? c.requiredCpuMilliCores ?? null;
  return isFiniteNumber(value) && value > 0 ? value : null;
}

function requiredCpuCores(query) {
  const c = isObject(query.job?.constraints) ? query.job.constraints : {};
  const value = query.minFreeCpu ?? query.requiredCpu ?? query.cpuCores
    ?? c.minFreeCpu ?? c.requiredCpu ?? c.cpuCores ?? null;
  return isFiniteNumber(value) && value > 0 ? value : null;
}

function requiredRamMb(query) {
  const c = isObject(query.job?.constraints) ? query.job.constraints : {};
  const value = query.minRamMb ?? query.requiredRamMb
    ?? c.minRamMb ?? c.requiredRamMb ?? c.memoryMb ?? c.ramMb ?? null;
  return isFiniteNumber(value) && value > 0 ? value : null;
}

function evaluateNode(node, query, config, nowValue, reservedByNode, reservedSlotsByNode, dealerEligibleNodeIds, poolCtx) {
  const pool = poolCtx?.pool ?? PLACEMENT_POOL_FLEET;
  const rehearsal = poolCtx?.remoteRehearsal === true;
  const explicitHost = poolCtx?.explicitHost === true;
  const reasons = [];
  const unknownReasons = [];
  const hard = (reason) => { if (HARD_REASONS.has(reason)) reasons.push(reason); };
  const unknown = (reason) => { reasons.push(reason); unknownReasons.push(reason); };
  const nodeId = nodeIdOf(node);
  const labels = isObject(node?.labels) ? node.labels : {};
  const leader = isLeaderNode(node, labels);

  // Health. An explicit `available: false` is unavailable regardless of
  // any (possibly stale/migrated) active state string on the same row.
  if (node?.available === false) hard("node_unavailable");
  const rawState = typeof node?.state === "string" ? node.state.toLowerCase()
    : typeof node?.status === "string" ? node.status.toLowerCase()
    : node?.available === false ? "offline" : null;
  if (rawState === "draining") hard("node_draining");
  else if (rawState === "removed") hard("node_removed");
  else if (rawState !== null && !["active", "online", "ready", "healthy"].includes(rawState)) {
    if (rawState === "unknown") unknown("health_unknown");
    else hard("node_offline");
  }
  if (node?.draining === true && !reasons.includes("node_draining")) hard("node_draining");
  const staleAfterMs = config.staleAfterMs === null ? null : (config.staleAfterMs ?? PLACEMENT_STALE_AFTER_MS);
  const heartbeatAt = node?.heartbeatAt ?? node?.lastHeartbeatAt ?? node?.ts ?? null;
  if (staleAfterMs !== null && nowValue !== undefined) {
    if (!isFiniteNumber(heartbeatAt)) unknown("health_unknown");
    else if (nowValue - heartbeatAt >= staleAfterMs) hard("node_stale");
  }

  // Kind: local VPS nodes are placed by default. Remote tailnet Mac
  // nodes fit explicitly remote-opted-in work in either pool, a
  // same-node resume target, and — in the fleet pool only — unlabelled
  // work once a remote rehearsal has been attested; the label check
  // below then decides which labelled node matches.
  const kind = node?.kind ?? "local-vps";
  const affinityHere = Boolean(query.affinityNodeId) && nodeId === query.affinityNodeId;
  if (kind === TAILNET_NODE_KIND) {
    if (!affinityHere && !query.remote) {
      if (pool === PLACEMENT_POOL_FLEET && !explicitHost) {
        if (!rehearsal) hard("remote_rehearsal_required");
      } else hard("remote_not_opted_in");
    }
  } else if (kind !== "local-vps") hard("kind_unsupported");

  // Affinity, then labels and capabilities.
  if (query.affinityNodeId && nodeId !== query.affinityNodeId) hard("affinity_mismatch");
  for (const [key, value] of Object.entries(query.effectiveLabels)) {
    if (labels[key] !== value) { hard("label_mismatch"); break; }
  }
  const capabilities = new Set(Array.isArray(node?.capabilities) ? node.capabilities : []);
  if (!query.capabilities.every((cap) => capabilities.has(cap))) hard("capability_missing");

  // Signed-in CLI (node snapshot field; quota readings live in src/quota.js).
  const cliLogin = node?.cliLogin ?? null;
  if (cliLogin === null || cliLogin === undefined) unknown("cli_login_unknown");
  else if (cliLogin === "") hard("cli_not_signed_in");
  const cliAccount = node?.cliAccount ?? null;
  if (query.accountId) {
    if (cliAccount === null || cliAccount === undefined) unknown("cli_account_unknown");
    else if (cliAccount !== query.accountId) hard("cli_account_mismatch");
  }

  // CPU / memory / slots / load.
  const cpuMilli = node?.freeCpuMilliCores ?? node?.cpuMilliCores ?? null;
  const nodeCpuMilli = cpuMilli ?? (isFiniteNumber(node?.freeCpu) ? node.freeCpu * 1000 : null);
  const needMilli = requiredCpuMilliCores(query);
  const needCores = requiredCpuCores(query);
  if (needMilli !== null || needCores !== null) {
    if (nodeCpuMilli === null) unknown("cpu_unknown");
    else if (needMilli !== null && nodeCpuMilli < needMilli) hard("insufficient_cpu");
    else if (needCores !== null && nodeCpuMilli < needCores * 1000) hard("insufficient_cpu");
  }
  const nodeRamMb = node?.freeRamMb ?? node?.freeMemoryMb ?? null;
  const needRam = requiredRamMb(query);
  if (needRam !== null) {
    if (!isFiniteNumber(nodeRamMb)) unknown("memory_unknown");
    else if (nodeRamMb < needRam) hard("insufficient_memory");
  }
  const snapshotFreeSlots = node?.freeSlots ?? node?.slotsFree ?? null;
  // Recorded reservations hold a slot each (standalone Placement ledger;
  // the durable dispatcher instead decrements the stored column in its
  // claim transaction and passes no slot overlay).
  const reservedSlots = reservedSlotsByNode?.get(nodeId) ?? 0;
  const freeSlots = isFiniteNumber(snapshotFreeSlots)
    ? Math.max(0, snapshotFreeSlots - reservedSlots)
    : null;
  if (!isFiniteNumber(freeSlots)) unknown("slot_unknown");
  else if (freeSlots < 1) hard("insufficient_slots");
  const maxLoad = query.maxLoad ?? null;
  if (isFiniteNumber(maxLoad) && isFiniteNumber(node?.load) && node.load > maxLoad) hard("load_too_high");

  // Free weight, minus any reservations already recorded for this node.
  const snapshotAvailable = node?.capacity?.availableWeight ?? node?.availableWeight ?? node?.available_weight ?? null;
  const reserved = reservedByNode.get(nodeId) ?? 0;
  const availableWeight = isFiniteNumber(snapshotAvailable) ? Math.max(0, snapshotAvailable - reserved) : null;
  if (availableWeight === null) unknown("weight_unknown");
  else if (availableWeight < query.weight) hard("insufficient_weight");

  // Hold one eligible slot back for waiting Dealer work. When the caller
  // supplied the waiting Dealer jobs themselves, the hold is per node:
  // only a Dealer job that actually fits this node (account, affinity,
  // capabilities, health, slots/weight, ...) reserves its last slot. An
  // ineligible Dealer job blocks nothing. Without a job list, a bare
  // waitingDealer flag keeps the legacy global hold.
  const dealerWaitsForNode = dealerEligibleNodeIds
    ? dealerEligibleNodeIds.has(nodeId)
    : query.waitingDealer;
  if (config.reserveForDealer !== false && dealerWaitsForNode && !query.dealer) {
    const reserveWeight = config.dealerReserveWeight ?? DEFAULT_DEALER_RESERVE_WEIGHT;
    if (isFiniteNumber(freeSlots) && freeSlots < 2) hard("dealer_reserve");
    else if (availableWeight !== null && availableWeight - query.weight < reserveWeight) hard("dealer_reserve");
  }

  // Fleet pool: hold the configured pinned VPS capacity for waiting
  // explicitly `host:vps` work that actually fits this node (the same
  // per-node shape as the Dealer hold above). Explicitly pinned work
  // and a same-node resume are exempt: they are the beneficiaries, not
  // the spillover. Dealer work is NOT exempt: Dealer priority holds
  // its own reserve above, but an unlabelled Dealer job never consumes
  // capacity reserved for pinned `host:vps` work.
  if (pool === PLACEMENT_POOL_FLEET && kind === "local-vps"
    && !explicitHost && !affinityHere) {
    const pinnedHolds = poolCtx?.pinnedEligibleNodeIds
      ? poolCtx.pinnedEligibleNodeIds.has(nodeId)
      : query.waitingPinned === true;
    if (pinnedHolds) {
      const reserveSlots = config.vpsReserveSlots ?? DEFAULT_VPS_RESERVE_SLOTS;
      const reserveWeight = config.vpsReserveWeight ?? DEFAULT_VPS_RESERVE_WEIGHT;
      if (isFiniteNumber(freeSlots) && freeSlots <= reserveSlots) hard("vps_reserve");
      else if (availableWeight !== null && availableWeight - query.weight < reserveWeight) hard("vps_reserve");
    }
  }

  const eligible = reasons.length === 0;
  return {
    nodeId,
    leader,
    eligible,
    status: eligible ? "eligible" : (reasons.some((r) => HARD_REASONS.has(r)) ? "ineligible" : "unknown"),
    reasons: [...new Set(reasons)],
    unknownReasons: [...new Set(unknownReasons)],
    labels: { ...labels },
    capabilities: [...capabilities],
    kind,
    availableWeight,
    totalWeight: node?.capacity?.totalWeight ?? node?.totalWeight ?? null,
    freeCpu: node?.freeCpu ?? null,
    freeRamMb: isFiniteNumber(nodeRamMb) ? nodeRamMb : null,
    freeSlots: isFiniteNumber(freeSlots) ? freeSlots : null,
    load: node?.load ?? null,
    cliLogin: cliLogin ?? null,
    cliAccount: cliAccount ?? null,
  };
}

function normalizeGrantStatus(value) {
  if (value === undefined || value === null) return null;
  if (value === true) return "allowed";
  if (value === false) return "denied";
  const raw = typeof value === "string" ? value : value.status ?? value.decision ?? value.outcome;
  if (typeof raw !== "string") return null;
  const status = raw.toLowerCase();
  if (["allowed", "allow", "active", "ok"].includes(status)) return "allowed";
  if (["denied", "deny", "revoked", "expired", "blocked"].includes(status)) return "denied";
  if (["unknown", "outage", "unavailable"].includes(status)) return "unknown";
  return null;
}

// -- whole-query evaluation --------------------------------------------------

/**
 * Node ids for which at least one waiting Dealer job actually fits.
 * Returns null when no job list was supplied (legacy global flag), else a
 * Set — possibly empty, meaning no Dealer job may use any node right now
 * (unknown/capped account, or affinity/capability/health/slot/weight
 * mismatch everywhere), so no node holds its last slot for Dealer work.
 * Dealer eligibility is the same fit check a claim on that node runs,
 * minus the Dealer hold itself and the async grant check.
 */
function dealerEligibleNodeIdsFor(query, config, nowValue, overlay, rawNodes, reservedByNode, reservedSlotsByNode) {
  if (!Array.isArray(query.waitingDealerJobs)) return null;
  // A Dealer job that the pinned-VPS reserve keeps off a VPS node's
  // reserved slots does not actually fit that node, so it holds no
  // Dealer reserve there either — the pinned beneficiary is never
  // blocked by a Dealer hold on capacity reserved for it. Null (no
  // pinned job list supplied) keeps the legacy bare-flag fallback. The
  // pinned set is computed with no self-exclusion: relative to a
  // Dealer job every waiting pinned job counts, including the pinned
  // candidate whose own evaluation triggered this Dealer check.
  const pinnedEligibleNodeIds = resolvePlacementPool(query, config) === PLACEMENT_POOL_FLEET
    ? pinnedEligibleNodeIdsFor({ ...query, jobId: null }, config, nowValue, overlay, rawNodes, reservedByNode, reservedSlotsByNode)
    : null;
  const eligibleNodeIds = new Set();
  for (const entry of query.waitingDealerJobs) {
    let dealerQuery;
    try {
      dealerQuery = normalizePlacementQuery(
        isObject(entry) && isObject(entry.job) ? entry : { job: entry },
      );
    } catch {
      continue; // a malformed waiting job fits nowhere
    }
    if (!dealerQuery.dealer) continue;
    if (dealerQuery.jobId && query.jobId && dealerQuery.jobId === query.jobId) continue;
    // The Dealer job's own account must be known and have quota left;
    // an unknown/capped Dealer account reserves nothing on any node.
    const accountInfo = resolveAccount(config, dealerQuery.clientId, dealerQuery.accountId);
    if (accountInfo.status !== "active") continue;
    let usedWeight = lookupUsage(query.accountUsage, dealerQuery.clientId, dealerQuery.accountId);
    if (overlay?.accountUsageByKey) {
      usedWeight += lookupUsage(overlay.accountUsageByKey, dealerQuery.clientId, dealerQuery.accountId);
    } else if (overlay?.ledgerUsageWeight !== undefined
      && dealerQuery.clientId === query.clientId && dealerQuery.accountId === query.accountId) {
      usedWeight += overlay.ledgerUsageWeight;
    }
    usedWeight = effectiveAccountUsage(
      usedWeight,
      accountUsageAfterObserved(query, overlay, dealerQuery.clientId, dealerQuery.accountId, accountInfo.observedAt),
      accountInfo.usedWeight,
    );
    if (accountInfo.capWeight !== null && accountInfo.capWeight - usedWeight < dealerQuery.weight) continue;
    dealerQuery.waitingDealer = false;
    dealerQuery.waitingDealerJobs = undefined;
    dealerQuery.waitingPinned = false;
    dealerQuery.waitingPinnedJobs = undefined;
    dealerQuery.dealer = true;
    if (dealerQuery.now === undefined) dealerQuery.now = query.now ?? config.now;
    dealerQuery.effectiveLabels = effectiveLabelsFor(dealerQuery, config);
    for (const node of rawNodes) {
      if (evaluateNode(node, dealerQuery, config, nowValue, reservedByNode, reservedSlotsByNode, null, poolContextFor(dealerQuery, config, pinnedEligibleNodeIds)).eligible) {
        eligibleNodeIds.add(nodeIdOf(node));
      }
    }
  }
  return eligibleNodeIds;
}

/**
 * Node ids for which at least one waiting explicitly `host:vps` (pinned)
 * job actually fits — the fleet-pool analogue of the Dealer hold.
 * Returns null when no job list was supplied (the caller then falls
 * back to a bare `waitingPinned` flag), else a Set, possibly empty.
 * A pinned job whose account is unknown/capped fits nowhere and
 * therefore holds no VPS capacity, exactly like an ineligible Dealer
 * job holds no slot.
 */
function pinnedEligibleNodeIdsFor(query, config, nowValue, overlay, rawNodes, reservedByNode, reservedSlotsByNode) {
  if (!Array.isArray(query.waitingPinnedJobs)) return null;
  const eligibleNodeIds = new Set();
  for (const entry of query.waitingPinnedJobs) {
    let pinnedQuery;
    try {
      pinnedQuery = normalizePlacementQuery(
        isObject(entry) && isObject(entry.job) ? entry : { job: entry },
      );
    } catch {
      continue; // a malformed waiting job fits nowhere
    }
    if (pinnedQuery.labels?.host !== "vps") continue;
    if (pinnedQuery.jobId && query.jobId && pinnedQuery.jobId === query.jobId) continue;
    const accountInfo = resolveAccount(config, pinnedQuery.clientId, pinnedQuery.accountId);
    if (accountInfo.status !== "active") continue;
    let usedWeight = lookupUsage(query.accountUsage, pinnedQuery.clientId, pinnedQuery.accountId);
    if (overlay?.accountUsageByKey) {
      usedWeight += lookupUsage(overlay.accountUsageByKey, pinnedQuery.clientId, pinnedQuery.accountId);
    } else if (overlay?.ledgerUsageWeight !== undefined
      && pinnedQuery.clientId === query.clientId && pinnedQuery.accountId === query.accountId) {
      usedWeight += overlay.ledgerUsageWeight;
    }
    usedWeight = effectiveAccountUsage(
      usedWeight,
      accountUsageAfterObserved(query, overlay, pinnedQuery.clientId, pinnedQuery.accountId, accountInfo.observedAt),
      accountInfo.usedWeight,
    );
    if (accountInfo.capWeight !== null && accountInfo.capWeight - usedWeight < pinnedQuery.weight) continue;
    pinnedQuery.waitingDealer = false;
    pinnedQuery.waitingDealerJobs = undefined;
    pinnedQuery.waitingPinned = false;
    pinnedQuery.waitingPinnedJobs = undefined;
    if (pinnedQuery.now === undefined) pinnedQuery.now = query.now ?? config.now;
    pinnedQuery.effectiveLabels = effectiveLabelsFor(pinnedQuery, config);
    for (const node of rawNodes) {
      if (evaluateNode(node, pinnedQuery, config, nowValue, reservedByNode, reservedSlotsByNode, null, poolContextFor(pinnedQuery, config, null)).eligible) {
        eligibleNodeIds.add(nodeIdOf(node));
      }
    }
  }
  return eligibleNodeIds;
}

function buildEvaluation(query, config, overlay) {
  const nowValue = resolveNowValue(query.now) ?? resolveNowValue(config.now);
  const pool = resolvePlacementPool(query, config);
  if (config.defaultLabels !== undefined) validateLabels(config.defaultLabels, "defaultLabels");
  const effectiveLabels = effectiveLabelsFor(query, config, pool);
  validateLabels(effectiveLabels, "labels");
  query.effectiveLabels = effectiveLabels;

  const reservedByNode = overlay?.reservedByNode ?? new Map();
  const reservedSlotsByNode = overlay?.reservedSlotsByNode ?? new Map();
  const rawNodes = query.nodes ?? [];
  const dealerEligibleNodeIds = dealerEligibleNodeIdsFor(
    query, config, nowValue, overlay, rawNodes, reservedByNode, reservedSlotsByNode,
  );
  const pinnedEligibleNodeIds = pool === PLACEMENT_POOL_FLEET
    ? pinnedEligibleNodeIdsFor(query, config, nowValue, overlay, rawNodes, reservedByNode, reservedSlotsByNode)
    : null;
  const poolCtx = poolContextFor(query, config, pinnedEligibleNodeIds);
  const nodes = rawNodes.map((node) => evaluateNode(
    node, query, config, nowValue, reservedByNode, reservedSlotsByNode, dealerEligibleNodeIds, poolCtx,
  ));

  // Leader preference: a specific non-leader claim node yields to a fitting
  // leader; an unpinned placement simply ranks leaders first.
  let fitting = nodes.filter((n) => n.eligible);
  const anyLeaderFitting = fitting.some((n) => n.leader);
  if (config.preferLeaders !== false && query.nodeId && !query.affinityNodeId) {
    for (const node of nodes) {
      if (node.nodeId === query.nodeId && !node.leader && node.eligible && anyLeaderFitting) {
        node.eligible = false;
        node.status = "ineligible";
        node.reasons = [...new Set([...node.reasons, "leader_preferred"])];
      }
    }
    fitting = nodes.filter((n) => n.eligible);
  }
  const candidates = query.nodeId ? fitting.filter((n) => n.nodeId === query.nodeId) : fitting;
  const ranked = [...candidates].sort((a, b) => {
    if (a.leader !== b.leader) return a.leader ? -1 : 1;
    const byWeight = (b.availableWeight ?? -1) - (a.availableWeight ?? -1);
    if (byWeight !== 0) return byWeight;
    return String(a.nodeId).localeCompare(String(b.nodeId));
  });

  const accountInfo = resolveAccount(config, query.clientId, query.accountId);
  let usedWeight = lookupUsage(query.accountUsage, query.clientId, query.accountId);
  if (overlay?.ledgerUsageWeight !== undefined) usedWeight += overlay.ledgerUsageWeight;
  // Observed account consumption (quota registry) counts against the
  // one shared allowance exactly once: grants made at/after the reading
  // add on top of it, earlier local grants are already inside it (and
  // with no timed split, observed + local is the conservative sum).
  usedWeight = effectiveAccountUsage(
    usedWeight,
    accountUsageAfterObserved(query, overlay, query.clientId, query.accountId, accountInfo.observedAt),
    accountInfo.usedWeight,
  );
  let remainingWeight = null;
  if (accountInfo.status === "active") {
    remainingWeight = accountInfo.capWeight === null ? null : Math.max(0, accountInfo.capWeight - usedWeight);
  } else if (accountInfo.status === "capped") {
    remainingWeight = 0;
  }
  const account = {
    clientId: query.clientId,
    accountId: query.accountId,
    status: accountInfo.status,
    rawStatus: accountInfo.rawStatus,
    source: accountInfo.source,
    capWeight: accountInfo.capWeight,
    usedWeight,
    remainingWeight,
  };

  const grantStatus = normalizeGrantStatus(query.grantStatus ?? query.grantDecision ?? null);
  const accountFits = accountInfo.status === "active"
    && (remainingWeight === null || remainingWeight >= query.weight);
  // A capped/unknown account or a denied/unknown grant admits nothing on
  // any node: fittingNodeIds is the admissible set, so it stays empty
  // even though individual nodes may look free (the per-node reasons show
  // why, and the overall status carries capped/denied/unknown distinctly).
  const admissibleRanked = accountFits && grantStatus !== "denied" && grantStatus !== "unknown" ? ranked : [];
  const chosen = admissibleRanked[0] ?? null;
  const admissible = Boolean(chosen) && accountFits && grantStatus !== "denied" && grantStatus !== "unknown";

  let status;
  if (grantStatus === "denied") status = "denied";
  else if (accountInfo.status === "capped" || (accountInfo.status === "active" && remainingWeight !== null && remainingWeight < query.weight)) status = "capped";
  else if (accountInfo.status === "unknown" || grantStatus === "unknown") status = "unknown";
  else if (admissible) status = "ok";
  else if (nodes.some((n) => n.status === "unknown")) status = "unknown";
  else status = "no_fit";

  let availableWeight;
  if (status === "capped" || status === "denied") availableWeight = 0;
  else if (status === "unknown") availableWeight = null;
  else {
    const sum = admissibleRanked.reduce((sum, n) => sum + (n.availableWeight ?? 0), 0);
    availableWeight = remainingWeight === null ? sum : Math.min(sum, remainingWeight);
  }

  return {
    status,
    admissible,
    clientId: query.clientId,
    accountId: query.accountId,
    jobId: query.jobId,
    weight: query.weight,
    labels: effectiveLabels,
    capabilities: [...query.capabilities],
    dealer: query.dealer,
    remote: query.remote === true,
    pool,
    waitingDealer: query.waitingDealer,
    waitingPinned: query.waitingPinned === true,
    affinityNodeId: query.affinityNodeId,
    account,
    grantStatus: grantStatus ?? "allowed",
    availableWeight,
    eligibleWeight: status === "capped" || status === "denied" || status === "unknown"
      ? (status === "unknown" ? null : 0)
      : admissibleRanked.reduce((sum, n) => sum + (n.availableWeight ?? 0), 0),
    chosenNodeId: admissible ? chosen.nodeId : null,
    fittingNodeIds: admissibleRanked.map((n) => n.nodeId),
    nodes,
    unknownNodeIds: nodes.filter((n) => n.status === "unknown").map((n) => n.nodeId),
  };
}

/**
 * Pure capacity evaluation over a supplied node snapshot. Accepts the same
 * inputs as `Placement#capacity`, plus an optional config object
 * (`{ accounts|manualCaps, accountProvider, defaultLabels, now,
 * staleAfterMs, reserveForDealer, dealerReserveWeight, preferLeaders,
 * pool|legacyOptIn, remoteRehearsal, vpsReserveSlots, vpsReserveWeight }`).
 * Returns unknown distinctly: `status: "unknown"` with
 * `availableWeight: null`, never a silent zero.
 */
export function evaluatePlacement(...args) {
  let config = {};
  let queryArgs = args;
  const last = args[args.length - 1];
  if (args.length > 1 && isObject(last) && !Array.isArray(last) && (last.manualCaps || last.accounts || last.accountProvider || last.defaultLabels || last.now || last.staleAfterMs || last.pool || last.placementPool || last.legacyOptIn !== undefined || last.remoteRehearsal !== undefined || last.remoteRehearsalPassed !== undefined || last.vpsReserveSlots !== undefined || last.vpsReserveWeight !== undefined)) {
    config = last;
    queryArgs = args.slice(0, -1);
  }
  const query = normalizePlacementQuery(...queryArgs);
  return buildEvaluation(query, normalizeConfig(config), null);
}

/** Alias for evaluatePlacement, named for the capacity(client,...) call. */
export function evaluateCapacity(...args) {
  return evaluatePlacement(...args);
}

/** Alias for evaluatePlacement. */
export function capacityFor(...args) {
  return evaluatePlacement(...args);
}

function normalizeConfig(config = {}) {
  if (!isObject(config) && !(config instanceof Map)) throw new TypeError("placement config must be an object");
  const manual = new Map();
  const addAll = (source) => {
    if (!source) return;
    if (source instanceof Map) { for (const [k, v] of source) manual.set(k, v); }
    else if (isObject(source)) { for (const [k, v] of Object.entries(source)) manual.set(k, v); }
    else if (typeof source !== "function") throw new TypeError("account caps must be an object, Map, or provider function");
  };
  addAll(config.accounts);
  addAll(config.manualCaps);
  if (config.manualCapsMap instanceof Map) for (const [k, v] of config.manualCapsMap) manual.set(k, v);
  if (config.defaultLabels !== undefined) validateLabels(config.defaultLabels, "defaultLabels");
  resolvePlacementPool({}, config); // validate the pool spelling eagerly
  for (const [field, fallback] of [["vpsReserveSlots", DEFAULT_VPS_RESERVE_SLOTS], ["vpsReserveWeight", DEFAULT_VPS_RESERVE_WEIGHT]]) {
    const value = config[field] ?? fallback;
    if (!isFiniteNumber(value) || value < 0) throw new TypeError(`${field} must be a non-negative finite number`);
  }
  return {
    ...config,
    manualCapsMap: manual,
    accountProvider: typeof config.accountProvider === "function" ? config.accountProvider
      : typeof config.accounts === "function" ? config.accounts : undefined,
    now: config.now,
    defaultLabels: config.defaultLabels,
    staleAfterMs: config.staleAfterMs,
    reserveForDealer: config.reserveForDealer,
    dealerReserveWeight: config.dealerReserveWeight,
    preferLeaders: config.preferLeaders,
    pool: config.pool,
    placementPool: config.placementPool,
    legacyOptIn: config.legacyOptIn,
    fleetByDefault: config.fleetByDefault,
    remoteRehearsal: config.remoteRehearsal,
    remoteRehearsalPassed: config.remoteRehearsalPassed,
    vpsReserveSlots: config.vpsReserveSlots ?? DEFAULT_VPS_RESERVE_SLOTS,
    vpsReserveWeight: config.vpsReserveWeight ?? DEFAULT_VPS_RESERVE_WEIGHT,
  };
}

// -- stateful placement: node registry, quota ledger, atomic reservation -----

export class Placement {
  #config;
  #nodes = [];
  #reservations = new Map();
  #seq = 0;

  constructor(config = {}) {
    if (!isObject(config)) throw new TypeError("placement config must be an object");
    this.#config = normalizeConfig(config);
    this.grantManager = config.grantManager ?? null;
    const client = config.deckGrants ?? config.grantClient ?? config.deck ?? null;
    if (!this.grantManager && client) {
      this.grantManager = new DeckGrantManager({
        client,
        now: config.now,
        store: config.revokeStore ?? config.grantRevokeStore ?? null,
        grantTtlMs: config.grantTtlMs ?? null,
        retryBaseMs: config.grantRetryBaseMs,
        retryMaxMs: config.grantRetryMaxMs,
        renewFraction: config.grantRenewFraction,
      });
    }
    if (config.nodes !== undefined) this.setNodes(config.nodes);
  }

  get config() {
    return Object.freeze({ ...this.#config, manualCapsMap: new Map(this.#config.manualCapsMap) });
  }

  /** Replace the node snapshot `capacity(client, account, weight, labels)` reads. */
  setNodes(nodes) {
    if (!Array.isArray(nodes)) throw new TypeError("nodes must be an array");
    this.#nodes = nodes.map((node) => clonePlain(node));
    return this;
  }

  registerNode(node) {
    if (!isObject(node)) throw new TypeError("node must be an object");
    const id = nodeIdOf(node);
    this.#nodes = [...this.#nodes.filter((n) => nodeIdOf(n) !== id), clonePlain(node)];
    return this;
  }

  /** Set/replace one manual account cap (manual caps override quota-registry readings). */
  setAccountCap(clientId, accountId, entry) {
    if (clientId && typeof clientId === "object") {
      const c = clientId;
      this.#config.manualCapsMap.set(`${c.clientId}:${c.accountId}`, entry);
      return this;
    }
    const key = clientId && accountId ? `${clientId}:${accountId}` : (accountId ?? clientId);
    if (!isNonEmptyString(key)) throw new TypeError("setAccountCap requires a client and/or account id");
    this.#config.manualCapsMap.set(key, entry);
    return this;
  }

  /** Alias for setAccountCap. */
  setManualCap(...args) { return this.setAccountCap(...args); }

  /**
   * Set/replace the synchronous account provider (or clear it with
   * `null`). The durable dispatcher uses this to wire a quota registry
   * into a caller-supplied Placement instance, mirroring the config
   * shorthand applied to instances it creates itself.
   */
  setAccountProvider(provider) {
    if (provider !== null && provider !== undefined && typeof provider !== "function") {
      throw new TypeError("accountProvider must be a function or null");
    }
    this.#config.accountProvider = provider ?? undefined;
    return this;
  }

  #normalize(args) {
    const query = normalizePlacementQuery(...args);
    if (query.nodes === undefined) query.nodes = this.#nodes;
    if (query.now === undefined && this.#config.now !== undefined) query.now = this.#config.now;
    return query;
  }

  #overlayFor(query, useReservations) {
    if (!useReservations) return null;
    const reservedByNode = new Map();
    const reservedSlotsByNode = new Map();
    const accountUsageByKey = {};
    const accountUsageEntries = [];
    let ledgerUsageWeight = 0;
    for (const reservation of this.#reservations.values()) {
      if (query.jobId && reservation.jobId === query.jobId) continue;
      reservedByNode.set(reservation.nodeId, (reservedByNode.get(reservation.nodeId) ?? 0) + reservation.weight);
      // Each recorded reservation also holds one of the node's slots, so
      // a snapshot with one free slot admits exactly one reservation.
      reservedSlotsByNode.set(reservation.nodeId, (reservedSlotsByNode.get(reservation.nodeId) ?? 0) + 1);
      const usageKey = reservation.clientId && reservation.accountId
        ? `${reservation.clientId}:${reservation.accountId}` : (reservation.accountId ?? reservation.clientId);
      if (usageKey) accountUsageByKey[usageKey] = (accountUsageByKey[usageKey] ?? 0) + reservation.weight;
      accountUsageEntries.push({
        clientId: reservation.clientId ?? null,
        accountId: reservation.accountId ?? null,
        weight: reservation.weight,
        startedAt: reservation.reservedAt ?? null,
      });
      if (reservation.clientId === query.clientId && reservation.accountId === query.accountId) {
        ledgerUsageWeight += reservation.weight;
      }
    }
    return { reservedByNode, reservedSlotsByNode, accountUsageByKey, accountUsageEntries, ledgerUsageWeight };
  }

  /**
   * Evaluate capacity for `capacity(client, account, weight, labels)` or a
   * single query/job object. Uses the registered node snapshot unless the
   * query carries `nodes`. Recorded reservations count against both node
   * weight and account quota unless `useReservations: false` is passed
   * (the durable dispatcher passes false: its DB rows already reflect
   * claimed work, and it supplies `accountUsage` from running jobs).
   */
  evaluate(...args) {
    const query = this.#normalize(args);
    const useReservations = query.useReservations !== false;
    return buildEvaluation(query, this.#config, this.#overlayFor(query, useReservations));
  }

  capacity(...args) {
    return this.evaluate(...args);
  }

  /**
   * Atomically reserve fitting capacity for a job: evaluate and record with
   * no await between check and ledger update. `reserve(job, nodes)`,
   * `reserve({ job, nodes })` and `reserve(queryObject)` are accepted.
   * Throws PlacementError (carrying the evaluation) when nothing fits;
   * a repeat reserve for the same job returns the existing reservation.
   */
  reserve(...args) {
    return this.#reserveWithEvaluation(args).reservation;
  }

  #reserveWithEvaluation(args) {
    let normalizedArgs = args;
    if (args.length >= 2 && Array.isArray(args[1])) {
      normalizedArgs = [{ ...(isObject(args[0]) ? args[0] : { job: args[0] }), nodes: args[1], ...(isObject(args[2]) ? args[2] : {}) }];
      if (isObject(args[0]) && (args[0].id || args[0].clientId) && !args[0].job) normalizedArgs[0].job = args[0];
    }
    const query = this.#normalize(normalizedArgs);
    if (!isNonEmptyString(query.jobId)) {
      throw new TypeError("reserve requires a jobId (from the job or the query)");
    }
    const existing = this.#reservations.get(query.jobId);
    if (existing) {
      return { reservation: existing, evaluation: buildEvaluation(query, this.#config, this.#overlayFor(query, query.useReservations !== false)) };
    }
    const evaluation = buildEvaluation(query, this.#config, this.#overlayFor(query, query.useReservations !== false));
    if (!evaluation.admissible) {
      throw new PlacementError(
        `placement refused job ${query.jobId} (weight ${query.weight}): ${evaluation.status}`,
        evaluation,
      );
    }
    const reservation = this.recordReservation({
      jobId: query.jobId,
      nodeId: evaluation.chosenNodeId,
      clientId: query.clientId,
      accountId: query.accountId,
      weight: query.weight,
      labels: { ...evaluation.labels },
      reservedAt: resolveNowValue(query.now) ?? resolveNowValue(this.#config.now) ?? null,
    });
    return { reservation, evaluation };
  }

  /** Non-throwing reserve: `{ ok, reservation, evaluation }`. */
  tryReserve(...args) {
    try {
      const { reservation, evaluation } = this.#reserveWithEvaluation(args);
      return { ok: true, reservation, evaluation };
    } catch (error) {
      if (error instanceof PlacementError) return { ok: false, reservation: null, evaluation: error.evaluation, error };
      throw error;
    }
  }

  /**
   * Record an already-decided reservation (used by the durable dispatcher
   * after its claim transaction commits). Idempotent per jobId.
   */
  recordReservation(reservation) {
    if (!isObject(reservation)) throw new TypeError("reservation must be an object");
    if (!isNonEmptyString(reservation.jobId)) throw new TypeError("reservation.jobId must be a non-empty string");
    if (!isNonEmptyString(reservation.nodeId)) throw new TypeError("reservation.nodeId must be a non-empty string");
    if (!isFiniteNumber(reservation.weight) || reservation.weight <= 0) {
      throw new TypeError("reservation.weight must be a positive finite number");
    }
    const existing = this.#reservations.get(reservation.jobId);
    if (existing) return existing;
    this.#seq += 1;
    const rawReservedAt = reservation.reservedAt ?? reservation.acquiredAt ?? reservation.at
      ?? resolveNowValue(this.#config.now) ?? null;
    const stored = Object.freeze({
      jobId: reservation.jobId,
      nodeId: reservation.nodeId,
      clientId: reservation.clientId ?? null,
      accountId: reservation.accountId ?? null,
      weight: reservation.weight,
      labels: reservation.labels ? { ...reservation.labels } : {},
      reservedAt: isFiniteNumber(rawReservedAt) && rawReservedAt >= 0 ? rawReservedAt : null,
      seq: this.#seq,
    });
    this.#reservations.set(stored.jobId, stored);
    return stored;
  }

  /** Free a job's reservation (terminal/lost). Returns it, or null. */
  release(jobId) {
    const reservation = this.#reservations.get(jobId) ?? null;
    if (reservation) this.#reservations.delete(jobId);
    return reservation;
  }

  reservationFor(jobId) {
    return this.#reservations.get(jobId) ?? null;
  }

  reservations() {
    return [...this.#reservations.values()];
  }

  /** Account usage derived from the reservation ledger, keyed `client:account`. */
  accountUsage() {
    const usage = {};
    for (const reservation of this.#reservations.values()) {
      const key = reservation.clientId && reservation.accountId
        ? `${reservation.clientId}:${reservation.accountId}` : (reservation.accountId ?? reservation.clientId);
      if (key) usage[key] = (usage[key] ?? 0) + reservation.weight;
    }
    return usage;
  }

  snapshot() {
    return {
      nodes: this.#nodes.map((n) => clonePlain(n)),
      reservations: this.reservations(),
      accountUsage: this.accountUsage(),
      grantManager: this.grantManager ? this.grantManager.status() : null,
    };
  }
}

export function createPlacement(config) {
  return new Placement(config);
}

// -- Deck grants: admission, half-TTL renewal, durable revoke ----------------

/** Exponential retry backoff for grant revoke/renew attempts. */
export function computeGrantRetryBackoffMs(attempts, { baseMs = 1_000, maxMs = 30_000 } = {}) {
  if (!Number.isInteger(attempts) || attempts < 1) throw new TypeError("attempts must be a positive integer");
  if (!isFiniteNumber(baseMs) || baseMs <= 0) throw new TypeError("baseMs must be a positive finite number");
  if (!isFiniteNumber(maxMs) || maxMs < baseMs) throw new TypeError("maxMs must be a finite number >= baseMs");
  return Math.min(maxMs, baseMs * 2 ** (attempts - 1));
}

function pickClientMethod(client, names) {
  for (const name of names) {
    if (typeof client?.[name] === "function") return (arg, ctx) => client[name](arg, ctx);
  }
  return null;
}

function errorMessage(error) {
  return error instanceof Error ? error.message : String(error);
}

function isExplicitDenialError(error) {
  if (!error || typeof error !== "object") return false;
  if (error.denied === true) return true;
  const code = typeof error.code === "string" ? error.code.toLowerCase() : "";
  const status = typeof error.status === "string" ? error.status.toLowerCase() : "";
  return ["grant_denied", "denied", "grant_revoked", "revoked", "forbidden"].includes(code)
    || ["denied", "revoked"].includes(status);
}

function normalizeCheckResult(result) {
  if (result === undefined || result === null || result === true) return { status: "allowed", grant: null };
  if (result === false) return { status: "denied", grant: null };
  if (typeof result === "string") {
    const status = normalizeGrantStatus(result);
    return { status: status ?? "denied", grant: null };
  }
  if (isObject(result)) {
    const grant = isObject(result.grant) ? result.grant : null;
    if (typeof result.allowed === "boolean") return { status: result.allowed ? "allowed" : "denied", grant };
    const status = normalizeGrantStatus(result);
    if (status) return { status, grant };
    if (grant && isFiniteNumber(grant.expiresAt)) return { status: "allowed", grant };
    if (isFiniteNumber(result.expiresAt) && isNonEmptyString(result.id)) return { status: "allowed", grant: result };
    return { status: "allowed", grant };
  }
  return { status: "denied", grant: null };
}

/**
 * Deck grant lifecycle for placed work. The injected client is the only
 * Deck surface: `check(query)`, `renew(grant, { expiresAt })` and
 * `revoke(grant, { jobId, status })` (sync or async; `checkGrant` /
 * `renewGrant` / `revokeGrant` / `validateGrant` spellings are accepted).
 * Client throws are outages: admission reports `unknown`, renewal/revoke
 * schedule a backoff retry, `degraded` flips true — and nothing throws
 * into the caller, so an outage degrades grants without killing the
 * process or dropping queued/running work.
 *
 * `store` persists pending revokes across restarts:
 * `{ listPending(), putPending(record), deletePending(jobId) }` (sync or
 * async). With no store the retry queue is the in-memory map only.
 */
export class DeckGrantManager {
  #client;
  #now;
  #store;
  #renewFraction;
  #grantTtlMs;
  #retryBaseMs;
  #retryMaxMs;
  #entries = new Map();
  #pendingRevokes = new Map();

  constructor({ client, now = Date.now, store = null, renewFraction = GRANT_RENEW_FRACTION, grantTtlMs = null, retryBaseMs = 1_000, retryMaxMs = 30_000 } = {}) {
    if (!client || typeof client !== "object") throw new TypeError("DeckGrantManager requires a grant client object");
    if (!pickClientMethod(client, ["check", "checkGrant", "validateGrant", "validate", "admit"])
      && !pickClientMethod(client, ["renew", "renewGrant"])
      && !pickClientMethod(client, ["revoke", "revokeGrant"])) {
      throw new TypeError("grant client must provide check, renew and/or revoke");
    }
    if (typeof now !== "function") throw new TypeError("now must be a function");
    if (!isFiniteNumber(renewFraction) || renewFraction <= 0 || renewFraction >= 1) {
      throw new TypeError("renewFraction must be a finite number in (0, 1)");
    }
    if (grantTtlMs !== null && (!isFiniteNumber(grantTtlMs) || grantTtlMs <= 0)) {
      throw new TypeError("grantTtlMs must be a positive finite number when present");
    }
    if (!isFiniteNumber(retryBaseMs) || retryBaseMs <= 0) throw new TypeError("retryBaseMs must be a positive finite number");
    if (!isFiniteNumber(retryMaxMs) || retryMaxMs < retryBaseMs) throw new TypeError("retryMaxMs must be a finite number >= retryBaseMs");
    this.#client = client;
    this.#now = now;
    this.#store = store;
    this.#renewFraction = renewFraction;
    this.#grantTtlMs = grantTtlMs;
    this.#retryBaseMs = retryBaseMs;
    this.#retryMaxMs = retryMaxMs;
    this.degraded = false;
    this.lastError = null;
    this.#loadPending();
  }

  #loadPending() {
    if (!this.#store) return;
    try {
      const listed = this.#store.listPending?.() ?? this.#store.loadPending?.() ?? [];
      if (!Array.isArray(listed)) return;
      for (const record of listed) {
        if (!isObject(record) || !isNonEmptyString(record.jobId)) continue;
        const pending = {
          jobId: record.jobId,
          grantId: record.grantId ?? record.grant?.id ?? null,
          grant: record.grant ? clonePlain(record.grant) : null,
          terminalStatus: record.terminalStatus ?? record.status ?? null,
          attempts: Number.isInteger(record.attempts) ? record.attempts : 0,
          nextAttemptAt: isFiniteNumber(record.nextAttemptAt) ? record.nextAttemptAt : this.#now(),
          lastError: record.lastError ?? null,
          createdAt: record.createdAt ?? this.#now(),
          updatedAt: record.updatedAt ?? this.#now(),
        };
        this.#pendingRevokes.set(pending.jobId, pending);
        if (!this.#entries.has(pending.jobId)) {
          this.#entries.set(pending.jobId, {
            jobId: pending.jobId, grantId: pending.grantId, grant: pending.grant,
            issuedAt: null, expiresAt: null, nextRenewAt: null,
            leaseExpiresAt: null, terminal: true, revoked: false, renewAttempts: 0,
          });
        }
      }
      if (this.#pendingRevokes.size > 0) { this.degraded = true; this.lastError = "pending grant revokes await retry"; }
    } catch (error) {
      this.degraded = true;
      this.lastError = errorMessage(error);
    }
  }

  async #persistPending(pending) {
    if (!this.#store) return;
    try {
      await (this.#store.putPending?.(clonePlain(pending)) ?? this.#store.savePending?.(clonePlain(pending)));
    } catch (error) {
      // The in-memory queue still holds the retry; surface the store fault
      // as degradation rather than throwing into a terminal commit.
      this.degraded = true;
      this.lastError = errorMessage(error);
    }
  }

  async #erasePending(jobId) {
    if (!this.#store) return;
    try {
      await (this.#store.deletePending?.(jobId) ?? this.#store.removePending?.(jobId));
    } catch (error) {
      this.degraded = true;
      this.lastError = errorMessage(error);
    }
  }

  #nextRenewAt(issuedAt, expiresAt) {
    if (!isFiniteNumber(issuedAt) || !isFiniteNumber(expiresAt) || expiresAt <= issuedAt) return null;
    return issuedAt + Math.floor((expiresAt - issuedAt) * this.#renewFraction);
  }

  /**
   * Track a claimed job's grant + lease. `grant` may be a protocol grant
   * or `{ id }`; expiry falls back to `expiresAt`, then `grantTtlMs`,
   * then the lease expiry. A terminal entry is never resurrected.
   */
  register({ jobId, grant, grantId, leaseExpiresAt, acquiredAt, expiresAt } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const existing = this.#entries.get(jobId);
    if (existing?.terminal) return this.#entrySummary(existing);
    const grantClone = grant ? clonePlain(grant) : null;
    const issuedAt = grantClone?.issuedAt ?? acquiredAt ?? this.#now();
    let expiry = grantClone?.expiresAt ?? expiresAt ?? null;
    if (expiry === null && this.#grantTtlMs !== null && isFiniteNumber(issuedAt)) expiry = issuedAt + this.#grantTtlMs;
    if (expiry === null) expiry = leaseExpiresAt ?? null;
    const entry = {
      jobId,
      grantId: grantId ?? grantClone?.id ?? null,
      grant: grantClone,
      issuedAt: isFiniteNumber(issuedAt) ? issuedAt : null,
      expiresAt: isFiniteNumber(expiry) ? expiry : null,
      nextRenewAt: this.#nextRenewAt(issuedAt, expiry),
      leaseExpiresAt: isFiniteNumber(leaseExpiresAt) ? leaseExpiresAt : (existing?.leaseExpiresAt ?? null),
      terminal: false,
      revoked: false,
      renewAttempts: existing?.renewAttempts ?? 0,
    };
    this.#entries.set(jobId, entry);
    return this.#entrySummary(entry);
  }

  /** Extend the tracked lease (heartbeat renewal / resume). */
  updateLease(jobId, leaseExpiresAt) {
    const entry = this.#entries.get(jobId);
    if (!entry || entry.terminal || !isFiniteNumber(leaseExpiresAt)) return null;
    entry.leaseExpiresAt = leaseExpiresAt;
    return this.#entrySummary(entry);
  }

  /** Alias for updateLease. */
  noteLeaseRenewed(jobId, leaseExpiresAt) { return this.updateLease(jobId, leaseExpiresAt); }

  /** Alias for updateLease. */
  trackLease(jobId, leaseExpiresAt) { return this.updateLease(jobId, leaseExpiresAt); }

  #entrySummary(entry) {
    return {
      jobId: entry.jobId,
      grantId: entry.grantId,
      issuedAt: entry.issuedAt,
      expiresAt: entry.expiresAt,
      nextRenewAt: entry.nextRenewAt,
      leaseExpiresAt: entry.leaseExpiresAt,
      terminal: entry.terminal,
      revoked: entry.revoked,
    };
  }

  entryFor(jobId) {
    const entry = this.#entries.get(jobId);
    return entry ? this.#entrySummary(entry) : null;
  }

  pendingRevokes() {
    return [...this.#pendingRevokes.values()].map((p) => clonePlain(p))
      .sort((a, b) => a.createdAt - b.createdAt || String(a.jobId).localeCompare(String(b.jobId)));
  }

  status() {
    return {
      degraded: this.degraded,
      lastError: this.lastError,
      pendingRevokes: this.pendingRevokes(),
      entries: [...this.#entries.values()].map((e) => this.#entrySummary(e)),
    };
  }

  /**
   * Admission check through Deck grants. Jobs without a grant need no Deck
   * call. Returns `{ status: "allowed"|"denied"|"unknown", allowed,
   * degraded, grantId, grant? }` and never throws for a Deck outage:
   * explicit denial => `denied` (fail closed), a throw => `unknown`.
   */
  async check(query = {}) {
    const job = isObject(query.job) ? query.job : null;
    const grantId = query.grantId ?? job?.grantId ?? query.grant?.id ?? null;
    const checkFn = pickClientMethod(this.#client, ["check", "checkGrant", "validateGrant", "validate", "admit"]);
    if (!isNonEmptyString(grantId) && !query.grant) {
      return { status: "allowed", allowed: true, degraded: this.degraded, grantId: null, grant: null };
    }
    if (!checkFn) return { status: "allowed", allowed: true, degraded: this.degraded, grantId, grant: query.grant ?? null };
    try {
      const result = await checkFn({ jobId: query.jobId ?? job?.id ?? null, grantId, job, grant: query.grant ?? null }, { now: this.#now });
      const { status, grant } = normalizeCheckResult(result);
      if (status === "allowed") { this.degraded = false; this.lastError = null; }
      else if (status === "unknown") { this.degraded = true; this.lastError = "deck grant check reported unknown"; }
      return { status, allowed: status === "allowed", degraded: this.degraded, grantId, grant };
    } catch (error) {
      if (isExplicitDenialError(error)) {
        return { status: "denied", allowed: false, degraded: this.degraded, grantId, grant: null };
      }
      this.degraded = true;
      this.lastError = errorMessage(error);
      return { status: "unknown", allowed: false, degraded: true, grantId, grant: null };
    }
  }

  /** Alias for check. */
  async admit(query) { return this.check(query); }

  /**
   * Renew every grant due at half its TTL — only for a live lease (not
   * terminal, not revoked, lease unexpired at `now`). Outcomes are
   * returned, never thrown: an outage backs the entry off and degrades.
   */
  async renewDue() {
    const at = this.#now();
    const outcomes = [];
    const entries = [...this.#entries.values()].sort((a, b) => String(a.jobId).localeCompare(String(b.jobId)));
    for (const entry of entries) {
      if (entry.terminal || entry.revoked) { outcomes.push({ jobId: entry.jobId, status: "skipped", reason: "terminal" }); continue; }
      if (entry.nextRenewAt === null || at < entry.nextRenewAt) { outcomes.push({ jobId: entry.jobId, status: "skipped", reason: "not_due" }); continue; }
      if (entry.leaseExpiresAt !== null && at >= entry.leaseExpiresAt) {
        outcomes.push({ jobId: entry.jobId, status: "skipped", reason: "lease_expired" });
        continue;
      }
      if (entry.expiresAt !== null && at >= entry.expiresAt) {
        outcomes.push({ jobId: entry.jobId, status: "skipped", reason: "grant_expired" });
        continue;
      }
      const renewFn = pickClientMethod(this.#client, ["renew", "renewGrant"]);
      if (!renewFn) { outcomes.push({ jobId: entry.jobId, status: "skipped", reason: "no_renew_method" }); continue; }
      const ttl = entry.issuedAt !== null && entry.expiresAt !== null ? entry.expiresAt - entry.issuedAt : this.#grantTtlMs;
      const newExpiresAt = ttl !== null && ttl !== undefined ? at + ttl : null;
      try {
        const result = await renewFn(clonePlain(entry.grant ?? { id: entry.grantId }), { expiresAt: newExpiresAt, now: this.#now });
        if (result === false) throw Object.assign(new Error("grant renewal denied"), { denied: true });
        const renewedGrant = isObject(result?.grant) ? result.grant : (isObject(result) && (result.expiresAt || result.id) ? result : null);
        const expires = renewedGrant?.expiresAt ?? result?.expiresAt ?? newExpiresAt ?? entry.expiresAt;
        if (!isFiniteNumber(expires) || expires <= at) throw new Error("grant renewal returned no future expiry");
        entry.issuedAt = at;
        entry.expiresAt = expires;
        entry.nextRenewAt = this.#nextRenewAt(at, expires);
        entry.renewAttempts = 0;
        if (renewedGrant) entry.grant = clonePlain(renewedGrant);
        this.degraded = false;
        this.lastError = null;
        outcomes.push({ jobId: entry.jobId, status: "renewed", expiresAt: expires, nextRenewAt: entry.nextRenewAt });
      } catch (error) {
        entry.renewAttempts += 1;
        entry.nextRenewAt = at + computeGrantRetryBackoffMs(entry.renewAttempts, { baseMs: this.#retryBaseMs, maxMs: this.#retryMaxMs });
        if (!isExplicitDenialError(error)) { this.degraded = true; this.lastError = errorMessage(error); }
        outcomes.push({
          jobId: entry.jobId,
          status: isExplicitDenialError(error) ? "denied" : "pending",
          attempts: entry.renewAttempts,
          nextRenewAt: entry.nextRenewAt,
          error: errorMessage(error),
        });
      }
    }
    return outcomes;
  }

  async #attemptRevoke(pending) {
    const revokeFn = pickClientMethod(this.#client, ["revoke", "revokeGrant"]);
    pending.attempts += 1;
    pending.updatedAt = this.#now();
    if (!revokeFn) {
      pending.lastError = "grant client provides no revoke";
      pending.nextAttemptAt = this.#now() + computeGrantRetryBackoffMs(pending.attempts, { baseMs: this.#retryBaseMs, maxMs: this.#retryMaxMs });
      await this.#persistPending(pending);
      this.degraded = true;
      this.lastError = pending.lastError;
      return { jobId: pending.jobId, status: "pending", attempts: pending.attempts, nextAttemptAt: pending.nextAttemptAt, error: pending.lastError };
    }
    try {
      const result = await revokeFn(clonePlain(pending.grant ?? { id: pending.grantId }), { jobId: pending.jobId, status: pending.terminalStatus, now: this.#now });
      if (result === false) throw new Error("grant revoke refused");
      this.#pendingRevokes.delete(pending.jobId);
      await this.#erasePending(pending.jobId);
      const entry = this.#entries.get(pending.jobId);
      if (entry) { entry.revoked = true; entry.terminal = true; }
      if (this.#pendingRevokes.size === 0) { this.degraded = false; this.lastError = null; }
      return { jobId: pending.jobId, status: "revoked", attempts: pending.attempts };
    } catch (error) {
      pending.lastError = errorMessage(error);
      pending.nextAttemptAt = this.#now() + computeGrantRetryBackoffMs(pending.attempts, { baseMs: this.#retryBaseMs, maxMs: this.#retryMaxMs });
      this.#pendingRevokes.set(pending.jobId, pending);
      await this.#persistPending(pending);
      this.degraded = true;
      this.lastError = pending.lastError;
      return { jobId: pending.jobId, status: "pending", attempts: pending.attempts, nextAttemptAt: pending.nextAttemptAt, error: pending.lastError };
    }
  }

  /**
   * Terminal/lost hook: mark the entry terminal (renewal stops), enqueue a
   * durable pending revoke and attempt it now. An outage leaves the job
   * terminal and its capacity freed by the caller's commit; the revoke
   * retries with backoff via `retryRevokes()`. Never throws for an outage.
   */
  async revokeForJob(jobId, { status = null, grant, grantId } = {}) {
    if (!isNonEmptyString(jobId)) throw new TypeError("jobId must be a non-empty string");
    const entry = this.#entries.get(jobId);
    const resolvedGrantId = grantId ?? grant?.id ?? entry?.grantId ?? null;
    if (entry?.revoked && !this.#pendingRevokes.has(jobId)) {
      return { jobId, status: "revoked", attempts: 0, deduplicated: true };
    }
    if (!entry && !resolvedGrantId && !grant) {
      return { jobId, status: "unknown_job", attempts: 0 };
    }
    const at = this.#now();
    if (entry) { entry.terminal = true; }
    else {
      this.#entries.set(jobId, {
        jobId, grantId: resolvedGrantId, grant: grant ? clonePlain(grant) : null,
        issuedAt: null, expiresAt: null, nextRenewAt: null, leaseExpiresAt: null,
        terminal: true, revoked: false, renewAttempts: 0,
      });
    }
    const existingPending = this.#pendingRevokes.get(jobId);
    const pending = existingPending ?? {
      jobId,
      grantId: resolvedGrantId,
      grant: grant ? clonePlain(grant) : (entry?.grant ? clonePlain(entry.grant) : null),
      terminalStatus: status,
      attempts: 0,
      nextAttemptAt: at,
      lastError: null,
      createdAt: at,
      updatedAt: at,
    };
    if (status !== null) pending.terminalStatus = status;
    this.#pendingRevokes.set(jobId, pending);
    await this.#persistPending(pending);
    return this.#attemptRevoke(pending);
  }

  /** Alias for revokeForJob (the terminal hook name). */
  async onTerminal(jobId, options) { return this.revokeForJob(jobId, options); }

  /** Attempt every due pending revoke once, oldest first. */
  async retryRevokes({ force = false } = {}) {
    const at = this.#now();
    const due = this.pendingRevokes()
      .filter((p) => force || p.nextAttemptAt <= at)
      .sort((a, b) => a.createdAt - b.createdAt || String(a.jobId).localeCompare(String(b.jobId)));
    const outcomes = [];
    for (const summary of due) {
      const pending = this.#pendingRevokes.get(summary.jobId);
      if (!pending) continue;
      // eslint-disable-next-line no-await-in-loop
      outcomes.push(await this.#attemptRevoke(pending));
    }
    return outcomes;
  }
}

export function createDeckGrantManager(options) {
  return new DeckGrantManager(options);
}

export default Placement;




