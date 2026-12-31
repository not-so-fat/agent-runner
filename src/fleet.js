// Fleet snapshots and deduplicated health events.
//
// `buildFleetSnapshot` projects enrolled nodes, running/queued jobs and
// per-account quota into one operator-readable snapshot. The projection is
// deliberately narrow: job prompts, wake targets, grant references,
// fencing tokens and node credentials are never copied into it — only ids,
// statuses, reasons and counts cross this boundary, so a
// snapshot can be shown for a whole fleet without leaking another owner's
// prompt or any service secret. Accounts are keyed by (client, account)
// and counted once globally: the same account projected per node, or the
// same job projected twice, never double-counts usage.
//
// Health transitions are published from a deduplicated incident log.
// `FleetHealthLog` (and the durable dispatcher log built on the same
// condition helper) emits one event per incident for a lost node, an
// expired CLI login, a newly capped account and a node failing its
// node-profile check (`node_nonconforming`): repeating the observation
// while the condition holds — a repeated expiry sweep, a repeated failed
// heartbeat, another snapshot read — emits nothing further. Recovery
// (a heartbeat, a fresh login, quota freed or a cap raised) rearms the
// incident, so the next occurrence publishes a new event. Events carry a
// global sequence and an opaque cursor; reading from a cursor after a
// reconnect replays exactly the transitions after it, losing none.
//
// This module is pure: no sockets, no timers, no I/O. Clocks and id
// generators are injected, so tests run on doubles and virtual time.

import { CONTRACT_VERSION, CONTRACT_MAJOR, isSupportedContractVersion } from "./protocol.js";
<<<<<<< HEAD
import { sanitizeRuntimeCapabilities } from "./adapters.js";
import { sanitizeNodeProfileReport } from "./node-profile.js";
=======
import {
  NODE_CAPABILITY_NAMES,
  NODE_PROBE_FAILURE_REASONS,
  TOOL_VERSION_NAMES,
  sanitizeRuntimeCapabilities,
} from "./adapters.js";
>>>>>>> origin/main
import { nodeCompatibility } from "./eligibility.js";
import {
  HEADROOM_CONTRACT,
  HEADROOM_UNITS,
  evaluateHeadroom,
} from "./headroom.js";

/** Silence after which a node snapshot counts as lost for fleet health. */
export const FLEET_STALE_AFTER_MS = 60_000;

export const FLEET_HEALTH_TYPES = Object.freeze(["node_lost", "login_expired", "account_capped", "node_nonconforming"]);
export const FLEET_NODE_HEALTH = Object.freeze(["healthy", "drained", "offline", "removed"]);

const KNOWN_HEALTH_TYPES = new Set(FLEET_HEALTH_TYPES);
const KNOWN_NODE_HEALTH = new Set(FLEET_NODE_HEALTH);

// Secret/prompt-bearing key aliases, matched on a normalized form (lowercase,
// punctuation stripped) so `wake_target`, `WakeTarget`, `ownerPrompt` and
// `grantReference` are caught alike. This denylist is defense in depth for
// the extensible maps (node labels, queue-reason counts) that have no fixed
// key set; every projected object itself is allowlist-validated below, so an
// unrecognized field of any name is rejected there regardless of spelling.
const FORBIDDEN_NORMALIZED = new Set([
  "prompt", "waketarget", "reference", "authreference", "grantreference",
  "token", "secret", "password", "credential", "credentials",
  "credentialhash", "fencingtoken", "authorization", "apikey",
]);
const FORBIDDEN_STEMS = [
  "prompt", "secret", "password", "credential", "apikey", "authorization",
  "token", "waketarget", "grantreference", "authreference", "fencingtoken",
];

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);

function isForbiddenKey(key) {
  const normalized = String(key).toLowerCase().replace(/[^a-z0-9]/g, "");
  return FORBIDDEN_NORMALIZED.has(normalized)
    || FORBIDDEN_STEMS.some((stem) => normalized.includes(stem));
}

function collectForbiddenKeys(value, path, errors) {
  if (Array.isArray(value)) {
    value.forEach((child, i) => collectForbiddenKeys(child, `${path}[${i}]`, errors));
  } else if (isObject(value)) {
    for (const [key, child] of Object.entries(value)) {
      if (isForbiddenKey(key)) errors.push(`${path}.${key} must not appear in a fleet snapshot`);
      collectForbiddenKeys(child, `${path}.${key}`, errors);
    }
  }
}

function nodeIdOf(node) {
  return node?.nodeId ?? node?.id ?? null;
}

function lastSeenOf(node) {
  const ts = node?.heartbeatAt ?? node?.lastHeartbeatAt ?? node?.ts ?? node?.enrolledAt ?? null;
  return isFiniteNumber(ts) ? ts : null;
}

/**
 * Classify one node record. Priority: removed, then draining (a drain is
 * deliberate, not a loss), then offline/stale, else healthy. `stale` is
 * reported separately so a drained node can also be shown stale.
 */
export function fleetNodeHealth(node, { now = Date.now, staleAfterMs = FLEET_STALE_AFTER_MS } = {}) {
  const at = typeof now === "function" ? now() : now;
  const lastSeen = lastSeenOf(node);
  const stale = isFiniteNumber(at) && lastSeen !== null && staleAfterMs !== null && at - lastSeen >= staleAfterMs;
  const rawState = typeof node?.state === "string" ? node.state.toLowerCase()
    : typeof node?.status === "string" ? node.status.toLowerCase()
    : null;
  const draining = node?.draining === true || rawState === "draining";
  let health;
  if (rawState === "removed") health = "removed";
  else if (draining) health = "drained";
  else if (rawState === "offline" || node?.available === false || stale) health = "offline";
  else health = "healthy";
  const state = rawState ?? (node?.available === false ? "offline" : "active");
  return { health, state, draining, stale };
}

function projectHeadroom(node, at, runningJobIds, headroomLimits, headroomFreshAfterMs) {
  const raw = node?.headroom ?? null;
  const verdict = evaluateHeadroom(raw, {
    now: at,
    limits: headroomLimits,
    ...(headroomFreshAfterMs !== undefined ? { freshAfterMs: headroomFreshAfterMs } : {}),
  });
  const sample = verdict.sample;
  return {
    contract: HEADROOM_CONTRACT,
    status: sample ? (verdict.fresh ? "fresh" : "stale") : "unknown",
    fresh: verdict.fresh,
    stale: verdict.stale,
    observedAt: sample?.observedAt ?? null,
    ageMs: sample ? Math.max(0, at - sample.observedAt) : null,
    load1: sample?.load1 ?? null,
    cpuCount: sample?.cpuCount ?? null,
    loadPerCore: sample?.loadPerCore ?? null,
    availableMemoryMiB: sample?.availableMemoryMiB ?? null,
    swapUsedMiB: sample?.swapUsedMiB ?? null,
    runningJobIds: [...runningJobIds],
    runningJobCount: runningJobIds.length,
    units: { ...HEADROOM_UNITS },
    limits: verdict.limits,
    refusalReason: verdict.ok
      ? null
      : raw === null
        ? `headroom unknown: no ${HEADROOM_CONTRACT} sample reported`
        : verdict.refusalReason,
    accounts: sample?.accounts ?? [],
  };
}

function projectNode(node, now, staleAfterMs, runningJobIds, { minRunnerVersion, headroomLimits, headroomFreshAfterMs } = {}) {
  const { health, state, draining, stale } = fleetNodeHealth(node, { now, staleAfterMs });
  const cliLogin = typeof node?.cliLogin === "string" ? node.cliLogin : null;
  const report = sanitizeRuntimeCapabilities(node?.runtimeCapabilities);
  const compatibility = nodeCompatibility(
    { runtimeCapabilities: report, runnerVersion: node?.runnerVersion ?? null },
    { minRunnerVersion },
  );
  const labels = isObject(node?.labels) ? { ...node.labels } : {};
  return {
    nodeId: nodeIdOf(node),
    health,
    state,
    draining,
    stale,
    kind: node?.kind ?? "local-vps",
    host: typeof labels.host === "string" ? labels.host : null,
    online: health === "healthy" || health === "drained",
    runnerVersion: typeof node?.runnerVersion === "string" ? node.runnerVersion : null,
    compatible: compatibility === "compatible",
    compatibility,
    labels,
    capabilities: Array.isArray(node?.capabilities) ? [...node.capabilities] : [],
    os: node?.os ?? null,
    freeCpu: isFiniteNumber(node?.freeCpu) ? node.freeCpu : null,
    freeRamMb: isFiniteNumber(node?.freeRamMb) ? node.freeRamMb : null,
    freeSlots: Number.isInteger(node?.freeSlots) ? node.freeSlots : null,
    load: isFiniteNumber(node?.load) ? node.load : null,
    cliLogin,
    cliAccount: node?.cliAccount ?? null,
    cliSignedIn: cliLogin !== null && cliLogin.length > 0,
    enrolledAt: isFiniteNumber(node?.enrolledAt) ? node.enrolledAt : null,
    heartbeatAt: lastSeenOf(node),
    runningJobIds: [...runningJobIds],
    headroom: projectHeadroom(node, now, runningJobIds, headroomLimits, headroomFreshAfterMs),
    runtimeCapabilities: report,
<<<<<<< HEAD
    // Node-profile conformance (NOT-1835): the node's last shared
    // check report, allowlist-sanitized. Report-only fleet state —
    // a nonconforming node still claims otherwise eligible work.
    profile: sanitizeNodeProfileReport(node?.nodeProfile ?? node?.profile),
=======
    // Measured node facts (NOT-1833): the sanitized v2 report (completed
    // with this node's id), normalized tool versions, and whether a
    // container engine actually answers. Present only when the node's
    // report carries them, so legacy reports keep their exact shape.
    // The report was re-sanitized above, so no raw probe output can
    // appear here even if a stored record was poisoned.
    ...(report?.nodeReport ? { nodeReport: { ...report.nodeReport, nodeId: nodeIdOf(node) } } : {}),
    ...(report?.versions ? { versions: { ...report.versions } } : {}),
    ...(typeof report?.container === "boolean" ? { container: report.container } : {}),
>>>>>>> origin/main
    // Feasibility read for a leader choosing a client: each client's
    // sign-in state + reason, and the model constraints this node
    // meets. No secrets, no probe output (the report is sanitized).
    clients: report === null ? null : Object.fromEntries(
      Object.entries(report.clients).map(([runtime, client]) => [runtime, {
        state: client.state,
        reason: client.reason,
      }]),
    ),
    modelConstraints: [
      {
        constraint: "ember",
        model: "muse-ember-*",
        met: report?.ember === true,
        reason: report?.meta?.available === true
          ? "meta key present on this node"
          : "ember models need the Meta API key on this node (meta: no)",
      },
    ],
  };
}

// Fleet job projections are inputs to the snapshot builder, not stored
// jobs: they carry their own jobId/status/node/account fields.
function projectJob(entry) {
  const jobId = entry?.jobId ?? entry?.id ?? null;
  return {
    jobId,
    status: entry?.status ?? "queued",
    // Only the recorded/affinity node is projected for queued work; a
    // running job's holding node is its current node.
    nodeId: entry?.nodeId ?? entry?.currentNodeId ?? entry?.originalNodeId ?? null,
    clientId: entry?.clientId ?? null,
    accountId: entry?.accountId ?? null,
    reason: entry?.reason ?? entry?.status_reason ?? null,
  };
}

function accountKey(clientId, accountId) {
  return JSON.stringify([clientId ?? null, accountId ?? null]);
}

const ACCOUNT_STATUS_RANK = { unknown: 1, active: 2, capped: 3 };

function mergeAccountEntry(existing, entry) {
  const status = ["active", "capped", "unknown"].includes(entry.status) ? entry.status : "unknown";
  const incoming = {
    status,
    resetAt: isFiniteNumber(entry.resetAt) && entry.resetAt >= 0 ? entry.resetAt : null,
    probedAt: isFiniteNumber(entry.probedAt) && entry.probedAt >= 0 ? entry.probedAt : null,
    fresh: entry.fresh === true,
    evidence: isNonEmptyString(entry.evidence) ? entry.evidence : (status === "unknown" ? "unknown" : "reported"),
  };
  if (!existing) {
    return {
      clientId: entry.clientId ?? null,
      accountId: entry.accountId ?? null,
      ...incoming,
    };
  }
  const rank = ACCOUNT_STATUS_RANK[incoming.status] ?? 0;
  const currentRank = ACCOUNT_STATUS_RANK[existing.status] ?? 0;
  if (rank > currentRank) {
    existing.status = incoming.status;
    existing.resetAt = incoming.resetAt;
    existing.probedAt = incoming.probedAt;
    existing.fresh = incoming.fresh;
    existing.evidence = incoming.evidence;
  } else if (rank === currentRank) {
    if (incoming.status === "capped") {
      existing.resetAt = existing.resetAt === null ? incoming.resetAt
        : incoming.resetAt === null ? existing.resetAt
        : Math.min(existing.resetAt, incoming.resetAt);
    }
    existing.probedAt = existing.probedAt === null ? incoming.probedAt
      : incoming.probedAt === null ? existing.probedAt
      : Math.max(existing.probedAt, incoming.probedAt);
    existing.fresh = existing.fresh === true || incoming.fresh === true;
    if (existing.evidence === "unknown" && incoming.evidence !== "unknown") {
      existing.evidence = incoming.evidence;
    }
  }
  return existing;
}

/**
 * Build a fleet snapshot from node records, job projections and account
 * quota entries. Jobs are deduplicated by id and accounts by
 * (clientId, accountId), so every account and job is counted once no
 * matter how many times the inputs project them. Quota status is supplied
 * by account observations independently of the running job count.
 */
export function buildFleetSnapshot({
  nodes = [],
  jobs = [],
  accounts = [],
  now = Date.now,
  ts,
  staleAfterMs = FLEET_STALE_AFTER_MS,
  minRunnerVersion,
  headroomLimits,
  headroomFreshAfterMs,
} = {}) {
  if (!Array.isArray(nodes)) throw new TypeError("fleet nodes must be an array");
  if (!Array.isArray(jobs)) throw new TypeError("fleet jobs must be an array");
  if (!Array.isArray(accounts)) throw new TypeError("fleet accounts must be an array");
  const at = ts ?? (typeof now === "function" ? now() : now);
  if (!isFiniteNumber(at)) throw new TypeError("fleet snapshot time must be a finite number");

  const seenJobs = new Set();
  const projectedJobs = [];
  for (const job of jobs) {
    const projected = projectJob(job);
    if (!isNonEmptyString(projected.jobId) || seenJobs.has(projected.jobId)) continue;
    seenJobs.add(projected.jobId);
    projectedJobs.push(projected);
  }
  const runningJobs = projectedJobs.filter((j) => j.status === "running");
  const queuedJobs = projectedJobs
    .filter((j) => j.status === "queued")
    .map((j) => ({ ...j, reason: j.reason ?? "waiting: queued for an eligible node" }));

  const runningByNode = new Map();
  for (const job of runningJobs) {
    if (!job.nodeId) continue;
    const list = runningByNode.get(job.nodeId) ?? [];
    list.push(job.jobId);
    runningByNode.set(job.nodeId, list);
  }

  const projectedNodes = [];
  const seenNodes = new Set();
  // Removed nodes are retained only as a count: they never appear in
  // `nodes` and never contribute to the active, total or health
  // counts — `summary.removed` is their only trace, so a retired node
  // cannot keep raising a lost-node incident forever.
  let removedCount = 0;
  for (const node of nodes) {
    const nodeId = nodeIdOf(node);
    if (!isNonEmptyString(nodeId) || seenNodes.has(nodeId)) continue;
    seenNodes.add(nodeId);
    if (fleetNodeHealth(node, { now: at, staleAfterMs }).health === "removed") {
      removedCount += 1;
      continue;
    }
    // Authoritative running ids come from the job list; ids a node
    // heartbeat reported but no job row backs are kept alongside.
    const reported = Array.isArray(node?.runningJobIds) ? node.runningJobIds.filter(isNonEmptyString) : [];
    const ids = [...new Set([...(runningByNode.get(nodeId) ?? []), ...reported])].sort();
    projectedNodes.push(projectNode(node, at, staleAfterMs, ids, { minRunnerVersion, headroomLimits, headroomFreshAfterMs }));
  }
  projectedNodes.sort((a, b) => a.nodeId.localeCompare(b.nodeId));

  const accountMap = new Map();
  const addAccount = (entry) => {
    if (!entry || (!isNonEmptyString(entry.clientId) && !isNonEmptyString(entry.accountId))) return;
    const key = accountKey(entry.clientId, entry.accountId);
    accountMap.set(key, mergeAccountEntry(accountMap.get(key), entry));
  };
  for (const entry of accounts) addAccount(entry);
  for (const entry of projectedJobs) addAccount({ clientId: entry.clientId, accountId: entry.accountId });

  const projectedAccounts = [...accountMap.values()].map((entry) => {
    let runningJobCount = 0;
    let queuedJobCount = 0;
    for (const projected of projectedJobs) {
      if (projected.clientId !== entry.clientId || projected.accountId !== entry.accountId) continue;
      if (projected.status === "running") runningJobCount += 1;
      else if (projected.status === "queued") queuedJobCount += 1;
    }
    const { status } = entry;
    return {
      clientId: entry.clientId,
      accountId: entry.accountId,
      status,
      resetAt: status === "capped" ? (entry.resetAt ?? null) : (entry.resetAt ?? null),
      probedAt: entry.probedAt ?? null,
      fresh: entry.fresh === true,
      evidence: entry.evidence ?? (status === "unknown" ? "unknown" : "reported"),
      runningJobCount,
      queuedJobCount,
    };
  });
  projectedAccounts.sort((a, b) =>
    accountKey(a.clientId, a.accountId).localeCompare(accountKey(b.clientId, b.accountId)));

  const queuedByReason = {};
  for (const job of queuedJobs) queuedByReason[job.reason] = (queuedByReason[job.reason] ?? 0) + 1;

  const countHealth = (health) => projectedNodes.filter((n) => n.health === health).length;
  return {
    contractVersion: CONTRACT_VERSION,
    ts: at,
    nodes: projectedNodes,
    runningJobs: runningJobs.map((j) => ({ ...j, reason: j.reason ?? null })),
    queuedJobs,
    queuedByReason,
    accounts: projectedAccounts,
    summary: {
      nodes: projectedNodes.length,
      healthy: countHealth("healthy"),
      drained: countHealth("drained"),
      offline: countHealth("offline"),
      removed: removedCount,
      runningJobs: runningJobs.length,
      queuedJobs: queuedJobs.length,
      accounts: projectedAccounts.length,
      cappedAccounts: projectedAccounts.filter((a) => a.status === "capped").length,
    },
  };
}

// The exact projected shape `buildFleetSnapshot` emits. Validation is an
// allowlist, not a denylist: any field outside these sets — under any
// spelling, e.g. `grantReference`, `ownerPrompt` or `wake_target` — rejects
// the snapshot, so a secret/prompt alias cannot cross the client/MCP
// boundary merely because nobody enumerated it. The two extensible maps
// (`nodes[].labels`, `queuedByReason`) have no fixed key set and are
// validated separately: scalar label values, integer reason counts, and no
// secret/prompt-alias keys (see `collectForbiddenKeys`).
const SNAPSHOT_KEYS = new Set([
  "contractVersion", "ts", "nodes", "runningJobs", "queuedJobs",
  "queuedByReason", "accounts", "summary",
]);
const NODE_KEYS = new Set([
  "nodeId", "health", "state", "draining", "stale", "kind", "labels",
  "capabilities", "os", "freeCpu", "freeRamMb", "freeSlots",
  "load", "cliLogin", "cliAccount", "cliSignedIn", "enrolledAt",
  "heartbeatAt", "runningJobIds", "runtimeCapabilities", "headroom",
  "host", "online", "runnerVersion", "compatible", "compatibility",
<<<<<<< HEAD
  "clients", "modelConstraints", "profile",
=======
  "clients", "modelConstraints", "nodeReport", "versions", "container",
>>>>>>> origin/main
]);
const JOB_KEYS = new Set([
  "jobId", "status", "nodeId", "clientId", "accountId", "reason",
]);
const ACCOUNT_KEYS = new Set([
  "clientId", "accountId", "status", "resetAt", "probedAt", "fresh",
  "evidence", "runningJobCount", "queuedJobCount",
]);
const HEADROOM_KEYS = new Set([
  "contract", "status", "fresh", "stale", "observedAt", "ageMs",
  "load1", "cpuCount", "loadPerCore", "availableMemoryMiB", "swapUsedMiB",
  "runningJobIds", "runningJobCount", "units", "limits", "refusalReason",
  "accounts",
]);
const HEADROOM_UNITS_KEYS = new Set([
  "load1", "cpuCount", "loadPerCore", "availableMemoryMiB", "swapUsedMiB",
  "runningJobCount",
]);
const HEADROOM_LIMIT_KEYS = new Set([
  "minAvailableMemoryMiB", "maxLoadPerCore", "maxSwapUsedMiB",
]);
const SUMMARY_KEYS = new Set([
  "nodes", "healthy", "drained", "offline", "removed", "runningJobs",
  "queuedJobs", "accounts", "cappedAccounts",
]);

const isStringOrNull = (v) => v === null || typeof v === "string";
const isFiniteOrNull = (v) => v === null || isFiniteNumber(v);
const isNonNegativeInteger = (v) => Number.isInteger(v) && v >= 0;
const isScalar = (v) => v === null || typeof v === "string" || typeof v === "boolean" || isFiniteNumber(v);

function rejectUnknownKeys(obj, allowed, path, errors) {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) errors.push(`${path}.${key} is not an allowed fleet snapshot field`);
  }
}

function validateFleetNode(node, i, errors) {
  const path = `nodes[${i}]`;
  if (!isObject(node)) { errors.push(`${path} must be an object`); return; }
  rejectUnknownKeys(node, NODE_KEYS, path, errors);
  if (!isNonEmptyString(node.nodeId)) errors.push(`${path}.nodeId must be a non-empty string`);
  if (!KNOWN_NODE_HEALTH.has(node.health)) errors.push(`${path}.health must be one of ${FLEET_NODE_HEALTH.join(", ")}`);
  if ("state" in node && !isNonEmptyString(node.state)) errors.push(`${path}.state must be a non-empty string`);
  for (const field of ["draining", "stale", "cliSignedIn"]) {
    if (field in node && typeof node[field] !== "boolean") errors.push(`${path}.${field} must be a boolean`);
  }
  for (const field of ["kind", "os", "cliLogin", "cliAccount"]) {
    if (field in node && !isStringOrNull(node[field])) errors.push(`${path}.${field} must be a string or null`);
  }
  for (const field of ["freeCpu", "freeRamMb", "load", "enrolledAt", "heartbeatAt"]) {
    if (field in node && !isFiniteOrNull(node[field])) errors.push(`${path}.${field} must be a finite number or null`);
  }
  if ("freeSlots" in node && !(node.freeSlots === null || Number.isInteger(node.freeSlots))) {
    errors.push(`${path}.freeSlots must be an integer or null`);
  }
  if ("labels" in node) {
    if (!isObject(node.labels)) {
      errors.push(`${path}.labels must be an object`);
    } else if (Object.values(node.labels).some((v) => !isScalar(v))) {
      errors.push(`${path}.labels values must be scalars`);
    }
  }
  if ("capabilities" in node
    && (!Array.isArray(node.capabilities) || node.capabilities.some((c) => typeof c !== "string"))) {
    errors.push(`${path}.capabilities must be an array of strings`);
  }
  if ("runningJobIds" in node
    && (!Array.isArray(node.runningJobIds) || node.runningJobIds.some((id) => !isNonEmptyString(id)))) {
    errors.push(`${path}.runningJobIds must be an array of non-empty strings`);
  }
  for (const field of ["host", "runnerVersion"]) {
    if (field in node && !isStringOrNull(node[field])) errors.push(`${path}.${field} must be a string or null`);
  }
  if ("compatibility" in node && !isNonEmptyString(node.compatibility)) errors.push(`${path}.compatibility must be a non-empty string`);
  for (const field of ["online", "compatible"]) {
    if (field in node && typeof node[field] !== "boolean") errors.push(`${path}.${field} must be a boolean`);
  }
  if ("clients" in node && node.clients !== null) {
    const badClients = !isObject(node.clients)
      || Object.values(node.clients).some((client) => !isObject(client)
        || !["yes", "no", "unknown"].includes(client.state)
        || !isNonEmptyString(client.reason));
    if (badClients) errors.push(`${path}.clients must map each runtime to {state, reason} or be null`);
  }
  if ("modelConstraints" in node) {
    const badConstraints = !Array.isArray(node.modelConstraints)
      || node.modelConstraints.some((entry) => !isObject(entry)
        || !isNonEmptyString(entry.constraint) || !isNonEmptyString(entry.model)
        || typeof entry.met !== "boolean" || !isNonEmptyString(entry.reason));
    if (badConstraints) errors.push(`${path}.modelConstraints must be an array of {constraint, model, met, reason}`);
  }
  if ("headroom" in node && node.headroom !== null) {
    const view = node.headroom;
    const badHeadroom = !isObject(view)
      || Object.keys(view).some((key) => !HEADROOM_KEYS.has(key))
      || view.contract !== HEADROOM_CONTRACT
      || !["fresh", "stale", "unknown"].includes(view.status)
      || typeof view.fresh !== "boolean" || typeof view.stale !== "boolean"
      || !(view.observedAt === null || isFiniteNumber(view.observedAt))
      || !(view.ageMs === null || (isFiniteNumber(view.ageMs) && view.ageMs >= 0))
      || !(view.load1 === null || isFiniteNumber(view.load1))
      || !(view.cpuCount === null || (Number.isInteger(view.cpuCount) && view.cpuCount > 0))
      || !(view.loadPerCore === null || isFiniteNumber(view.loadPerCore))
      || !(view.availableMemoryMiB === null || isFiniteNumber(view.availableMemoryMiB))
      || !(view.swapUsedMiB === null || isFiniteNumber(view.swapUsedMiB))
      || !Array.isArray(view.runningJobIds)
      || view.runningJobIds.some((id) => !isNonEmptyString(id))
      || !isNonNegativeInteger(view.runningJobCount)
      || !isObject(view.units)
      || Object.keys(view.units).some((key) => !HEADROOM_UNITS_KEYS.has(key) || !isNonEmptyString(view.units[key]))
      || !isObject(view.limits)
      || Object.keys(view.limits).some((key) => !HEADROOM_LIMIT_KEYS.has(key))
      || Object.values(view.limits).some((v) => !(v === null || isFiniteNumber(v)))
      || !(view.refusalReason === null || isNonEmptyString(view.refusalReason))
      || !Array.isArray(view.accounts)
      || view.accounts.some((a) => !isObject(a)
        || Object.keys(a).some((key) => !["clientId", "accountId", "status", "resetAt"].includes(key))
        || !((a.clientId === null || isNonEmptyString(a.clientId)) && (a.accountId === null || isNonEmptyString(a.accountId)))
        || !["active", "capped", "unknown"].includes(a.status)
        || !(a.resetAt === null || isFiniteNumber(a.resetAt)));
    if (badHeadroom) errors.push(`${path}.headroom must be a runner.fleet.headroom.v1 projection with units, freshness and refusal reason`);
  }
  if ("runtimeCapabilities" in node && node.runtimeCapabilities !== null) {
    const view = node.runtimeCapabilities;
    const badView = !isObject(view) || !isObject(view.clients) || !isObject(view.meta)
      || typeof view.ember !== "boolean"
      || Object.values(view.clients).some((client) => !isObject(client)
        || typeof client.binary !== "boolean" || typeof client.auth !== "boolean"
        || typeof client.available !== "boolean"
        || !["yes", "no", "unknown"].includes(client.state)
        || !isNonEmptyString(client.reason)
        || !(client.provider === null || isNonEmptyString(client.provider))
        || !Array.isArray(client.providers)
        || client.providers.some((p) => !isNonEmptyString(p)))
      || typeof view.meta.available !== "boolean"
      || !(view.meta.source === null || view.meta.source === "env" || view.meta.source === "muse-auth")
      || !(view.meta.provider === null || view.meta.provider === "meta");
    if (badView) {
      errors.push(`${path}.runtimeCapabilities must be a sanitized capability view (booleans/provider names only) or null`);
    }
  }
<<<<<<< HEAD
  if ("profile" in node && node.profile !== null) {
    const view = node.profile;
    const badProfile = !isObject(view)
      || !isNonEmptyString(view.id) || !isNonEmptyString(view.version)
      || typeof view.conforms !== "boolean"
      || !["conforms", "failed"].includes(view.status)
      || (view.conforms && (view.status !== "conforms" || view.reason !== null))
      || (!view.conforms && view.status !== "failed")
      || !Array.isArray(view.checks)
      || view.checks.some((check) => !isObject(check)
        || !isNonEmptyString(check.name) || typeof check.required !== "boolean"
        || typeof check.ok !== "boolean" || !["yes", "no"].includes(check.status)
        || !isNonEmptyString(check.reason) || !isNonEmptyString(check.line))
      || !Array.isArray(view.capabilities ?? []);
    if (badProfile) {
      errors.push(`${path}.profile must be a sanitized node-profile report or null`);
    }
=======
  // Measured node facts (NOT-1833): a working-container boolean,
  // normalized tool versions (version tokens or null, never raw probe
  // output), and the v2 node report completed with the node id.
  if ("container" in node && typeof node.container !== "boolean") {
    errors.push(`${path}.container must be a boolean`);
  }
  if ("versions" in node && node.versions !== null) {
    const badVersions = !isObject(node.versions)
      || Object.keys(node.versions).some((key) => !TOOL_VERSION_NAMES.includes(key))
      || Object.values(node.versions).some((v) => !(v === null
        || (typeof v === "string" && /^\d+\.\d+(?:\.\d+)?(?:[-+][0-9A-Za-z.-]+)?$/.test(v))));
    if (badVersions) errors.push(`${path}.versions must map each probed tool to a normalized version or null`);
  }
  if ("nodeReport" in node && node.nodeReport !== null) {
    const view = node.nodeReport;
    const profile = isObject(view) ? view.profile : null;
    const seenNames = new Set();
    const badReport = !isObject(view)
      || Object.keys(view).some((key) => !["contractVersion", "nodeId", "profile", "capabilities"].includes(key))
      || view.contractVersion !== "2.0.0"
      || !isNonEmptyString(view.nodeId)
      || !isObject(profile)
      || Object.keys(profile).some((key) => !["version", "status", "reason"].includes(key))
      || !(typeof profile.version === "string" && /^\d+\.\d+\.\d+$/.test(profile.version))
      || !["conforms", "failed"].includes(profile.status)
      || !(profile.status === "conforms"
        ? profile.reason === null
        : NODE_PROBE_FAILURE_REASONS.includes(profile.reason))
      || !Array.isArray(view.capabilities)
      || view.capabilities.some((entry) => {
        if (!isObject(entry) || Object.keys(entry).some((key) => !["name", "version"].includes(key))) return true;
        if (!NODE_CAPABILITY_NAMES.includes(entry.name) || seenNames.has(entry.name)) return true;
        seenNames.add(entry.name);
        return !(entry.version === null
          || (typeof entry.version === "string" && /^[^\s]{1,64}$/.test(entry.version)));
      });
    if (badReport) errors.push(`${path}.nodeReport must be a v2 node report (profile plus closed capabilities with versions)`);
>>>>>>> origin/main
  }
}

function validateFleetJob(job, path, errors) {
  if (!isObject(job)) { errors.push(`${path} must be an object`); return; }
  rejectUnknownKeys(job, JOB_KEYS, path, errors);
  if (!isNonEmptyString(job.jobId)) errors.push(`${path}.jobId must be a non-empty string`);
  if ("status" in job && !isNonEmptyString(job.status)) errors.push(`${path}.status must be a non-empty string`);
  for (const field of ["nodeId", "clientId", "accountId", "reason"]) {
    if (field in job && !isStringOrNull(job[field])) errors.push(`${path}.${field} must be a string or null`);
  }
}

/**
 * Validate a fleet snapshot projection against the allowed projected shape
 * above. Unknown fields — including every secret/prompt alias spelling —
 * are rejected, as are wrongly typed known fields.
 */
export function validateFleetSnapshot(snapshot) {
  const errors = [];
  if (!isObject(snapshot)) return { ok: false, errors: ["fleet snapshot must be an object"] };
  rejectUnknownKeys(snapshot, SNAPSHOT_KEYS, "snapshot", errors);
  if (!isSupportedContractVersion(snapshot.contractVersion)) {
    errors.push("contractVersion must be a supported major 1 version");
  }
  if (!isFiniteNumber(snapshot.ts)) errors.push("ts must be a finite number");
  for (const field of ["nodes", "runningJobs", "queuedJobs", "accounts"]) {
    if (!Array.isArray(snapshot[field])) errors.push(`${field} must be an array`);
  }
  if (Array.isArray(snapshot.nodes)) {
    snapshot.nodes.forEach((node, i) => validateFleetNode(node, i, errors));
  }
  if (Array.isArray(snapshot.runningJobs)) {
    snapshot.runningJobs.forEach((job, i) => validateFleetJob(job, `runningJobs[${i}]`, errors));
  }
  if (Array.isArray(snapshot.queuedJobs)) {
    snapshot.queuedJobs.forEach((job, i) => validateFleetJob(job, `queuedJobs[${i}]`, errors));
  }
  if ("queuedByReason" in snapshot) {
    if (!isObject(snapshot.queuedByReason)) {
      errors.push("queuedByReason must be an object");
    } else if (Object.entries(snapshot.queuedByReason)
      .some(([reason, count]) => reason.length === 0 || !isNonNegativeInteger(count))) {
      errors.push("queuedByReason values must be non-negative integers");
    }
  }
  if (Array.isArray(snapshot.accounts)) {
    snapshot.accounts.forEach((account, i) => {
      const path = `accounts[${i}]`;
      if (!isObject(account)) { errors.push(`${path} must be an object`); return; }
      rejectUnknownKeys(account, ACCOUNT_KEYS, path, errors);
      if (!isNonEmptyString(account.clientId) && !isNonEmptyString(account.accountId)) {
        errors.push(`${path} must carry a clientId and/or accountId`);
      }
      if (!["active", "capped", "unknown"].includes(account.status)) {
        errors.push(`${path}.status must be active, capped or unknown`);
      }
      for (const field of ["clientId", "accountId"]) {
        if (field in account && !isStringOrNull(account[field])) {
          errors.push(`${path}.${field} must be a string or null`);
        }
      }
      for (const field of ["runningJobCount", "queuedJobCount"]) {
        if (field in account && !isNonNegativeInteger(account[field])) {
          errors.push(`${path}.${field} must be a non-negative integer`);
        }
      }
      for (const field of ["resetAt", "probedAt"]) {
        if (field in account && !(account[field] === null || isFiniteNumber(account[field]))) {
          errors.push(`${path}.${field} must be a finite number or null`);
        }
      }
      if ("fresh" in account && typeof account.fresh !== "boolean") {
        errors.push(`${path}.fresh must be a boolean`);
      }
      if ("evidence" in account && !(account.evidence === null || isNonEmptyString(account.evidence))) {
        errors.push(`${path}.evidence must be a non-empty string or null`);
      }
    });
  }
  if ("summary" in snapshot) {
    if (!isObject(snapshot.summary)) {
      errors.push("summary must be an object");
    } else {
      rejectUnknownKeys(snapshot.summary, SUMMARY_KEYS, "summary", errors);
      for (const field of SUMMARY_KEYS) {
        if (field in snapshot.summary && !isNonNegativeInteger(snapshot.summary[field])) {
          errors.push(`summary.${field} must be a non-negative integer`);
        }
      }
    }
  }
  collectForbiddenKeys(snapshot, "snapshot", errors);
  return errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] };
}

// -- health-event cursor -------------------------------------------------------

const FLEET_CURSOR_STREAM = "fleet-health";

/** Create a fleet-health cursor positioned after `afterSeq`. */
export function createFleetCursor({ afterSeq } = {}) {
  if (!Number.isInteger(afterSeq) || afterSeq < 0) {
    throw new TypeError("invalid fleet cursor: afterSeq must be a non-negative integer");
  }
  return Object.freeze({ contractVersion: CONTRACT_VERSION, stream: FLEET_CURSOR_STREAM, afterSeq });
}

/** Encode a fleet-health cursor as an opaque `v1.<base64url-json>` string. */
export function encodeFleetCursor(cursor) {
  const afterSeq = cursor?.afterSeq;
  if (!Number.isInteger(afterSeq) || afterSeq < 0) {
    throw new TypeError("invalid fleet cursor: afterSeq must be a non-negative integer");
  }
  const body = Buffer.from(JSON.stringify({ stream: FLEET_CURSOR_STREAM, afterSeq }), "utf8").toString("base64url");
  return `v${CONTRACT_MAJOR}.${body}`;
}

/** Decode a fleet-health cursor string. Throws TypeError when malformed. */
export function parseFleetCursor(encoded) {
  if (typeof encoded !== "string" || !/^v\d+\./.test(encoded)) {
    throw new TypeError("invalid fleet cursor: expected a v<major>.<body> string");
  }
  const [prefix, body] = encoded.split(".", 2);
  if (Number(prefix.slice(1)) !== CONTRACT_MAJOR) {
    throw new TypeError(`invalid fleet cursor: unknown major ${prefix} in cursor`);
  }
  let decoded;
  try {
    decoded = JSON.parse(Buffer.from(body ?? "", "base64url").toString("utf8"));
  } catch {
    throw new TypeError("invalid fleet cursor: malformed body");
  }
  if (decoded?.stream !== FLEET_CURSOR_STREAM) {
    throw new TypeError("invalid fleet cursor: cursor is not a fleet-health cursor");
  }
  return createFleetCursor(decoded);
}

function resolveFleetAfterSeq(cursor, afterSeq) {
  if (cursor !== undefined && cursor !== null) {
    const parsed = typeof cursor === "string" ? parseFleetCursor(cursor) : cursor;
    if (!Number.isInteger(parsed?.afterSeq) || parsed.afterSeq < 0) {
      throw new TypeError("invalid fleet cursor: afterSeq must be a non-negative integer");
    }
    if (parsed.stream !== undefined && parsed.stream !== FLEET_CURSOR_STREAM) {
      throw new TypeError("invalid fleet cursor: cursor is not a fleet-health cursor");
    }
    return parsed.afterSeq;
  }
  if (afterSeq !== undefined && afterSeq !== null) {
    if (!Number.isInteger(afterSeq) || afterSeq < 0) {
      throw new TypeError("invalid fleet cursor: afterSeq must be a non-negative integer");
    }
    return afterSeq;
  }
  return 0;
}

// -- health incidents ----------------------------------------------------------

/** Stable incident identity: one incident per (type, subject). */
export function fleetIncidentKey(condition) {
  return JSON.stringify([
    condition.type,
    condition.nodeId ?? null,
    condition.clientId ?? null,
    condition.accountId ?? null,
  ]);
}

/**
 * Conditions holding in one snapshot: lost nodes, expired logins and
 * capped accounts. A login counts as expired when it is explicitly empty,
 * or when it was present at the previous observation and is now gone.
 * `previouslySignedIn` maps nodeId -> boolean from the last observation.
 * Returns the conditions plus the current signed-in map to persist.
 */
export function fleetIncidentConditions(snapshot, previouslySignedIn = {}) {
  const conditions = [];
  const signedInByNode = {};
  const nodes = Array.isArray(snapshot?.nodes) ? [...snapshot.nodes] : [];
  nodes.sort((a, b) => String(a.nodeId).localeCompare(String(b.nodeId)));
  for (const node of nodes) {
    const signedIn = typeof node?.cliLogin === "string" && node.cliLogin.length > 0;
    if (isNonEmptyString(node?.nodeId)) signedInByNode[node.nodeId] = signedIn;
    // A removed node is retired, not lost: it raises no incident of
    // any kind, so retiring an offline node clears its node_lost
    // condition permanently instead of re-reporting it forever.
    if (node?.health === "removed") continue;
    if (node?.health === "offline") {
      conditions.push({
        type: "node_lost",
        nodeId: node.nodeId,
        reason: node.stale ? "node heartbeat expired" : "node offline",
      });
    }
    const loginGone = node?.cliLogin === ""
      || (node?.cliLogin == null && previouslySignedIn?.[node?.nodeId] === true);
    if (loginGone && !signedIn) {
      conditions.push({ type: "login_expired", nodeId: node.nodeId, reason: "cli login expired" });
    }
    // Node-profile conformance (NOT-1835): one incident per
    // nonconforming episode, reusing the same dedup/rearm machinery
    // as every other condition. The reason carries the failing
    // required check lines verbatim (e.g. `tools.gh: no: binary not
    // found`). Report-only: this never feeds eligibility.
    if (node?.profile?.conforms === false) {
      const lines = (node.profile.checks ?? [])
        .filter((check) => check?.required === true && check?.ok === false && isNonEmptyString(check.line))
        .map((check) => check.line);
      conditions.push({
        type: "node_nonconforming",
        nodeId: node.nodeId,
        reason: (lines.length > 0 ? lines.join("; ") : "node does not conform to node-profile/1").slice(0, 500),
      });
    }
  }
  const accounts = Array.isArray(snapshot?.accounts) ? [...snapshot.accounts] : [];
  accounts.sort((a, b) => accountKey(a.clientId, a.accountId).localeCompare(accountKey(b.clientId, b.accountId)));
  for (const account of accounts) {
    if (account?.status === "capped") {
      conditions.push({
        type: "account_capped",
        clientId: account.clientId ?? null,
        accountId: account.accountId ?? null,
        reason: "account quota capped",
      });
    }
  }
  return { conditions, signedInByNode };
}

const HEALTH_EVENT_KEYS = new Set([
  "contractVersion", "eventId", "seq", "ts", "type", "reason",
  "nodeId", "clientId", "accountId",
]);

/** Validate one fleet health event against its allowed projected shape. */
export function validateFleetHealthEvent(event) {
  const errors = [];
  if (!isObject(event)) return { ok: false, errors: ["fleet health event must be an object"] };
  rejectUnknownKeys(event, HEALTH_EVENT_KEYS, "event", errors);
  if (!isSupportedContractVersion(event.contractVersion)) {
    errors.push("contractVersion must be a supported major 1 version");
  }
  if (!isNonEmptyString(event.eventId)) errors.push("eventId must be a non-empty string");
  if (!Number.isInteger(event.seq) || event.seq < 1) errors.push("seq must be a positive integer");
  if (!isFiniteNumber(event.ts)) errors.push("ts must be a finite number");
  if (!KNOWN_HEALTH_TYPES.has(event.type)) {
    errors.push(`type must be one of ${FLEET_HEALTH_TYPES.join(", ")}`);
  }
  if (!isNonEmptyString(event.reason)) errors.push("reason must be a non-empty string");
  if (event.type === "node_lost" || event.type === "login_expired" || event.type === "node_nonconforming") {
    if (!isNonEmptyString(event.nodeId)) errors.push(`${event.type} nodeId must be a non-empty string`);
  }
  if (event.type === "account_capped") {
    if (!isNonEmptyString(event.clientId) && !isNonEmptyString(event.accountId)) {
      errors.push("account_capped must carry a clientId and/or accountId");
    }
  }
  for (const field of ["nodeId", "clientId", "accountId"]) {
    if (field in event && !isNonEmptyString(event[field])) {
      errors.push(`${field} must be a non-empty string when present`);
    }
  }
  collectForbiddenKeys(event, "event", errors);
  return errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] };
}

function healthEvent({ seq, eventId, ts, condition }) {
  const event = {
    contractVersion: CONTRACT_VERSION,
    eventId,
    seq,
    ts,
    type: condition.type,
    reason: condition.reason,
  };
  if (condition.nodeId != null) event.nodeId = condition.nodeId;
  if (condition.clientId != null) event.clientId = condition.clientId;
  if (condition.accountId != null) event.accountId = condition.accountId;
  return event;
}

/**
 * In-memory deduplicated fleet health log. `observe(snapshot)` publishes
 * one event per newly active incident and rearms incidents whose
 * condition cleared; `read({ cursor })` replays by sequence, so a
 * reconnecting reader loses no transition. The durable dispatcher keeps
 * the same semantics in SQLite (see jobs.js).
 */
export class FleetHealthLog {
  #now;
  #idGenerator;
  #events = [];
  #active = new Set();
  #previouslySignedIn = {};

  constructor({ now = Date.now, idGenerator } = {}) {
    if (typeof now !== "function") throw new TypeError("now must be a function");
    this.#now = now;
    this.#idGenerator = idGenerator;
  }

  #eventId(seq) {
    if (typeof this.#idGenerator === "function") return String(this.#idGenerator(seq));
    return `fleet-evt-${seq}`;
  }

  /** Observe one snapshot; returns only the newly published events. */
  observe(snapshot) {
    const { conditions, signedInByNode } = fleetIncidentConditions(snapshot, this.#previouslySignedIn);
    const currentKeys = new Set(conditions.map((c) => fleetIncidentKey(c)));
    // Recovery rearms: incidents no longer holding leave the active set.
    for (const key of [...this.#active]) {
      if (!currentKeys.has(key)) this.#active.delete(key);
    }
    const ts = isFiniteNumber(snapshot?.ts) ? snapshot.ts : this.#now();
    const published = [];
    for (const condition of conditions) {
      const key = fleetIncidentKey(condition);
      if (this.#active.has(key)) continue;
      this.#active.add(key);
      const seq = this.#events.length + 1;
      const event = healthEvent({ seq, eventId: this.#eventId(seq), ts, condition });
      this.#events.push(event);
      published.push(event);
    }
    this.#previouslySignedIn = { ...this.#previouslySignedIn, ...signedInByNode };
    return published.map((e) => structuredClone(e));
  }

  /** Events with seq > cursor/afterSeq, ascending, with the next cursor. */
  read({ cursor, afterSeq } = {}) {
    const from = resolveFleetAfterSeq(cursor, afterSeq);
    const events = this.#events.filter((e) => e.seq > from).map((e) => structuredClone(e));
    const last = events.at(-1)?.seq ?? from;
    return { events, afterSeq: last, cursor: encodeFleetCursor(createFleetCursor({ afterSeq: last })) };
  }

  events() {
    return this.#events.map((e) => structuredClone(e));
  }

  activeIncidents() {
    return [...this.#active].sort();
  }
}

export function createFleetHealthLog(options) {
  return new FleetHealthLog(options);
}
