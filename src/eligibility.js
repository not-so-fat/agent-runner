// The one eligibility rule (NOT-1410): `eligibility(job, node)` decides
// submit, claim and status alike. Submit runs it against every enrolled
// node and rejects `unschedulable` when every node answers `never`;
// claim takes the oldest queued job for which the claiming node answers
// ok; status shows `waiting: <not_now reasons>` or
// `blocked: <never reasons>` computed at read time.
//
// Checks run in a fixed order, each with its own reason text:
//   1. node compatible (capability report present, runnerVersion not
//      below the dispatcher's minimum)         -> never, incompatible
//   2. host (`job.placement.host`, else the dispatcher's default host)
//   3. remote opt-in for a node that is not on the dispatcher's host
//   4. runtime sign-in state (`unknown` is schedulable; only `no` blocks)
//   4b. runtime usage-limit cap (`cappedUntil` in the future waits
//       until the provider reset, then lifts on its own)   -> not_now
//   5. Ember models need the Meta key on that node
//   6. resume only on the node that ran the session
//   7. node online and not draining
//   8. memory headroom (the pre-existing free-RAM check, unchanged)
//
// Compatibility (check 1) is the first, unconditional gate: a node with
// no capability report, or a `runnerVersion` below the dispatcher's
// minimum, is `never` for every job — generic work included — and
// claims nothing. The fleet feasibility read shows the same
// `incompatible: <reason>`.
//
// `kind: "never"` means this node can never run this job in its
// currently reported state; `kind: "not_now"` means it may run it later
// (offline, draining, memory). A job every node answers `never` for is
// `blocked`; one no node can run yet but some node may run later is
// `waiting`.

import {
  LAUNCH_RUNTIMES,
  activeCappedUntil,
  capabilityStringsForView,
  isMetaClaudeModel,
  missingCapabilities,
  requiredCapabilitiesForJob,
} from "./adapters.js";
import { DEFAULT_HOST } from "./contract.js";
import { PROTOCOL_VERSION, TAILNET_NODE_KIND } from "./protocol.js";

/** The dispatcher's own host — the only default host (was placement's). */
export const DISPATCHER_DEFAULT_HOST = DEFAULT_HOST;
/** Minimum runnerVersion a dispatcher accepts for runtime work. */
export const MIN_RUNNER_VERSION = PROTOCOL_VERSION;
/** How long a job may stay blocked on every node before it fails. */
export const BLOCKED_EXPIRY_MS = 10 * 60_000;

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

const RUNTIME_ALIASES = Object.freeze({
  claude_code: "claude",
  codex_local: "codex",
});

export function parseVersionParts(version) {
  if (typeof version !== "string") return null;
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version.trim());
  if (!match) return null;
  return [Number(match[1]), Number(match[2]), Number(match[3])];
}

/** -1/0/1 comparing dotted numeric versions; malformed sorts lowest. */
export function compareVersions(a, b) {
  const pa = parseVersionParts(a) ?? [0, 0, 0];
  const pb = parseVersionParts(b) ?? [0, 0, 0];
  for (let i = 0; i < 3; i += 1) {
    if (pa[i] !== pb[i]) return pa[i] < pb[i] ? -1 : 1;
  }
  return 0;
}

/**
 * Node compatibility for the fleet feasibility read and check 1:
 * `"compatible"` or `"incompatible: <reason>"`. A node with no
 * capability report, or a runnerVersion below the dispatcher's
 * minimum, is incompatible. A missing runnerVersion on a node that
 * does report capabilities is tolerated (legacy enrolments predate
 * the version field); the missing report alone is incompatible.
 */
export function nodeCompatibility(node, { minRunnerVersion = MIN_RUNNER_VERSION } = {}) {
  if (!node || !isObject(node.runtimeCapabilities)) {
    return "incompatible: capability report missing";
  }
  const version = node.runnerVersion;
  if (isNonEmptyString(version) && compareVersions(version, minRunnerVersion) < 0) {
    return `incompatible: runnerVersion ${version} below minimum ${minRunnerVersion}`;
  }
  return "compatible";
}

export function isCompatible(node, options) {
  return nodeCompatibility(node, options) === "compatible";
}

function labelsOf(node) {
  return isObject(node?.labels) ? node.labels : {};
}

function hostOf(node) {
  const host = labelsOf(node).host ?? node?.host;
  return isNonEmptyString(host) ? host : null;
}

export function runtimeOfJob(job) {
  if (!isObject(job)) return null;
  const byClient = (value) => {
    if (!isNonEmptyString(value)) return null;
    const lower = value.toLowerCase();
    const mapped = RUNTIME_ALIASES[lower] ?? lower;
    return LAUNCH_RUNTIMES.includes(mapped) ? mapped : null;
  };
  const fromRuntime = byClient(job.runtime) ?? byClient(job.clientId);
  if (fromRuntime) return fromRuntime;
  const model = isNonEmptyString(job.model) ? job.model : null;
  if (model !== null && isMetaClaudeModel("claude", model)) return "claude";
  const explicit = (Array.isArray(job.constraints?.capabilities) ? job.constraints.capabilities : [])
    .find((cap) => typeof cap === "string" && cap.startsWith("runtime:"));
  if (explicit) {
    const named = explicit.slice("runtime:".length).toLowerCase();
    return LAUNCH_RUNTIMES.includes(named) ? named : named;
  }
  return null;
}

function isRemoteOptIn(job) {
  return job?.placement?.remote === true
    || job?.remote === true
    || job?.allowRemote === true
    || job?.constraints?.remote === true
    || job?.constraints?.allowRemote === true;
}

function requiredRamMb(job) {
  const c = isObject(job?.constraints) ? job.constraints : {};
  const value = c.minRamMb ?? c.requiredRamMb ?? c.memoryMb ?? c.ramMb ?? null;
  return Number.isFinite(value) && value > 0 ? value : null;
}

function never(reason) { return { ok: false, kind: "never", reason }; }
function notNow(reason) { return { ok: false, kind: "not_now", reason }; }

/**
 * The one eligibility rule. `job` is the stored/expanded job (the
 * dispatcher passes the recorded claiming node as `originalNodeId`
 * for resume affinity); `node` is a node record (labels, kind, state,
 * draining, available, freeRamMb, runnerVersion, runtimeCapabilities).
 * Returns `{ ok: true }` or `{ ok: false, kind, reason }`.
 */
export function eligibility(job, node, {
  dispatcherHost = DISPATCHER_DEFAULT_HOST,
  minRunnerVersion = MIN_RUNNER_VERSION,
  now = Date.now,
} = {}) {
  const report = isObject(node?.runtimeCapabilities) ? node.runtimeCapabilities : null;
  const runtime = runtimeOfJob(job);
  const requiredRuntimeCaps = requiredCapabilitiesForJob(job);

  // 1. Node compatible. Unconditional: an incompatible node (no
  // capability report, or a below-minimum runnerVersion) answers
  // `never` for every job, generic work included, and claims nothing.
  {
    const compatibility = nodeCompatibility(node, { minRunnerVersion });
    if (compatibility !== "compatible") return never(compatibility);
  }
  if (report === null) {
    return never("incompatible: capability report missing");
  }

  const nodeId = node?.nodeId ?? node?.id ?? "unknown";
  const nodeHost = hostOf(node);

  // 2. Host: job.placement.host, else explicit host label, else the
  // dispatcher's default host. A node with no host label (legacy
  // enrolment) passes, as the legacy claim path allowed.
  const jobLabels = isObject(job?.constraints?.labels)
    ? job.constraints.labels
    : isObject(job?.labels) ? job.labels : {};
  const requiredHost = (isNonEmptyString(job?.placement?.host) ? job.placement.host
    : isNonEmptyString(jobLabels.host) ? jobLabels.host
    : dispatcherHost);
  if (requiredHost && nodeHost !== null && nodeHost !== requiredHost) {
    return never(`host mismatch: job requires host ${requiredHost}, node ${nodeId} is on host ${nodeHost}`);
  }
  // Other explicit labels pin the node exactly (legacy label matching).
  for (const [key, value] of Object.entries(jobLabels)) {
    if (key === "host") continue;
    if (labelsOf(node)[key] !== value) {
      return never(`label mismatch: job requires ${key}=${value}, node ${nodeId} does not carry it`);
    }
  }

  // 3. Remote opt-in for a node that is not the dispatcher's host
  // (a tailnet node counts as remote regardless of its host label).
  const remoteNode = nodeHost !== null && nodeHost !== dispatcherHost
    || node?.kind === TAILNET_NODE_KIND;
  if (remoteNode && !isRemoteOptIn(job)) {
    return never(`remote opt-in required for node ${nodeId} on host ${nodeHost ?? "remote"} (dispatcher host ${dispatcherHost})`);
  }

  // 4. Runtime sign-in state. `unknown` is schedulable; only `no` blocks.
  const model = isNonEmptyString(job?.model) ? job.model : null;
  const ember = runtime === "claude" && model !== null && isMetaClaudeModel("claude", model);
  const client = report && runtime ? report.clients?.[runtime] : null;
  const state = client?.state ?? null;
  if (runtime !== null && report !== null) {
    // 4b. Usage-limit cap: the client reported its provider quota
    // exhausted with a reset time. It waits (`not_now`, never
    // `blocked`) until that reset, then is eligible again on its own;
    // another node may still take the job meanwhile. An Ember launch
    // on the Meta key is exempt, exactly as for sign-in state below.
    const cappedUntil = activeCappedUntil(client, now);
    if (cappedUntil !== null && !(ember && report.meta?.available === true)) {
      return notNow(`${runtime}: usage limited (capped) until ${new Date(cappedUntil).toISOString()}`);
    }
    if (state === "no" && !(ember && report.meta?.available === true)) {
      const reason = isNonEmptyString(client.reason) ? client.reason : "no: not signed in";
      return never(`${runtime}: ${reason}`);
    }
    if (state !== "unknown") {
      const offered = new Set([
        ...(Array.isArray(node?.capabilities) ? node.capabilities : []),
        ...capabilityStringsForView(report, { now }),
      ]);
      const missing = missingCapabilities(offered, requiredRuntimeCaps);
      // Legacy tolerance: a hand-built/report view with `available`
      // clients but no provider list still offers its runtime; only
      // provider/model misses on a `no`/`unknown` client already
      // returned above. Drop provider misses when the client reports
      // `available` with no providers recorded at all.
      const actionable = missing.filter((cap) => {
        // The Meta-key requirement is check 5, with its own reason.
        if (ember && (cap === "provider:meta" || cap === "model:muse-ember-*")) return false;
        if (cap.startsWith("provider:") && client
          && client.available === true
          && (!Array.isArray(client.providers) || client.providers.length === 0)
          && !client.provider) return false;
        return true;
      });
      if (actionable.length > 0) {
        const reason = isNonEmptyString(client?.reason) ? client.reason : "no: not signed in";
        return never(`${runtime}: missing ${actionable.join(", ")} (${reason})`);
      }
    }
  } else if (runtime !== null && report === null) {
    // Covered by check 1 for runtime work; unreachable in practice.
    return never("incompatible: capability report missing");
  }

  // Generic explicit capabilities (`read`, `write`, ...) still gate.
  const genericCaps = (Array.isArray(job?.constraints?.capabilities) ? job.constraints.capabilities : [])
    .filter((cap) => typeof cap === "string" && !/^(runtime|model|provider):/.test(cap));
  if (genericCaps.length > 0) {
    const offered = new Set([
      ...(Array.isArray(node?.capabilities) ? node.capabilities : []),
      ...capabilityStringsForView(report, { now }),
    ]);
    const missing = missingCapabilities(offered, genericCaps);
    if (missing.length > 0) {
      return never(`capability missing: ${missing.join(", ")}`);
    }
  }

  // 5. Ember models need the Meta key on that node.
  if (ember && report?.meta?.available !== true) {
    return never(`ember model ${model} needs the Meta API key on node ${nodeId} (meta: no)`);
  }

  // 6. Resume only on the node that ran the session.
  const affinityNodeId = job?.originalNodeId ?? job?.affinityNodeId ?? job?.resumeNodeId
    ?? job?.constraints?.affinityNodeId ?? job?.constraints?.nodeId ?? null;
  if (affinityNodeId && affinityNodeId !== nodeId) {
    return never(`resume session only on node ${affinityNodeId}, not node ${nodeId}`);
  }

  // 7. Node online and not draining.
  const rawState = typeof node?.state === "string" ? node.state.toLowerCase() : null;
  if (rawState === "removed") return never(`node ${nodeId} removed`);
  if (node?.draining === true || rawState === "draining") {
    return notNow(`node ${nodeId} draining`);
  }
  if (rawState === "offline" || node?.available === false) {
    return notNow(`node ${nodeId} offline`);
  }

  // 8. Memory headroom (unchanged): a stated requirement the node's
  // reported free RAM cannot meet waits; unknown free RAM does not block.
  const needRam = requiredRamMb(job);
  const nodeRamMb = Number.isFinite(node?.freeRamMb) ? node.freeRamMb : null;
  if (needRam !== null && nodeRamMb !== null && nodeRamMb < needRam) {
    return notNow(`insufficient memory: job needs ${needRam} Mb free, node ${nodeId} has ${nodeRamMb} Mb free`);
  }

  return { ok: true };
}

/**
 * Aggregate verdicts for one job across nodes: `{ verdicts, state }`
 * where state is `"eligible"` (some node ok), `"blocked"` (every node
 * never), `"waiting"` (no node ok, some node not_now, or no nodes),
 * and `reason` is the display string (`waiting: ...` / `blocked: ...`
 * with per-node reasons, or an eligible note).
 */
export function eligibilityAcrossNodes(job, nodes, options = {}) {
  const verdicts = (Array.isArray(nodes) ? nodes : []).map((node) => {
    const verdict = eligibility(job, node, options);
    return {
      nodeId: node?.nodeId ?? node?.id ?? null,
      ok: verdict.ok === true,
      ...(verdict.ok === true ? {} : { kind: verdict.kind, reason: verdict.reason }),
    };
  });
  if (verdicts.length === 0) {
    return { verdicts, state: "waiting", reason: "waiting: no enrolled nodes" };
  }
  if (verdicts.some((v) => v.ok)) {
    const first = verdicts.find((v) => v.ok);
    return { verdicts, state: "eligible", reason: `waiting: eligible on node ${first.nodeId}` };
  }
  if (verdicts.every((v) => v.kind === "never")) {
    return {
      verdicts,
      state: "blocked",
      reason: `blocked: ${verdicts.map((v) => `${v.nodeId}: ${v.reason}`).join("; ")}`,
    };
  }
  const notNow = verdicts.filter((v) => v.kind === "not_now");
  return {
    verdicts,
    state: "waiting",
    reason: `waiting: ${notNow.map((v) => `${v.nodeId}: ${v.reason}`).join("; ")}`,
  };
}
