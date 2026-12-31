// The one eligibility rule (NOT-1410): `eligibility(job, node)` decides
// submit, claim and the sweep-maintained queued reason alike. Submit
// runs it against every enrolled
// node and rejects `unschedulable` when every node answers `never`;
// claim takes the oldest queued job for which the claiming node answers
// ok and no less busy eligible rival beats it (see CLAIM_YIELD_WINDOW_MS
// in src/jobs.js); the periodic sweep refreshes the stored queued
// reason (`waiting: <not_now reasons>` or `blocked: <never reasons>`)
// that pure `status`/`list` reads display without evaluating.
//
// Checks run in a fixed order, each with its own reason text:
//   1. node compatible (capability report present, runnerVersion not
//      below the dispatcher's minimum)         -> never, incompatible
//   1c. job requirements (`job.requires`): `tool:browser` via enrolment
//      capabilities / advertised tools (NOT-1820), and the measured
//      names os/arch/container/xcode only via a conforming v2 profile's
//      capability entries (NOT-1834)              -> never, missing <name>
//   2. node pin + host (`job.placement.node` when present: every other
//      node answers `never`; `job.placement.host` when present; none
//      when the job declares `remote: true` or a `node` without a host,
//      so any capable node — respectively the named node — may run it;
//      else the dispatcher's default host)
//   3. remote opt-in for a node that is not on the dispatcher's host
//   4. runtime sign-in state (`unknown` is schedulable; only `no` blocks)
//   4b. runtime usage-limit cap (`cappedUntil` in the future waits
//       until the provider reset, then lifts on its own)   -> not_now
//   5. Ember models need the Meta key on that node
//   6. resume only on the node that ran the session
//   7. node online and not draining
//   8. fleet headroom (runner.fleet.headroom.v1): a node reporting a
//      sample must be fresh and within its admission limits
//      (memory/load/swap); a stale or refused sample waits
//      (`not_now`). A legacy node with no sample is judged by the
//      checks above and ranks behind sampled peers at claim.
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
  clientCapApplies,
  isMetaClaudeModel,
  measuredCapabilityNames,
  missingCapabilities,
  requiredCapabilitiesForJob,
} from "./adapters.js";
import { DEFAULT_HOST, placementHostNodeOf } from "./contract.js";
import { PROTOCOL_VERSION, TAILNET_NODE_KIND } from "./protocol.js";
import { evaluateHeadroom } from "./headroom.js";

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
  return null;
}

/**
 * The one node a job is pinned to (`placement.node`, or a
 * `placement.host` naming a node rather than a host class), or null.
 */
export function pinnedNodeIdOf(job) {
  const node = job?.placement?.node;
  return isNonEmptyString(node) ? node : placementHostNodeOf(job?.placement);
}

/**
 * Measured requirement names (NOT-1834): satisfied only by a conforming
 * v2 profile's capability entries, never by a bare enrolment string.
 * `browser` is not a job name for these — jobs use `tool:browser`.
 */
export const MEASURED_REQUIREMENTS = Object.freeze(["os", "arch", "container", "xcode"]);
const MEASURED_REQUIREMENT_SET = new Set(MEASURED_REQUIREMENTS);

/**
 * The measured capability names this node offers, unioned over every
 * report-shaped source it carries: the capability report
 * (`runtimeCapabilities.profile`/`capabilities`), a synthetic full v2
 * report (`nodeReport` / `capabilityReport`), or profile + object-entry
 * capabilities directly on the node record. Each source is gated by its
 * own conforming profile (`measuredCapabilityNames`): a failed, missing
 * or malformed profile contributes nothing, so missing facts fail closed.
 */
export function measuredOfferedForNode(node, report = isObject(node?.runtimeCapabilities) ? node.runtimeCapabilities : null) {
  const offered = new Set();
  const sources = [
    report,
    node?.nodeReport,
    node?.capabilityReport,
    isObject(node?.profile) ? { profile: node.profile, capabilities: node.capabilities } : null,
  ];
  for (const source of sources) {
    if (!isObject(source)) continue;
    for (const name of measuredCapabilityNames(source)) offered.add(name);
  }
  return offered;
}

function isRemoteOptIn(job) {
  return job?.placement?.remote === true
    || pinnedNodeIdOf(job) !== null
    || job?.remote === true
    || job?.allowRemote === true;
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
  headroomLimits,
  headroomFreshAfterMs,
  headroomRequired,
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
  // 1b. Input-file delivery (NOT-1456), with check 1: a job declaring
  // input files can only run on a node whose capability report carries
  // `inputFiles: true` (the node delivers the staged bytes into the
  // checkout). A node-level `inputFiles: true` is honoured too.
  if (Array.isArray(job?.inputFiles) && job.inputFiles.length > 0
    && report.inputFiles !== true && node?.inputFiles !== true) {
    return never("incompatible: node cannot deliver input files");
  }
  // 1c. Job requirements (NOT-1820 + NOT-1834): every `requires` entry
  // must be offered by this one node. `tool:browser` is offered via the
  // enrolment capabilities or the sanitized report's advertised tools —
  // and by a measured `browser` capability. The measured names
  // (`os`/`arch`/`container`/`xcode`) are offered only by a conforming
  // v2 profile's entries on this node: a legacy node, a failed/missing
  // profile, or a missing entry is missing measured support, whatever a
  // bare enrolment string claims. This runs before the pin check and
  // whatever the runtime sign-in state, so an incapable node answers
  // `never`, claim skips the job, and submit names the missing capability.
  if (Array.isArray(job?.requires) && job.requires.length > 0) {
    const legacyOffered = new Set([
      ...(Array.isArray(node?.capabilities) ? node.capabilities.filter((entry) => typeof entry === "string") : []),
      ...capabilityStringsForView(report),
    ]);
    const measured = measuredOfferedForNode(node, report);
    const missing = job.requires.filter((entry) => {
      if (typeof entry !== "string" || entry.length === 0) return true;
      if (MEASURED_REQUIREMENT_SET.has(entry)) return !measured.has(entry);
      if (entry === "tool:browser") return !(legacyOffered.has(entry) || measured.has("browser"));
      return !(legacyOffered.has(entry) || measured.has(entry));
    });
    if (missing.length > 0) {
      return never(`incompatible: node missing ${missing.join(", ")} (job requires ${missing.join(", ")})`);
    }
  }

  const nodeId = node?.nodeId ?? node?.id ?? "unknown";
  const nodeHost = hostOf(node);

  // 2. Node pin (NOT-1806): `placement.node` names the one node that may
  // run this job; every other node answers `never`, whatever its load.
  // On the named node every check below applies unchanged, and the pin
  // itself is the remote opt-in for that node (see check 3).
  const pinnedNodeId = pinnedNodeIdOf(job);
  if (pinnedNodeId !== null && pinnedNodeId !== nodeId) {
    return never(`node mismatch: job pinned to node ${pinnedNodeId}, not node ${nodeId}`);
  }

  // Host: `placement.host` when present; no required host when the job
  // declares `remote: true` or a `node` pin without a host (a
  // self-contained job runs on any capable node, respectively on its
  // named node); else an explicit host label, else the
  // dispatcher's default host. A node with no host label (legacy
  // enrolment) passes, as the legacy claim path allowed. Explicit
  // labels can only come from the capacity read's synthetic job —
  // a stored job carries placement, never labels.
  const jobLabels = isObject(job?.labels) ? job.labels : {};
  const requiredHost = (isNonEmptyString(job?.placement?.host) && placementHostNodeOf(job.placement) === null
    ? job.placement.host
    : job?.placement?.remote === true || pinnedNodeId !== null ? null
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
    //
    // The cap belongs to the login and node it was observed on
    // (NOT-1541): it does not apply when the report's current
    // `loginFingerprint` differs from `capLogin` (the client has since
    // been switched to another account/plan), nor when `capNodeId`
    // names a different node than the one being evaluated — a cap
    // marked from node X's report never blocks node Y. Either
    // fingerprint unreadable keeps the plain `cappedUntil` behavior.
    const cappedUntil = activeCappedUntil(client, now);
    const capNodeId = typeof client?.capNodeId === "string" && client.capNodeId.length > 0
      ? client.capNodeId
      : null;
    const capApplies = cappedUntil !== null
      && clientCapApplies(client)
      && (capNodeId === null || capNodeId === nodeId);
    if (capApplies && !(ember && report.meta?.available === true)) {
      return notNow(`${runtime}: usage limited (capped) until ${new Date(cappedUntil).toISOString()}`);
    }
    if (state === "no" && !(ember && report.meta?.available === true)) {
      const reason = isNonEmptyString(client.reason) ? client.reason : "no: not signed in";
      // A launch-time sign-in failure names its evidence code too, so
      // blocked/unschedulable reasons distinguish it from a probe
      // that merely reports no login.
      const shown = reason === "no: auth failed at launch" ? `${reason} (runtime_auth_failed)` : reason;
      return never(`${runtime}: ${shown}`);
    }
    if (state !== "unknown") {
      const measured = measuredOfferedForNode(node, report);
      const offered = new Set([
        ...(Array.isArray(node?.capabilities) ? node.capabilities.filter((entry) => typeof entry === "string") : []),
        ...capabilityStringsForView(report, { now }),
        ...measured,
        ...(measured.has("browser") ? ["tool:browser"] : []),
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

  // 5. Ember models need the Meta key on that node.
  if (ember && report?.meta?.available !== true) {
    return never(`ember model ${model} needs the Meta API key on node ${nodeId} (meta: no)`);
  }

  // 6. Resume only on the node that ran the session.
  const affinityNodeId = job?.originalNodeId ?? job?.affinityNodeId ?? job?.resumeNodeId ?? null;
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

  // 8. Fleet headroom admission (NOT-1728). When admission is
  // required — explicitly via `headroomRequired`, by default whenever
  // the caller supplies headroom limits, and as the dispatcher
  // computes it (explicit headroom configuration, or any enrolled
  // peer reporting samples) — only a node with a fresh v1 sample
  // within its limits may claim: a stale/invalid sample or a value
  // beyond a maximum waits (`not_now`, the job stays queued and no
  // attempt is burned), and a node with NO sample at all waits too.
  // Missing evidence never implies spare capacity, so an unmeasured
  // node cannot take work while sampled peers are full (or while no
  // peer has measured anything under a headroom-configured
  // dispatcher). Only a purely legacy caller/fleet — no limits
  // supplied and admission not required — passes this check
  // unmeasured, and such a node still ranks behind sampled peers at
  // claim time.
  const headroomGateRequired = headroomRequired ?? (headroomLimits !== undefined);
  if (node?.headroom !== null && node?.headroom !== undefined) {
    const verdict = evaluateHeadroom(node.headroom, {
      now,
      limits: headroomLimits,
      ...(headroomFreshAfterMs !== undefined ? { freshAfterMs: headroomFreshAfterMs } : {}),
    });
    if (!verdict.ok) return notNow(`node ${nodeId} ${verdict.refusalReason}`);
  } else if (headroomGateRequired) {
    return notNow(`node ${nodeId} headroom unknown: no runner.fleet.headroom.v1 sample reported`);
  }

  return { ok: true };
}

/**
 * Aggregate verdicts for one job across nodes: `{ verdicts, state }`
 * where state is `"eligible"` (some node ok), `"blocked"` (every node
 * never, or no nodes and the job declares measured requirements),
 * `"waiting"` (no node ok, some node not_now, or no nodes),
 * and `reason` is the display string (`waiting: ...` / `blocked: ...`
 * with per-node reasons, or an eligible note).
 */
export function eligibilityAcrossNodes(job, nodes, options = {}) {
  // Caps are per-node verdicts, never fleet-wide (NOT-1541): step 4b
  // runs inside `eligibility` against each node's own report, so a cap
  // marked from node X's report (`cappedUntil`/`capLogin`/`capNodeId`
  // on X) makes only X `not_now` and can never block node Y — Y is
  // judged on Y's own report, its own login fingerprint and its own
  // caps below.
  const verdicts = (Array.isArray(nodes) ? nodes : []).map((node) => {
    const verdict = eligibility(job, node, options);
    return {
      nodeId: node?.nodeId ?? node?.id ?? null,
      ok: verdict.ok === true,
      ...(verdict.ok === true ? {} : { kind: verdict.kind, reason: verdict.reason }),
    };
  });
  // A pinned job's aggregate reason names its one node and that node's
  // reason only — never one line per other node (NOT-1806). A pinned
  // node absent from the enrolled list (removed while queued, or never
  // enrolled on a direct read) is blocked on that node alone.
  const pinnedNodeId = pinnedNodeIdOf(job);
  if (pinnedNodeId !== null) {
    const pinnedVerdict = verdicts.find((v) => v.nodeId === pinnedNodeId);
    if (!pinnedVerdict) {
      return {
        verdicts,
        state: "blocked",
        reason: `blocked: node ${pinnedNodeId} removed`,
      };
    }
    if (pinnedVerdict.ok) {
      return { verdicts, state: "eligible", reason: `waiting: eligible on node ${pinnedVerdict.nodeId}` };
    }
    if (pinnedVerdict.kind === "never") {
      return {
        verdicts,
        state: "blocked",
        reason: `blocked: ${pinnedVerdict.nodeId}: ${pinnedVerdict.reason}`,
      };
    }
    return {
      verdicts,
      state: "waiting",
      reason: `waiting: ${pinnedVerdict.nodeId}: ${pinnedVerdict.reason}`,
    };
  }
  if (verdicts.length === 0) {
    // No enrolled node offers anything. A job declaring measured
    // requirements (NOT-1834) is blocked on that missing fact alone —
    // submit refuses it immediately naming the capability — while an
    // unqualified (or legacy tool:browser) job keeps waiting for
    // enrolment.
    const missingMeasured = [...new Set(
      (Array.isArray(job?.requires) ? job.requires : [])
        .filter((entry) => typeof entry === "string" && MEASURED_REQUIREMENT_SET.has(entry)),
    )];
    if (missingMeasured.length > 0) {
      return {
        verdicts,
        state: "blocked",
        reason: `blocked: incompatible: node missing ${missingMeasured.join(", ")} (job requires ${missingMeasured.join(", ")})`,
      };
    }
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
