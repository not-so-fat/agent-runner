// Job contract v2: the published schema's validator, the v1 -> v2 converter,
// and the one submit door both versions pass through.
//
// The schema at contract/job.schema.json is the contract the box and Dealer
// test against; this module is its executable twin (zero dependencies, so
// the validator is hand-written to the same closed shape). A caller sends
// either a v2 job (contractVersion "2.0.0") or a v1 job exactly as today:
//
// - v2 jobs are validated by `validateJobV2`. An unknown field is rejected
//   by name with code `invalid_job`; `deckId` must be a deck UUID (a deck
//   name fails with `deckId must be a deck UUID`); `model`/`effort` are
//   omitted when unset and `null`/`""` are rejected at submit.
// - v1 jobs keep today's validation and name-or-UUID deck handling, because
//   leader grants hold names until ticket 5. The door converts them with
//   `convertV1JobToV2` and expands the result back to the internal stored
//   job, retaining the v1-only fields Runner already knows (accountId,
//   profileId, constraints, callback, and the retained dealerJob record).
//   On this path the stored top-level `model`/`effort` are exactly the
//   v1-submitted ones — a dealerJob-only model/effort is never promoted
//   to the top level, so v1 launch behaviour is unchanged. (The pure
//   converter does surface them in the converted v2 job it returns.)
//
// Everything after the door uses the expanded internal job: runtime and
// model are read from `clientId` and `model` only, and the v2-only fields
// (result, placement, audit, resumeSessionId, wakeTarget) are carried on
// the stored job, derived into the internal fields placement and the
// launcher already read (constraints.labels/remote, resumeAffinity).
//
// Runner-known facts are never taken from a v2 job: owner and grantId come
// from the authenticated grant (the principal's owner when no grant object
// is supplied), accountId from the grant/v1 source, createdAt from the
// door clock, outbox is always `job-events:<id>`, and idempotencyKey is
// the job `id` — a repeat submit with the same owner and id returns the
// first job with no second row (the dispatcher's (owner, key) uniqueness).

import {
  CONTRACT_VERSION,
  RUNTIME_EFFORTS,
  cleanJob,
  grantDeckIds,
  requiredScopeForMode,
  validateGrant,
  validateJob,
  validateJobForGrant,
} from "./protocol.js";

/** The v2 job contract version this build accepts at the submit door. */
export const JOB_CONTRACT_VERSION = "2.0.0";
/** Contract majors the submit door understands: 1 (legacy) and 2 (current). */
export const JOB_CONTRACT_MAJOR = 2;
/** Error code every v2 door rejection carries. */
export const INVALID_JOB_CODE = "invalid_job";
/** Runtime client ids a v2 job may name. */
export const JOB_CLIENT_IDS = Object.freeze(["claude", "codex", "cursor", "muse"]);
/** Default placement host when a v2 job declares no placement. */
export const DEFAULT_HOST = "vps";

const UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

/** True when `value` is a deck UUID (the only deckId a v2 job may carry). */
export function isDeckUUID(value) {
  return typeof value === "string" && UUID_RE.test(value);
}

const REQUIRED_FIELDS = Object.freeze([
  "contractVersion", "id", "clientId", "mode", "deckId", "workspace", "prompt",
]);
const OPTIONAL_FIELDS = Object.freeze([
  "model", "effort", "wakeTarget", "result", "placement", "outboxReturn",
  "resumeSessionId", "audit",
]);
/** Every field a v2 job may carry (the closed schema's property list). */
export const JOB_V2_FIELDS = Object.freeze([...REQUIRED_FIELDS, ...OPTIONAL_FIELDS]);
const KNOWN_V2_FIELDS = new Set(JOB_V2_FIELDS);

const FORBIDDEN_SECRET_KEYS = new Set([
  "token", "secret", "password", "passwd", "authorization", "apikey",
  "api_key", "credential", "credentials", "privatekey", "private_key",
]);

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const resultOf = (errors) =>
  errors.length > 0
    ? { ok: false, errors, code: INVALID_JOB_CODE }
    : { ok: true, errors: [], code: null };

function collectSecretKeys(value, path, errors) {
  if (Array.isArray(value)) {
    value.forEach((child, i) => collectSecretKeys(child, `${path}[${i}]`, errors));
  } else if (isObject(value)) {
    for (const [key, child] of Object.entries(value)) {
      if (FORBIDDEN_SECRET_KEYS.has(key.toLowerCase())) {
        errors.push(`${path}.${key} is a secret-bearing key and must not appear in a contract`);
      }
      collectSecretKeys(child, `${path}.${key}`, errors);
    }
  }
}

function checkUnknownFields(obj, known, label, errors) {
  for (const field of Object.keys(obj)) {
    if (!known.has(field)) errors.push(`unknown ${label} field: ${field}`);
  }
}

function checkEffortV2(value, clientId, errors) {
  if (!isNonEmptyString(value)) {
    errors.push("effort must be a non-empty string when present");
    return;
  }
  if (!JOB_CLIENT_IDS.includes(clientId)) return; // the clientId error names it
  const supported = RUNTIME_EFFORTS[clientId];
  if (supported === null) {
    errors.push(`${clientId} has no effort flag; effort is unsupported for ${clientId} (encode effort in the model string)`);
  } else if (!supported.includes(value)) {
    errors.push(`effort ${value} is not valid for ${clientId} (expected one of ${supported.join(", ")})`);
  }
}

function checkWorkspaceV2(workspace, errors) {
  if (!isObject(workspace)) {
    errors.push("workspace must be an object ({path} for a local folder or {repository, ref, sha} for a checkout)");
    return;
  }
  const keys = Object.keys(workspace);
  const isLocal = keys.length === 1 && keys[0] === "path";
  const isCheckout =
    keys.length === 3 && keys.includes("repository") && keys.includes("ref") && keys.includes("sha");
  if (isLocal) {
    if (!isNonEmptyString(workspace.path)) errors.push("workspace.path must be a non-empty string");
    return;
  }
  if (isCheckout) {
    for (const field of ["repository", "ref", "sha"]) {
      if (!isNonEmptyString(workspace[field])) errors.push(`workspace.${field} must be a non-empty string`);
    }
    return;
  }
  for (const field of keys) {
    if (!["path", "repository", "ref", "sha"].includes(field)) {
      errors.push(`unknown workspace field: ${field}`);
    }
  }
  errors.push("workspace must be {path} for a local folder or {repository, ref, sha} for a checkout");
}

/**
 * Validate a v2 job against the published contract (contract/job.schema.json).
 * Returns `{ ok, errors, code }`; every rejection carries code
 * `invalid_job` and names the offending field. `host` is the dispatcher's
 * own host: a placement on any other host requires `outboxReturn`.
 */
export function validateJobV2(job, { host = DEFAULT_HOST } = {}) {
  if (!isObject(job)) return resultOf(["job must be an object"]);
  const errors = [];
  collectSecretKeys(job, "job", errors);
  // Closed schema: an unknown top-level field is rejected by name, so a
  // typo (or a v1-only field such as `labels`) can never queue silently.
  checkUnknownFields(job, KNOWN_V2_FIELDS, "top-level job", errors);
  if (job.contractVersion !== JOB_CONTRACT_VERSION) {
    errors.push(`contractVersion must be "${JOB_CONTRACT_VERSION}", got ${JSON.stringify(job.contractVersion ?? null)}`);
  }
  for (const field of ["id", "prompt"]) {
    if (!isNonEmptyString(job[field])) errors.push(`${field} must be a non-empty string`);
  }
  if (!JOB_CLIENT_IDS.includes(job.clientId)) {
    errors.push(`clientId must be one of ${JOB_CLIENT_IDS.join(", ")}`);
  }
  if (!["readonly", "edit"].includes(job.mode)) {
    errors.push("mode must be one of readonly, edit");
  }
  if (!isNonEmptyString(job.deckId)) {
    errors.push("deckId must be a non-empty string");
  } else if (!UUID_RE.test(job.deckId)) {
    errors.push("deckId must be a deck UUID");
  }
  checkWorkspaceV2(job.workspace, errors);
  if (job.model !== undefined && !isNonEmptyString(job.model)) {
    errors.push("model must be a non-empty string when present");
  }
  if (job.effort !== undefined) checkEffortV2(job.effort, job.clientId, errors);
  if (
    job.wakeTarget !== undefined
    && !(isNonEmptyString(job.wakeTarget) || isObject(job.wakeTarget))
  ) {
    errors.push("wakeTarget must be a non-empty string or an opaque object when present");
  }
  if (job.result !== undefined) {
    if (!isObject(job.result)) {
      errors.push("result must be an object ({path}) when present");
    } else {
      checkUnknownFields(job.result, new Set(["path"]), "result", errors);
      if (!isNonEmptyString(job.result.path)) errors.push("result.path must be a non-empty string");
    }
  }
  if (job.placement !== undefined) {
    if (!isObject(job.placement)) {
      errors.push("placement must be an object ({host, remote}) when present");
    } else {
      checkUnknownFields(job.placement, new Set(["host", "remote"]), "placement", errors);
      if (job.placement.host === undefined) {
        errors.push("placement.host is required when placement is present");
      } else if (!["vps", "mac"].includes(job.placement.host)) {
        errors.push("placement.host must be one of vps, mac");
      }
      if (job.placement.remote !== undefined && typeof job.placement.remote !== "boolean") {
        errors.push("placement.remote must be a boolean when present");
      }
    }
  }
  if (job.outboxReturn !== undefined) {
    if (!isObject(job.outboxReturn)) {
      errors.push("outboxReturn must be an object when present");
    } else {
      checkUnknownFields(job.outboxReturn, new Set(["destination", "resultFileName"]), "outboxReturn", errors);
      const { destination, resultFileName } = job.outboxReturn;
      if (
        destination !== undefined
        && (!isNonEmptyString(destination) || !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(destination) || destination.includes(".."))
      ) {
        errors.push("outboxReturn.destination must be a single safe destination name when present");
      }
      if (resultFileName !== undefined) {
        const badName = !isNonEmptyString(resultFileName)
          || resultFileName.startsWith("/")
          || resultFileName.includes("\0")
          || resultFileName.split("/").some((segment) => segment === "" || segment === "." || segment === "..");
        if (badName) {
          errors.push("outboxReturn.resultFileName must be a safe relative path (no absolute prefix, no empty/dot/dot-dot segments) when present");
        }
      }
    }
  }
  if (
    isObject(job.placement)
    && isNonEmptyString(job.placement.host)
    && job.placement.host !== host
    && job.outboxReturn === undefined
  ) {
    errors.push("outboxReturn is required when placement.host is not the dispatcher's host");
  }
  if (job.resumeSessionId !== undefined && !isNonEmptyString(job.resumeSessionId)) {
    errors.push("resumeSessionId must be a non-empty string when present");
  }
  if (job.audit !== undefined && !isObject(job.audit)) {
    errors.push("audit must be an object when present");
  }
  return resultOf(errors);
}

// -- v1 -> v2 converter --------------------------------------------------------

// Dealer runtime names mapped to the launch runtime a v2 job names. A v1
// clientId that already names a launch runtime wins; otherwise the retained
// dealerJob runtime is mapped; anything else passes through unchanged (the
// v1 door keeps today's alias handling, and such a converted job is only
// ever an intermediate on the way to the internal stored job).
const RUNTIME_NAME_MAP = Object.freeze({
  claude_code: "claude",
  codex_local: "codex",
  claude: "claude",
  codex: "codex",
  cursor: "cursor",
  muse: "muse",
});

function runtimeClientId(job) {
  const candidates = [job?.clientId, job?.dealerJob?.runtime];
  for (const candidate of candidates) {
    if (typeof candidate === "string" && RUNTIME_NAME_MAP[candidate.toLowerCase()]) {
      return RUNTIME_NAME_MAP[candidate.toLowerCase()];
    }
  }
  for (const candidate of candidates) {
    if (isNonEmptyString(candidate)) return candidate;
  }
  return undefined;
}

function firstNonEmptyString(...values) {
  for (const value of values) {
    if (isNonEmptyString(value)) return value;
  }
  return undefined;
}

/**
 * Convert a v1 job (today's box or Dealer wire shape) to the exact v2 job
 * the same caller would send natively. Runner-known v1 fields (owner,
 * grantId, accountId, createdAt, outbox, idempotencyKey, profileId,
 * requiredScopes) are dropped; the retained dealerJob record is carried
 * under `audit.dealerJob` (stored, never read after the door); a null or
 * empty dealer effort/model is omitted rather than carried as null.
 * Pure: the input is not mutated.
 */
export function convertV1JobToV2(job) {
  if (!isObject(job)) throw new TypeError("convertV1JobToV2 requires a job object");
  const dealerJob = isObject(job.dealerJob) ? job.dealerJob : undefined;
  const model = firstNonEmptyString(job.model, dealerJob?.model);
  const effort = firstNonEmptyString(job.effort, dealerJob?.effort);
  const clientId = runtimeClientId(job);

  const ws = isObject(job.workspace) ? job.workspace : {};
  let workspace;
  if (isNonEmptyString(ws.repository)) {
    workspace = { repository: ws.repository };
    const ref = firstNonEmptyString(ws.ref, ws.sha);
    const sha = firstNonEmptyString(ws.sha, ws.ref);
    if (ref !== undefined) workspace.ref = ref;
    if (sha !== undefined) workspace.sha = sha;
  } else if (isNonEmptyString(ws.path)) {
    workspace = { path: ws.path };
  } else {
    workspace = {};
  }

  const labels = isObject(job.constraints?.labels) ? job.constraints.labels
    : isObject(job.labels) ? job.labels
    : undefined;
  const remote = job.constraints?.remote === true || job.constraints?.allowRemote === true
    || job.remote === true || job.allowRemote === true;
  const placement = {};
  if (isNonEmptyString(labels?.host)) placement.host = labels.host;
  if (remote) placement.remote = true;

  const wakeTarget = job.wakeTarget !== undefined ? job.wakeTarget : job.callback?.ref;
  const resumeSessionId = firstNonEmptyString(job.resumeSessionId, job.resumeAffinity);

  let audit = isObject(job.audit) ? structuredClone(job.audit) : undefined;
  if (dealerJob !== undefined) {
    (audit ??= {}).dealerJob = structuredClone(dealerJob);
  }

  const converted = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: job.id,
    ...(clientId !== undefined ? { clientId } : {}),
    mode: job.mode,
    deckId: job.deckId,
    workspace,
    prompt: job.prompt,
    ...(model !== undefined ? { model } : {}),
    ...(effort !== undefined ? { effort } : {}),
    ...(wakeTarget !== undefined ? { wakeTarget: structuredClone(wakeTarget) } : {}),
    ...(isObject(job.result) ? { result: structuredClone(job.result) } : {}),
    ...(Object.keys(placement).length > 0 ? { placement } : {}),
    ...(isObject(job.outboxReturn) ? { outboxReturn: structuredClone(job.outboxReturn) } : {}),
    ...(resumeSessionId !== undefined ? { resumeSessionId } : {}),
    ...(audit !== undefined ? { audit } : {}),
  };
  return converted;
}

// -- v2 -> internal stored job (expansion at the door) ------------------------

/**
 * Expand a validated v2 job into the internal stored job the rest of the
 * Runner reads. Runner-known facts come from the authenticated grant /
 * principal (`ownerId`, `grant`) and the door clock (`now`), never from
 * the job. `v1Source` (the cleaned v1 job, on the legacy path) retains
 * the v1-only fields a v2 job deliberately does not carry: accountId,
 * profileId, constraints beyond placement, callback, workspace ref, and
 * the retained dealerJob the launcher still reads.
 */
export function expandJobV2(job, { ownerId, grant, grantId, now = Date.now, v1Source } = {}) {
  const mode = job.mode;
  const constraints = v1Source && isObject(v1Source.constraints)
    ? structuredClone(v1Source.constraints)
    : { capabilities: [] };
  if (isObject(job.placement)) {
    if (isNonEmptyString(job.placement.host)) {
      constraints.labels = { ...(isObject(constraints.labels) ? constraints.labels : {}), host: job.placement.host };
    }
    if (job.placement.remote === true) constraints.remote = true;
  }
  const wakeTarget = job.wakeTarget;
  const expanded = {
    contractVersion: CONTRACT_VERSION,
    id: job.id,
    idempotencyKey: v1Source?.idempotencyKey ?? job.id,
    owner: {
      id: ownerId,
      ...(((grant?.subject?.kind) ?? v1Source?.owner?.kind) !== undefined
        ? { kind: grant?.subject?.kind ?? v1Source.owner.kind }
        : {}),
    },
    clientId: v1Source?.clientId ?? job.clientId,
    accountId: v1Source?.accountId ?? grant?.accountId ?? ownerId,
    prompt: job.prompt,
    mode,
    deckId: job.deckId,
    profileId: v1Source?.profileId ?? (mode === "edit" ? "profile-edit" : "profile-readonly"),
    workspace: v1Source?.workspace !== undefined
      ? structuredClone(v1Source.workspace)
      : job.workspace?.repository !== undefined
        ? { ...structuredClone(job.workspace) }
        : { path: job.workspace.path, ref: "local" },
    constraints,
    resumeAffinity: job.resumeSessionId ?? v1Source?.resumeAffinity ?? null,
    outbox: v1Source?.outbox !== undefined ? structuredClone(v1Source.outbox) : [`job-events:${job.id}`],
    callback: v1Source?.callback?.ref !== undefined
      ? structuredClone(v1Source.callback)
      : { ref: typeof wakeTarget === "string" ? wakeTarget : `job-events:${job.id}` },
    requiredScopes: v1Source?.requiredScopes !== undefined && Array.isArray(v1Source.requiredScopes)
      ? [...v1Source.requiredScopes]
      : [requiredScopeForMode(mode)],
    // From the authenticated grant; an in-process submit with no grant
    // object records the owner as the binding identity (production
    // submits always carry the grant rebuilt from the registry).
    grantId: grant?.id ?? grantId ?? v1Source?.grantId ?? ownerId,
    createdAt: Number.isFinite(v1Source?.createdAt) ? v1Source.createdAt : now(),
  };
  // Model/effort are taken from the job itself only. On the legacy v1
  // path they stay exactly as in v1Source: the converted job's
  // dealerJob-derived model/effort must NOT be promoted to top-level, or
  // a v1 Dealer job that carried only dealerJob.effort/model would gain
  // a top-level pin and launch differently than it did on v1 (e.g. a
  // Codex reviewer would newly get -c model_reasoning_effort=...,
  // because node.js reads dealerJob.effort only on Claude nodes).
  if (v1Source) {
    if (v1Source.model !== undefined) expanded.model = v1Source.model;
    if (v1Source.effort !== undefined) expanded.effort = v1Source.effort;
  } else {
    const model = firstNonEmptyString(job.model);
    if (model !== undefined) expanded.model = model;
    const effort = firstNonEmptyString(job.effort);
    if (effort !== undefined) expanded.effort = effort;
  }
  if (v1Source?.dealerJob !== undefined) expanded.dealerJob = structuredClone(v1Source.dealerJob);
  if (job.outboxReturn !== undefined) expanded.outboxReturn = structuredClone(job.outboxReturn);
  // v2-only fields are carried on the stored job (validated by validateJob):
  // result is stored only (enforcement is a later ticket), placement and
  // resumeSessionId mirror their derived internal fields, audit is stored
  // and never read, wakeTarget mirrors the callback/wake column. On the
  // legacy v1 path the stored job stays exactly the cleaned v1 job (its
  // constraints/callback/resumeAffinity already carry these facts).
  if (!v1Source) {
    if (job.result !== undefined) expanded.result = structuredClone(job.result);
    if (job.placement !== undefined) expanded.placement = structuredClone(job.placement);
    if (job.audit !== undefined) expanded.audit = structuredClone(job.audit);
    if (job.resumeSessionId !== undefined) expanded.resumeSessionId = job.resumeSessionId;
    if (job.wakeTarget !== undefined) expanded.wakeTarget = structuredClone(job.wakeTarget);
  } else {
    for (const field of ["result", "placement", "audit", "resumeSessionId", "wakeTarget"]) {
      if (v1Source[field] !== undefined) expanded[field] = structuredClone(v1Source[field]);
    }
  }
  if (v1Source?.outboxReturn !== undefined && expanded.outboxReturn === undefined) {
    expanded.outboxReturn = structuredClone(v1Source.outboxReturn);
  }
  return expanded;
}

// -- the submit door ------------------------------------------------------------

function doorFailure(code, errors) {
  const joined = errors.join("; ");
  return {
    ok: false,
    code,
    errors,
    message: code === INVALID_JOB_CODE ? `invalid_job: ${joined}` : `invalid job: ${joined}`,
  };
}

/**
 * The one submit door. Validates a caller job (v2 natively, v1 exactly as
 * today), applies the grant and deck checks, and returns the internal
 * stored job plus the resolved wake target — or a rejection carrying the
 * stable code (`invalid_job` for v2, `validation` for legacy v1, matching
 * the dispatcher's long-standing v1 submit failures). Pure: stores
 * nothing, so `submit --dry-run` and the dispatcher dry-run share it.
 */
export function prepareJobSubmission(job, { ownerId, grant, wakeTarget, now = Date.now, host = DEFAULT_HOST } = {}) {
  if (!isObject(job)) return doorFailure("validation", ["job must be an object"]);
  const version = typeof job.contractVersion === "string" ? job.contractVersion : "";
  const isV2 = version === JOB_CONTRACT_VERSION || /^2\./.test(version);

  if (isV2) {
    const check = validateJobV2(job, { host });
    if (!check.ok) return doorFailure(INVALID_JOB_CODE, check.errors);
    if (!isNonEmptyString(ownerId)) {
      return doorFailure("owner_unauthorized", ["an authenticated owner is required to submit a v2 job"]);
    }
    const expanded = expandJobV2(job, { ownerId, grant, now });
    if (grant !== undefined && grant !== null) {
      const forGrant = validateJobForGrant(expanded, grant, { now });
      if (!forGrant.ok) {
        // Keep the existing grant/deck messages verbatim (including
        // "job.deckId must match the deck bound to the grant ...");
        // a v2 rejection carries the invalid_job code.
        return doorFailure(INVALID_JOB_CODE, forGrant.errors);
      }
    } else {
      const own = validateJob(expanded);
      if (!own.ok) return doorFailure(INVALID_JOB_CODE, own.errors);
    }
    return {
      ok: true,
      version: 2,
      job: expanded,
      wakeTarget: wakeTarget !== undefined ? structuredClone(wakeTarget) : job.wakeTarget,
    };
  }

  // Legacy v1: today's validation, grant and name-or-UUID deck handling.
  const cleaned = cleanJob(job);
  const check = grant !== undefined && grant !== null
    ? validateJobForGrant(cleaned, grant, { now })
    : validateJob(cleaned);
  if (!check.ok) return doorFailure("validation", check.errors);
  const converted = convertV1JobToV2(cleaned);
  const expanded = expandJobV2(converted, { ownerId, grant, now, v1Source: cleaned });
  const own = validateJob(expanded);
  if (!own.ok) return doorFailure("validation", own.errors);
  return {
    ok: true,
    version: 1,
    job: expanded,
    wakeTarget: wakeTarget !== undefined ? structuredClone(wakeTarget) : converted.wakeTarget,
  };
}

/**
 * Grant/deck verdict for a v2 job when only a full grant object is known
 * (the typed client checks locally before sending): the mode scope must
 * be held and the deckId must be one of the grant's provisioned decks.
 * Returns the existing refusal messages, or [] when authorized.
 */
export function grantDeckErrorsForV2(job, grant) {
  const errors = [];
  errors.push(...validateGrant(grant).errors);
  const scope = requiredScopeForMode(job?.mode);
  if (scope !== null && Array.isArray(grant?.scopes) && !grant.scopes.includes(scope)) {
    errors.push(`grant is missing required scope: ${scope}`);
  }
  const boundDeckIds = grantDeckIds(grant);
  if (boundDeckIds.length > 0 && !boundDeckIds.includes(job?.deckId)) {
    errors.push("job.deckId must match the deck bound to the grant (one of its provisioned deckIds)");
  }
  return errors;
}
