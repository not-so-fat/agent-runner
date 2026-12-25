// Job contract v2: the published schema's validator and the one submit
// door. Runner accepts only contract v2 (`contractVersion "2.0.0"`); a v1
// job is rejected at the door with `invalid_job: contractVersion 1 is
// retired; send 2.0.0` and nothing is stored.
//
// The schema at contract/job.schema.json is the contract the box and Dealer
// test against; this module is its executable twin (zero dependencies, so
// the validator is hand-written to the same closed shape):
//
// - v2 jobs are validated by `validateJobV2`. An unknown field is rejected
//   by name with code `invalid_job`; `deckId` must be a deck UUID (a deck
//   name fails with `deckId must be a deck UUID`); `model`/`effort` are
//   omitted when unset and `null`/`""` are rejected at submit. A grant's
//   deck list is matched by UUID only: a grant holding only deck names
//   authorizes nothing.
// - The door expands a validated v2 job to the stored job (the v2 shape
//   plus the door-normalized workspace ref). Runner-known facts are
//   never taken from the job and never stored on it: owner, grant
//   binding and account binding are returned by the door from the
//   authenticated grant (the principal's owner when no grant object is
//   supplied) for the dispatcher record columns, the submission time is
//   the record's created timestamp from the door/dispatcher clock, the
//   wake handle is the record's wake-target column (default
//   `job-events:<id>`), and the dedupe key is the job `id` — a repeat
//   submit with the same owner and id returns the first job with no
//   second row (the dispatcher's (owner, key) uniqueness). The scope a
//   mode needs is derived from `mode`, resume is `resumeSessionId`, and
//   placement travels as the v2 `placement` field itself. The v2-only
//   fields (result, placement, audit, resumeSessionId, wakeTarget) are
//   carried on the stored job as validated.
//
import {
  CONTRACT_VERSION,
  RUNTIME_EFFORTS,
  grantDeckEntries,
  grantDeckIds,
  requiredScopeForMode,
  validateGrant,
  validateJob,
  validateJobForGrant,
} from "./protocol.js";

/** The v2 job contract version this build accepts at the submit door. */
export const JOB_CONTRACT_VERSION = "2.0.0";
/** Current contract major the submit door accepts (2; major 1 is retired). */
export const JOB_CONTRACT_MAJOR = 2;
/** Error code every v2 door rejection carries. */
export const INVALID_JOB_CODE = "invalid_job";
/** Runtime client ids a v2 job may name. */
export const JOB_CLIENT_IDS = Object.freeze(["claude", "codex", "cursor", "muse"]);
/** Default placement host when a v2 job declares no placement. */
export const DEFAULT_HOST = "vps";
/** Maximum size of one declared input file, in bytes (100 MiB). */
export const MAX_INPUT_FILE_BYTES = 104857600;
/** Maximum total size of all input files declared on one job, in bytes (250 MiB). */
export const MAX_INPUT_FILES_TOTAL_BYTES = 262144000;
/** Maximum raw bytes one staging/read call may carry (4 MiB). */
export const INPUT_FILE_CHUNK_BYTES = 4194304;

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
  "resumeSessionId", "audit", "inputFiles",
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
const firstNonEmptyString = (...values) => values.find((v) => isNonEmptyString(v));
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

function isRepositoryCheckout(workspace) {
  return isObject(workspace) && isNonEmptyString(workspace.repository) && workspace.path === undefined;
}

const INPUT_FILE_SEGMENT_RE = /^[A-Za-z0-9._-]+$/;
const INPUT_FILE_SHA256_RE = /^[0-9a-f]{64}$/;

/**
 * Validate `inputFiles`: an optional array of exactly
 * `{path, sha256, sizeBytes}` entries. `path` is relative POSIX — each
 * segment matches `^[A-Za-z0-9._-]+$`, no segment is `.` or `..`, the
 * first segment is not `.git`, and no two entries share a path.
 * `sha256` is 64 lower-case hex; `sizeBytes` is an integer from 1 to
 * MAX_INPUT_FILE_BYTES and the sum is at most
 * MAX_INPUT_FILES_TOTAL_BYTES. Every error names `inputFiles`.
 * `inputFiles` on a `{path}` local-folder workspace is rejected: input
 * files are delivered into a repository checkout only.
 */
function checkInputFilesV2(job, errors) {
  if (job.inputFiles === undefined) return;
  const label = "inputFiles";
  if (isObject(job.workspace) && job.workspace.repository === undefined && job.workspace.path !== undefined) {
    errors.push(`${label} is not allowed on a {path} local-folder workspace (input files are delivered into a repository checkout)`);
    return;
  }
  if (!Array.isArray(job.inputFiles)) {
    errors.push(`${label} must be an array of {path, sha256, sizeBytes} entries when present`);
    return;
  }
  const seenPaths = new Set();
  let total = 0;
  job.inputFiles.forEach((entry, i) => {
    const at = `${label}[${i}]`;
    if (!isObject(entry)) {
      errors.push(`${at} must be an object ({path, sha256, sizeBytes})`);
      return;
    }
    checkUnknownFields(entry, new Set(["path", "sha256", "sizeBytes"]), at, errors);
    for (const field of ["path", "sha256", "sizeBytes"]) {
      if (entry[field] === undefined) errors.push(`${at}.${field} is required (inputFiles entries are exactly {path, sha256, sizeBytes})`);
    }
    if (entry.path !== undefined) {
      if (!isNonEmptyString(entry.path)) {
        errors.push(`${at}.path must be a non-empty relative POSIX path`);
      } else {
        const segments = entry.path.split("/");
        const badSegment = segments.find((s) => !INPUT_FILE_SEGMENT_RE.test(s) || s === "." || s === "..");
        if (badSegment !== undefined) {
          errors.push(`${at}.path ${JSON.stringify(entry.path)} is not a safe relative POSIX path (each inputFiles segment must match ^[A-Za-z0-9._-]+$ and be neither . nor ..)`);
        } else if (segments[0] === ".git") {
          errors.push(`${at}.path ${JSON.stringify(entry.path)} must not start with .git (inputFiles first segment is not .git)`);
        }
        if (seenPaths.has(entry.path)) {
          errors.push(`${label} path ${JSON.stringify(entry.path)} is declared more than once (inputFiles paths must be unique)`);
        }
        seenPaths.add(entry.path);
      }
    }
    if (entry.sha256 !== undefined && (typeof entry.sha256 !== "string" || !INPUT_FILE_SHA256_RE.test(entry.sha256))) {
      errors.push(`${at}.sha256 must be 64 lower-case hex characters`);
    }
    if (entry.sizeBytes !== undefined) {
      if (!Number.isInteger(entry.sizeBytes) || entry.sizeBytes < 1 || entry.sizeBytes > MAX_INPUT_FILE_BYTES) {
        errors.push(`${at}.sizeBytes must be an integer from 1 to ${MAX_INPUT_FILE_BYTES}`);
      } else {
        total += entry.sizeBytes;
      }
    }
  });
  // Unknown-field errors from checkUnknownFields name the entry, not
  // `inputFiles` itself; the at-path above already carries it.
  if (total > MAX_INPUT_FILES_TOTAL_BYTES) {
    errors.push(`${label} total sizeBytes ${total} exceeds the ${MAX_INPUT_FILES_TOTAL_BYTES}-byte limit`);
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
 * True when a submitted `contractVersion` names the retired contract:
 * number `1`, a string whose major is 1 (`"1"`, `"1.0.0"`), or no
 * version at all (a job that does not declare 2.0.0 is not a v2 job,
 * and the retired-version message is the one named refusal for it).
 */
function isRetiredContractVersion(version) {
  if (version === undefined || version === null) return true;
  if (version === 1) return true;
  return typeof version === "string" && /^1(\.|$)/.test(version);
}

/**
 * Validate a v2 job against the published contract (contract/job.schema.json).
 * Returns `{ ok, errors, code }`; every rejection carries code
 * `invalid_job` and names the offending field. `host` is the dispatcher's
 * own host: a local-folder (`{path}`) job that may run off that host —
 * placed on another host, or declared `placement: {remote: true}` with no
 * host so any capable node may run it — requires `outboxReturn`, its only
 * way to return a result file. A repository
 * checkout (`{repository, ref, sha}`) returns its work through the fenced
 * publish of `workspace.ref`, so it needs no outbox (Dealer developer
 * attempts on a Mac).
 */
export function validateJobV2(job, { host = DEFAULT_HOST } = {}) {
  if (!isObject(job)) return resultOf(["job must be an object"]);
  if (isRetiredContractVersion(job.contractVersion)) {
    return resultOf(["contractVersion 1 is retired; send 2.0.0"]);
  }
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
      if (job.placement.host !== undefined && !["vps", "mac"].includes(job.placement.host)) {
        errors.push("placement.host must be one of vps, mac");
      }
      if (job.placement.remote !== undefined && typeof job.placement.remote !== "boolean") {
        errors.push("placement.remote must be a boolean when present");
      }
      // `host` is optional, but a placement must declare something: a host,
      // `remote: true` (run on any capable node), or both. An empty
      // placement (or `remote: false` with no host) declares nothing.
      if (job.placement.host === undefined && job.placement.remote !== true) {
        errors.push("placement must declare host, remote: true, or both");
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
    && job.outboxReturn === undefined
    && !isRepositoryCheckout(job.workspace)
    && ((isNonEmptyString(job.placement.host) && job.placement.host !== host)
      || (job.placement.remote === true && !isNonEmptyString(job.placement.host)))
  ) {
    errors.push("outboxReturn is required when a local-folder job may run off the dispatcher's host (placement.host is not the dispatcher's host, or placement.remote is true with no host)");
  }
  checkInputFilesV2(job, errors);
  if (job.resumeSessionId !== undefined && !isNonEmptyString(job.resumeSessionId)) {
    errors.push("resumeSessionId must be a non-empty string when present");
  }
  if (job.audit !== undefined && !isObject(job.audit)) {
    errors.push("audit must be an object when present");
  }
  return resultOf(errors);
}

// -- v2 -> internal stored job (expansion at the door) ------------------------

/**
 * Expand a validated v2 job into the stored job: the v2 fields as
 * submitted, with the workspace normalized to the stored form
 * (`{path, ref: "local"}` for a local folder, the checkout as-is).
 * Runner-known facts are never put on the stored job: the owner,
 * grant binding and account binding for the dispatcher record come
 * from the authenticated grant / principal (`ownerId`, `grant`) —
 * see `prepareJobSubmission`, which returns them beside the job.
 */
export function expandJobV2(job, { ownerId, grant, grantId, now = Date.now } = {}) {
  const expanded = {
    contractVersion: CONTRACT_VERSION,
    id: job.id,
    clientId: job.clientId,
    prompt: job.prompt,
    mode: job.mode,
    deckId: job.deckId,
    workspace: job.workspace?.repository !== undefined
      ? { ...structuredClone(job.workspace) }
      : { path: job.workspace.path, ref: "local" },
  };
  const model = firstNonEmptyString(job.model);
  if (model !== undefined) expanded.model = model;
  const effort = firstNonEmptyString(job.effort);
  if (effort !== undefined) expanded.effort = effort;
  if (job.outboxReturn !== undefined) expanded.outboxReturn = structuredClone(job.outboxReturn);
  // v2-only fields are carried on the stored job (validated by
  // validateJob/validateJobV2): result is stored only (enforcement is a
  // later ticket), audit is stored and never read.
  if (job.result !== undefined) expanded.result = structuredClone(job.result);
  if (job.placement !== undefined) expanded.placement = structuredClone(job.placement);
  if (job.audit !== undefined) expanded.audit = structuredClone(job.audit);
  if (job.resumeSessionId !== undefined) expanded.resumeSessionId = job.resumeSessionId;
  if (job.inputFiles !== undefined) expanded.inputFiles = structuredClone(job.inputFiles);
  if (job.wakeTarget !== undefined) expanded.wakeTarget = structuredClone(job.wakeTarget);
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
 * The one submit door — the only place a caller job enters Runner, and it
 * accepts only contract v2. A v1 job (`contractVersion` major 1) is
 * rejected with code `invalid_job` and the single message
 * `contractVersion 1 is retired; send 2.0.0`; nothing is stored. Applies
 * the grant and deck checks and returns the internal stored job plus the
 * resolved wake target. Pure: stores nothing, so `submit --dry-run` and
 * the dispatcher dry-run share it.
 */
export function prepareJobSubmission(job, { ownerId, grant, grantId, wakeTarget, now = Date.now, host = DEFAULT_HOST } = {}) {
  if (!isObject(job)) return doorFailure("validation", ["job must be an object"]);
  if (isRetiredContractVersion(job.contractVersion)) {
    return doorFailure(INVALID_JOB_CODE, ["contractVersion 1 is retired; send 2.0.0"]);
  }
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
    // Runner-known bindings for the dispatcher record columns — derived
    // from the authenticated grant (an in-process submit with no grant
    // object records the owner as the binding identity; production
    // submits always carry the grant rebuilt from the registry), never
    // stored on the job itself.
    ownerId,
    grantId: grant?.id ?? grantId ?? ownerId,
    accountId: isNonEmptyString(grant?.accountId) ? grant.accountId : ownerId,
    wakeTarget: wakeTarget !== undefined ? structuredClone(wakeTarget) : job.wakeTarget,
  };
}

/**
 * Grant/deck verdict for a v2 job when only a full grant object is known
 * (the typed client checks locally before sending): the mode scope must
 * be held and the deckId must be one of the grant's provisioned decks.
 * Returns the existing refusal messages, or [] when authorized.
 */
export function grantDeckErrorsForV2(job, grant, { now = Date.now } = {}) {
  const errors = [];
  errors.push(...validateGrant(grant, { now }).errors);
  const scope = requiredScopeForMode(job?.mode);
  if (scope !== null && Array.isArray(grant?.scopes) && !grant.scopes.includes(scope)) {
    errors.push(`grant is missing required scope: ${scope}`);
  }
  const boundDeckIds = grantDeckIds(grant);
  if (grantDeckEntries(grant).length > 0 && boundDeckIds.length === 0) {
    errors.push("grant deckIds must be deck UUIDs (deck names are not matched)");
  } else if (boundDeckIds.length > 0 && !boundDeckIds.includes(job?.deckId)) {
    errors.push("job.deckId must match the deck bound to the grant (one of its provisioned deckIds)");
  }
  return errors;
}
