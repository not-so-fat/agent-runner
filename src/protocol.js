// Versioned wire protocol for agent-runner consumers.
//
// Loading this module is side-effect free: it defines constants and pure
// helpers only. It opens no sockets, starts no timers and starts no service.

export const PROTOCOL_NAME = "agent-runner";
export const PROTOCOL_VERSION = "0.15.0";
export const PROTOCOL_ID = `${PROTOCOL_NAME}/${PROTOCOL_VERSION}`;

export const MESSAGE_TYPES = Object.freeze({
  JOB_REQUEST: "job.request",
  JOB_RESULT: "job.result",
  JOB_ERROR: "job.error",
  NODE_HELLO: "node.hello",
  NODE_HEARTBEAT: "node.heartbeat",
  DISPATCH_ASSIGN: "dispatch.assign",
  NODE_ENROL: "node.enrol",
  NODE_CLAIM: "node.claim",
  LEASE_FENCE: "lease.fence",
  EVENT_LOG: "event.log",
  EVENT_ARTIFACT: "event.artifact",
  EVENT_STATUS: "event.status",
  EVENT_TERMINAL: "event.terminal",
  ATTEMPT_SUBMIT: "attempt.submit",
  ATTEMPT_COMPLETE: "attempt.complete",
  GRANT_ISSUE: "grant.issue",
  GRANT_RENEW: "grant.renew",
  GRANT_REVOKE: "grant.revoke",
});

const KNOWN_TYPES = new Set(Object.values(MESSAGE_TYPES));

let counter = 0;

function nextId(idGenerator) {
  if (typeof idGenerator === "function") return idGenerator();
  counter += 1;
  return `msg-${counter}`;
}

/**
 * Create a protocol message.
 *
 * @param {string} type Message type, e.g. "job.request".
 * @param {object} [payload] Message payload.
 * @param {object} [options]
 * @param {() => number} [options.now] Clock, defaults to Date.now. Inject a
 *   fake clock in tests for deterministic timestamps.
 * @param {() => string} [options.idGenerator] Custom id generator.
 * @param {string} [options.id] Explicit id, overrides the generator.
 */
export function createMessage(type, payload = {}, options = {}) {
  if (typeof type !== "string" || type.length === 0) {
    throw new TypeError("message type must be a non-empty string");
  }
  const { now = Date.now, idGenerator, id } = options;
  return Object.freeze({
    protocol: PROTOCOL_NAME,
    version: PROTOCOL_VERSION,
    type,
    id: id ?? nextId(idGenerator),
    ts: now(),
    payload: payload ?? {},
  });
}

/** Whether `type` is one of the types defined by this protocol version. */
export function isKnownType(type) {
  return KNOWN_TYPES.has(type);
}

/**
 * Validate a message against this protocol version.
 * Returns `{ ok: true, errors: [] }` or `{ ok: false, errors: [...] }`.
 */
export function validateMessage(message) {
  if (message === null || typeof message !== "object") {
    return { ok: false, errors: ["message must be an object"] };
  }
  const errors = [];
  if (message.protocol !== PROTOCOL_NAME) {
    errors.push(`protocol must be ${PROTOCOL_NAME}`);
  }
  if (message.version !== PROTOCOL_VERSION) {
    errors.push(`version must be ${PROTOCOL_VERSION}`);
  }
  if (typeof message.type !== "string" || message.type.length === 0) {
    errors.push("type must be a non-empty string");
  }
  if (typeof message.id !== "string" || message.id.length === 0) {
    errors.push("id must be a non-empty string");
  }
  if (typeof message.ts !== "number" || !Number.isFinite(message.ts)) {
    errors.push("ts must be a finite number");
  }
  if (message.payload === undefined) {
    errors.push("payload is required");
  }
  return errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] };
}

/** Validate a message, throwing a TypeError when it does not conform. */
export function assertMessage(message) {
  const result = validateMessage(message);
  if (!result.ok) {
    throw new TypeError(`invalid protocol message: ${result.errors.join("; ")}`);
  }
  return message;
}

/** Frozen descriptor of this protocol version, for consumer negotiation. */
export const protocol = Object.freeze({
  name: PROTOCOL_NAME,
  version: PROTOCOL_VERSION,
  id: PROTOCOL_ID,
  messageTypes: MESSAGE_TYPES,
});

export default protocol;

// ---------------------------------------------------------------------------
// v1 contracts: job, grant, node, lease fence, sequenced events, attempts.
//
// Payloads carry `contractVersion` ("1.0.0"); only major 1 is understood by
// this build and any other major fails validation. The wire envelope stays
// at PROTOCOL_VERSION above. Grants and callbacks carry opaque references
// only — validators reject secret-bearing keys anywhere in a payload, so no
// reusable secret can ride in a contract object or a golden fixture.
// ---------------------------------------------------------------------------

export const CONTRACT_VERSION = "1.0.0";
export const CONTRACT_MAJOR = 1;
export const CONTRACT_ID = `${PROTOCOL_NAME}-contract/${CONTRACT_VERSION}`;

export const SCOPES = Object.freeze({
  JOB_READONLY: "job.readonly",
  JOB_EDIT: "job.edit",
  NODE_ENROL: "node.enrol",
  NODE_HEARTBEAT: "node.heartbeat",
  NODE_CLAIM: "node.claim",
  EVENTS_READ: "events.read",
  EVENTS_WRITE: "events.write",
  GRANT_ISSUE: "grant.issue",
  GRANT_RENEW: "grant.renew",
  GRANT_REVOKE: "grant.revoke",
});
export const GRANT_SCOPES = Object.freeze(Object.values(SCOPES));
const KNOWN_SCOPES = new Set(GRANT_SCOPES);

export const JOB_MODES = Object.freeze(["readonly", "edit"]);
export const JOB_STATUSES = Object.freeze([
  "queued",
  "running",
  "completed",
  "failed",
  "canceled",
  "lost",
]);
export const TERMINAL_JOB_STATUSES = Object.freeze([
  "completed",
  "failed",
  "canceled",
  "lost",
]);
export const EVENT_KINDS = Object.freeze(["log", "artifact", "status", "terminal"]);

const FORBIDDEN_SECRET_KEYS = new Set([
  "token",
  "secret",
  "password",
  "passwd",
  "authorization",
  "apikey",
  "api_key",
  "credential",
  "credentials",
  "privatekey",
  "private_key",
]);

/** Parse "1.2.3" into { major, minor, patch }; null when malformed. */
export function parseContractVersion(version) {
  if (typeof version !== "string") return null;
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
  if (!match) return null;
  return { major: Number(match[1]), minor: Number(match[2]), patch: Number(match[3]) };
}

/** True only for contract versions whose major this build understands. */
export function isSupportedContractVersion(version) {
  return parseContractVersion(version)?.major === CONTRACT_MAJOR;
}

/**
 * Effort values each launch runtime accepts, keyed by the runtime named
 * by `job.clientId`; `null` means the CLI has no effort flag (Cursor
 * takes effort inside the model string instead). This is the single
 * source the launch adapters (`src/adapters.js`) also build their
 * per-runtime pins from, so submit-time and launch-time validation
 * can never disagree.
 */
export const RUNTIME_EFFORTS = Object.freeze({
  claude: Object.freeze(["low", "medium", "high", "xhigh", "max"]),
  codex: Object.freeze(["minimal", "low", "medium", "high", "xhigh"]),
  cursor: null,
  muse: Object.freeze(["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"]),
});

// The stored job is the expanded v2 job (src/contract.js): only the
// caller-decided v2 fields plus the door-normalized workspace ref. Every
// Runner-known fact lives outside the job — owner, grant binding and the
// account binding in dispatcher record columns, the submission time in
// the record's created timestamp, the wake handle in its wake-target
// column — and the scope a mode needs is derived from `mode`, never
// stored on the job.
const JOB_REQUIRED_FIELDS = Object.freeze([
  "id", "clientId", "prompt", "mode", "deckId", "workspace",
]);
const JOB_OPTIONAL_FIELDS = Object.freeze([
  "model", "effort", "outboxReturn",
  "result", "placement", "audit", "resumeSessionId", "wakeTarget", "inputFiles",
  "requires",
]);
const JOB_FIELDS = Object.freeze([
  "contractVersion", ...JOB_REQUIRED_FIELDS, ...JOB_OPTIONAL_FIELDS,
]);
const KNOWN_JOB_FIELDS = new Set(JOB_FIELDS);

/** Published schema descriptors: required fields per internal contract object. */
export const SCHEMAS = Object.freeze({
  job: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: JOB_REQUIRED_FIELDS,
    optional: JOB_OPTIONAL_FIELDS,
    fields: JOB_FIELDS,
  }),
  grant: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze([
      "id", "subject", "scopes", "issuedAt", "expiresAt", "revokedAt",
      "status", "reference",
    ]),
  }),
  nodeEnrol: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze(["nodeId", "capabilities", "labels", "enrolledAt"]),
  }),
  nodeHeartbeat: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze(["nodeId", "ts", "runningJobIds"]),
  }),
  leaseFence: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze([
      "leaseId", "jobId", "nodeId", "fencingToken", "acquiredAt", "expiresAt",
    ]),
  }),
  claim: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze(["claimId", "nodeId", "jobId", "lease"]),
  }),
  event: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze([
      "eventId", "jobId", "attemptId", "nodeId", "seq", "ts",
      "fencingToken", "kind", "payload",
    ]),
  }),
  jobStatus: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze(["jobId", "status", "seq", "ts"]),
  }),
  attemptSubmit: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze([
      "attemptId", "jobId", "nodeId", "leaseId", "fencingToken", "submittedAt",
    ]),
  }),
  attemptCompletion: Object.freeze({
    contractVersion: CONTRACT_VERSION,
    required: Object.freeze([
      "attemptId", "jobId", "nodeId", "leaseId", "fencingToken", "status",
      "artifactRefs", "completedAt",
    ]),
  }),
});

// -- internal helpers --------------------------------------------------------

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isFiniteNumber = (v) => typeof v === "number" && Number.isFinite(v);
const isPositiveInt = (v) => Number.isInteger(v) && v >= 1;
const result = (errors) =>
  errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] };
const fail = (errors) => new TypeError(errors.join("; "));

function deepFreeze(value) {
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
  return value;
}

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

function checkContractVersion(obj, errors) {
  if (!isSupportedContractVersion(obj?.contractVersion)) {
    errors.push(
      `contractVersion must be a supported major ${CONTRACT_MAJOR} version, got ${JSON.stringify(obj?.contractVersion)}`,
    );
  }
}

function checkString(obj, field, errors) {
  if (!isNonEmptyString(obj[field])) errors.push(`${field} must be a non-empty string`);
}

function checkStringArray(value, field, errors) {
  if (!Array.isArray(value) || value.some((v) => !isNonEmptyString(v))) {
    errors.push(`${field} must be an array of non-empty strings`);
  }
}

/**
 * Validate an effort value for the runtime named by `clientId` (the
 * submit-time twin of the launch adapters' pin check): a runtime with
 * no effort flag, or a value outside that runtime's list, is a named
 * admission error here rather than a silent drop at launch. A
 * non-runtime (aliased) clientId is rejected the same way when an
 * effort pin is present: the launching node maps such a clientId to
 * its own configured default runtime — which admission cannot know and
 * which may be Cursor (no effort flag) or reject the value — so the
 * effective runtime cannot be determined before admission and the pin
 * must fail here, named, instead of after claim. Jobs without an
 * effort pin are unaffected: aliased clientIds still validate and the
 * node's default-runtime mapping still applies to them.
 */
function checkEffort(value, label, clientId, errors) {
  if (!isNonEmptyString(value)) {
    errors.push(`${label} must be a non-empty string when present`);
    return;
  }
  if (!isNonEmptyString(clientId) || !Object.hasOwn(RUNTIME_EFFORTS, clientId)) {
    errors.push(
      `${label} cannot be validated for clientId ${JSON.stringify(clientId ?? null)}: clientId does not name a launch runtime ` +
        `(expected one of ${Object.keys(RUNTIME_EFFORTS).join(", ")}), so the effective runtime cannot be determined ` +
        `and ${label} is unsupported for this clientId`,
    );
    return;
  }
  const supported = RUNTIME_EFFORTS[clientId];
  if (supported === null) {
    errors.push(`${clientId} has no effort flag; ${label} is unsupported for ${clientId} (encode effort in the model string)`);
  } else if (!supported.includes(value)) {
    errors.push(`${label} ${value} is not valid for ${clientId} (expected one of ${supported.join(", ")})`);
  }
}

const DECK_UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

/** True when `value` is a deck UUID (the only deck identifier a grant matches on). */
export function isDeckUUIDValue(value) {
  return typeof value === "string" && DECK_UUID_RE.test(value);
}

/**
 * Every deck entry a grant carries, unfiltered: the provisioned
 * `deckIds` when it is a valid non-empty list, else the legacy singleton
 * `[deckId]`, else `[]` (unbound). The binding always comes from the
 * grant record — trusted provisioning configuration — never from the
 * job being submitted.
 */
export function grantDeckEntries(grant) {
  if (!isObject(grant)) return [];
  if (
    Array.isArray(grant.deckIds) &&
    grant.deckIds.length > 0 &&
    grant.deckIds.every((v) => isNonEmptyString(v))
  ) {
    return [...grant.deckIds];
  }
  if (isNonEmptyString(grant.deckId)) return [grant.deckId];
  return [];
}

/**
 * The decks a grant is provisioned for, matched by UUID only: deck
 * *names* and any other non-UUID entries never match a job's `deckId`
 * (which must itself be a UUID). A grant whose deck list holds only
 * names therefore authorizes no deck.
 */
export function grantDeckIds(grant) {
  return grantDeckEntries(grant).filter((v) => DECK_UUID_RE.test(v));
}

function stamp(options) {
  return { now: options.now ?? Date.now, idGenerator: options.idGenerator, id: options.id };
}

function wrapMessage(type, payload, options) {
  const message = createMessage(type, payload, stamp(options));
  assertMessage(message);
  return message;
}

// -- job ---------------------------------------------------------------------

/** Scope a job mode requires: readonly -> job.readonly, edit -> job.edit. */
export function requiredScopeForMode(mode) {
  if (mode === "readonly") return SCOPES.JOB_READONLY;
  if (mode === "edit") return SCOPES.JOB_EDIT;
  return null;
}

// -- input files (NOT-1456) -----------------------------------------------------
//
// A v2 job may declare `inputFiles`: files the submitter staged with the
// dispatcher (`stageInputFile`) whose bytes a node later reads under its
// claim fence (`readInputFile`) and delivers into the checkout. The field
// is only a declaration of identity (path + SHA-256 + size); no bytes ever
// ride in the job itself.

/** Largest single input file, in bytes (100 MiB). */
export const INPUT_FILE_MAX_BYTES = 104857600;
/** Largest combined declared input-file size per job, in bytes (250 MiB). */
export const INPUT_FILES_MAX_TOTAL_BYTES = 262144000;
/** Largest raw byte count one staging/read call may carry (4 MiB). */
export const INPUT_FILE_CHUNK_BYTES = 4194304;
/**
 * Largest single outbox artifact (result or transcript) a node may
 * return, in bytes. The same bound as one input file: job files move
 * under one size rule in both directions.
 */
export const OUTBOX_ARTIFACT_MAX_BYTES = INPUT_FILE_MAX_BYTES;
/**
 * Largest raw byte count one outbox staging call may carry. A larger
 * artifact is sent as consecutive pieces (`offset`), exactly like an
 * input file, so no file is bounded by the size of one transport
 * message.
 */
export const OUTBOX_ARTIFACT_CHUNK_BYTES = INPUT_FILE_CHUNK_BYTES;
/** How long a staged-but-unbound input file is kept, in milliseconds (24h). */
export const INPUT_FILE_TTL_MS = 24 * 3600_000;

const INPUT_FILE_SEGMENT_RE = /^[A-Za-z0-9._-]+$/;
const INPUT_FILE_SHA256_RE = /^[0-9a-f]{64}$/;

/**
 * Validate a job's `inputFiles` declaration. Returns error strings (empty
 * when valid), every one naming `inputFiles`. `localWorkspace` marks a
 * `{path}` workspace, with which input files are refused outright.
 */
export function inputFilesErrors(inputFiles, { localWorkspace = false } = {}) {
  if (inputFiles === undefined) return [];
  const errors = [];
  if (!Array.isArray(inputFiles)) {
    return ["inputFiles must be an array of {path, sha256, sizeBytes} objects"];
  }
  if (localWorkspace) {
    errors.push("inputFiles is not allowed with a {path} workspace (inputFiles requires a repository checkout workspace)");
  }
  const seenPaths = new Set();
  let totalBytes = 0;
  inputFiles.forEach((entry, index) => {
    const label = `inputFiles[${index}]`;
    if (!isObject(entry)) {
      errors.push(`${label} must be an object ({path, sha256, sizeBytes})`);
      return;
    }
    for (const field of Object.keys(entry)) {
      if (!["path", "sha256", "sizeBytes"].includes(field)) {
        errors.push(`${label} has unknown field: ${field} (inputFiles entries carry only path, sha256, sizeBytes)`);
      }
    }
    for (const field of ["path", "sha256", "sizeBytes"]) {
      if (!(field in entry)) errors.push(`${label}.${field} is required`);
    }
    if ("path" in entry) {
      const path = entry.path;
      if (!isNonEmptyString(path)) {
        errors.push(`inputFiles[${index}].path must be a non-empty string`);
      } else {
        if (path.startsWith("/") || path.endsWith("/") || path.includes("\\") || path.includes("\0")) {
          errors.push(`inputFiles[${index}].path must be a relative POSIX path: ${JSON.stringify(path)}`);
        }
        const segments = path.split("/");
        segments.forEach((segment, segmentIndex) => {
          if (!INPUT_FILE_SEGMENT_RE.test(segment)) {
            errors.push(`inputFiles[${index}].path segment ${JSON.stringify(segment)} must match ^[A-Za-z0-9._-]+$`);
          } else if (segment === "." || segment === "..") {
            errors.push(`inputFiles[${index}].path must not contain a ${segment} segment: ${JSON.stringify(path)}`);
          }
        });
        if (segments[0] === ".git") {
          errors.push(`inputFiles[${index}].path must not start with a .git segment: ${JSON.stringify(path)}`);
        }
        if (seenPaths.has(path)) {
          errors.push(`inputFiles[${index}].path duplicates an earlier inputFiles path: ${JSON.stringify(path)}`);
        } else {
          seenPaths.add(path);
        }
      }
    }
    if ("sha256" in entry && (typeof entry.sha256 !== "string" || !INPUT_FILE_SHA256_RE.test(entry.sha256))) {
      errors.push(`inputFiles[${index}].sha256 must be 64 lower-case hex characters`);
    }
    if ("sizeBytes" in entry) {
      if (!Number.isInteger(entry.sizeBytes) || entry.sizeBytes < 1 || entry.sizeBytes > INPUT_FILE_MAX_BYTES) {
        errors.push(`inputFiles[${index}].sizeBytes must be an integer from 1 to ${INPUT_FILE_MAX_BYTES}`);
      } else {
        totalBytes += entry.sizeBytes;
      }
    }
  });
  if (totalBytes > INPUT_FILES_MAX_TOTAL_BYTES) {
    errors.push(`inputFiles total sizeBytes ${totalBytes} exceeds the ${INPUT_FILES_MAX_TOTAL_BYTES}-byte limit`);
  }
  return errors;
}

// -- job requirements (NOT-1820) ----------------------------------------------
//
// A v2 job may declare `requires`: capability strings a node must offer
// before it may claim the job (the same strings node discovery advertises
// via `capabilityStringsForView`). The pilot vector is `tool:browser` —
// the node-local browser MCP server from the worker-MCP file (see
// src/adapters.js). Unknown requirements are refused at the submit door
// by name, so a typo can never queue silently on a node lacking it.

/** Capability string a job declares to require the node's browser MCP server. */
export const JOB_REQUIREMENT_BROWSER = "tool:browser";
/**
 * Measured capability strings a job may require (NOT-1834): the node-report
 * v2 capability names except `browser`, which jobs name by its preserved
 * NOT-1820 string `tool:browser`. A node satisfies one only with a measured
 * fact (a conforming v2 profile offering the capability) — see
 * `measuredCapabilityNames` in src/adapters.js and check 1c in
 * src/eligibility.js.
 */
export const JOB_REQUIREMENT_MEASURED = Object.freeze(["os", "arch", "container", "xcode"]);
/** Every requirement string a job may declare. */
export const JOB_REQUIREMENTS = Object.freeze([JOB_REQUIREMENT_BROWSER, ...JOB_REQUIREMENT_MEASURED]);
const KNOWN_JOB_REQUIREMENTS = new Set(JOB_REQUIREMENTS);

/**
 * Validate a job's `requires` declaration. Returns error strings (empty
 * when valid), every one naming `requires` (and the offending value).
 */
export function jobRequiresErrors(requires) {
  if (requires === undefined) return [];
  const errors = [];
  if (!Array.isArray(requires)) {
    return [`requires must be an array of requirement strings (known: ${JOB_REQUIREMENTS.join(", ")})`];
  }
  if (requires.length === 0) {
    errors.push(`requires must name at least one requirement when present (known: ${JOB_REQUIREMENTS.join(", ")})`);
  }
  const seen = new Set();
  requires.forEach((entry, index) => {
    if (!isNonEmptyString(entry)) {
      errors.push(`requires[${index}] must be a non-empty string (known: ${JOB_REQUIREMENTS.join(", ")})`);
    } else if (!KNOWN_JOB_REQUIREMENTS.has(entry)) {
      errors.push(`requires[${index}] ${JSON.stringify(entry)} is not a known requirement (known: ${JOB_REQUIREMENTS.join(", ")})`);
    } else if (seen.has(entry)) {
      errors.push(`requires[${index}] duplicates an earlier requirement: ${JSON.stringify(entry)}`);
    }
    if (typeof entry === "string") seen.add(entry);
  });
  return errors;
}

export function validateJob(job) {
  if (!isObject(job)) return result(["job must be an object"]);
  const errors = [];
  checkContractVersion(job, errors);
  collectSecretKeys(job, "job", errors);
  // The stored job schema is closed: an unknown top-level field is
  // rejected by name (a typo must not queue a job whose setting is
  // silently ignored). Runner-known facts (owner, grant binding,
  // account, submission time, wake handle) are never job fields — the
  // dispatcher record carries them — and the scope a mode needs is
  // derived from `mode` (see requiredScopeForMode), never stored.
  for (const field of Object.keys(job)) {
    if (!KNOWN_JOB_FIELDS.has(field)) {
      errors.push(`unknown top-level job field: ${field}`);
    }
  }
  for (const field of ["id", "clientId", "prompt", "deckId"]) {
    checkString(job, field, errors);
  }
  if (!JOB_MODES.includes(job.mode)) {
    errors.push(`mode must be one of ${JOB_MODES.join(", ")}`);
  }
  if (!isObject(job.workspace) || !isNonEmptyString(job.workspace.ref)) {
    errors.push("workspace must be an object with a non-empty ref");
  } else if (job.workspace.path !== undefined && !isNonEmptyString(job.workspace.path)) {
    errors.push("workspace.path must be a non-empty string when present");
  }
  // Optional launch pins carried on the job itself: `model` is passed
  // verbatim to the runtime CLI and `effort` becomes that CLI's effort
  // pin at launch (see src/node.js). Both are validated here, against
  // the runtime named by clientId, so an unsupported effort fails at
  // submit instead of silently vanishing at launch.
  if (job.model !== undefined && !isNonEmptyString(job.model)) {
    errors.push("model must be a non-empty string when present");
  }
  if (job.effort !== undefined) checkEffort(job.effort, "effort", job.clientId, errors);
  // v2 fields carried on an expanded internal job (see src/contract.js):
  // validated with the same shapes the v2 validator enforces, so a stored
  // job never carries a malformed result/placement/audit/resumeSessionId.
  if (job.result !== undefined) {
    if (!isObject(job.result)) {
      errors.push("result must be an object ({path}) when present");
    } else if (!isNonEmptyString(job.result.path)) {
      errors.push("result.path must be a non-empty string when present");
    }
  }
  if (job.placement !== undefined) {
    if (!isObject(job.placement)) {
      errors.push("placement must be an object ({host, remote, node}) when present");
    } else {
      if (job.placement.host !== undefined && !["vps", "mac"].includes(job.placement.host)) {
        errors.push("placement.host must be one of vps, mac when present");
      }
      if (job.placement.remote !== undefined && typeof job.placement.remote !== "boolean") {
        errors.push("placement.remote must be a boolean when present");
      }
      if (job.placement.node !== undefined && !isNonEmptyString(job.placement.node)) {
        errors.push("placement.node must be a non-empty string when present");
      }
      if (job.placement.host === undefined && job.placement.remote !== true && !isNonEmptyString(job.placement.node)) {
        errors.push("placement must declare host, remote: true, node, or both");
      }
    }
  }
  if (job.audit !== undefined && !isObject(job.audit)) {
    errors.push("audit must be an object when present");
  }
  if (job.resumeSessionId !== undefined && !isNonEmptyString(job.resumeSessionId)) {
    errors.push("resumeSessionId must be a non-empty string when present");
  }
  if (
    job.wakeTarget !== undefined
    && !(isNonEmptyString(job.wakeTarget) || isObject(job.wakeTarget))
  ) {
    errors.push("wakeTarget must be a non-empty string or an opaque object when present");
  }
  // Optional portable outbox return (private/outbox.js, wired through the
  // production node path in src/service.js). Absent = ordinary job: the
  // legacy completion path is unchanged. When present it declares, on
  // the job itself, (a) `destination`: the logical VPS destination name
  // the result must be delivered to — resolved to a filesystem path
  // only on the VPS, never supplied as a raw path by the node — and
  // (b) `resultFileName`: the exact result-file name (a safe relative
  // path, no absolute prefix and no `..` segment) the worker reads
  // under its workspace root. Both are validated here so a traversal
  // declaration is rejected at submit, before any claim or write.
  if (job.outboxReturn !== undefined) {
    if (!isObject(job.outboxReturn)) {
      errors.push("outboxReturn must be an object when present");
    } else {
      const { destination, resultFileName } = job.outboxReturn;
      if (
        destination !== undefined &&
        (!isNonEmptyString(destination) || !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(destination) || destination.includes(".."))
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
  errors.push(...inputFilesErrors(job.inputFiles, {
    localWorkspace: isObject(job.workspace) && job.workspace.repository === undefined,
  }));
  errors.push(...jobRequiresErrors(job.requires));
  return result(errors);
}

/** Validate a stored job against a grant: grant valid now, mode scope held, deck bound. */
export function validateJobForGrant(job, grant, { now = Date.now } = {}) {
  const errors = [];
  errors.push(...validateJob(job).errors);
  errors.push(...validateGrant(grant, { now }).errors);
  // The scope a job needs is derived from its mode, never stored on the
  // job; the grant binding itself lives on the dispatcher record, not
  // the job, so there is no job-side grant reference to compare here.
  if (isObject(job) && isObject(grant)) {
    const modeScope = requiredScopeForMode(job.mode);
    if (modeScope && Array.isArray(grant.scopes) && !grant.scopes.includes(modeScope)) {
      errors.push(`grant is missing required scope: ${modeScope}`);
    }
  }
  // A grant provisioned with a deck binding (every leader grant) authorizes
  // only jobs for one of its provisioned decks — the leader's own deck
  // first, then any owner-approved worker decks in `deckIds` (a legacy
  // `deckId` normalizes to a singleton). The binding comes from trusted
  // provisioning configuration, never from the job being submitted.
  if (isObject(job) && isObject(grant)) {
    const boundDeckIds = grantDeckIds(grant);
    if (grantDeckEntries(grant).length > 0 && boundDeckIds.length === 0) {
      errors.push("grant deckIds must be deck UUIDs (deck names are not matched)");
    } else if (boundDeckIds.length > 0 && !boundDeckIds.includes(job.deckId)) {
      errors.push("job.deckId must match the deck bound to the grant (one of its provisioned deckIds)");
    }
  }
  return result(errors);
}

/** Strip obsolete fields without mutating submissions from older clients. */
export function cleanJob(fields) {
  const job = structuredClone(fields);
  delete job.weight;
  return job;
}

/** Build a validated, frozen stored job. Throws TypeError when invalid. */
export function createJob(fields, { now = Date.now } = {}) {
  const job = cleanJob(fields ?? {});
  job.contractVersion = CONTRACT_VERSION;
  if (isObject(job.workspace) && job.workspace.ref === undefined && job.workspace.path !== undefined) {
    job.workspace.ref = "local";
  }
  const check = validateJob(job);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid job: ${e}`));
  return deepFreeze(job);
}

/** Wrap a stored job in a `job.request` message. Throws TypeError when invalid. */
export function createJobMessage(job, options = {}) {
  const check = validateJob(job);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid job: ${e}`));
  return wrapMessage(MESSAGE_TYPES.JOB_REQUEST, job, options);
}

// -- grant -------------------------------------------------------------------

/**
 * Validate grant shape only: every required field, known scopes, contract
 * version and status/revokedAt consistency. Independent of the current
 * time and of whether the grant is active or revoked, so a well-formed
 * grant in either state passes. Use validateGrant to also enforce expiry
 * and revocation at a point in time.
 */
export function validateGrantShape(grant) {
  if (!isObject(grant)) return result(["grant must be an object"]);
  const errors = [];
  checkContractVersion(grant, errors);
  collectSecretKeys(grant, "grant", errors);
  checkString(grant, "id", errors);
  checkString(grant, "reference", errors);
  if (!isObject(grant.subject) || !isNonEmptyString(grant.subject.id)) {
    errors.push("subject must be an object with a non-empty id");
  } else if (grant.subject.kind !== undefined && !isNonEmptyString(grant.subject.kind)) {
    errors.push("subject.kind must be a non-empty string when present");
  }
  // Optional deck binding on ordinary grants; leader grants must carry one
  // (see createLeaderGrant) so their edit capability cannot be aimed at an
  // arbitrary deck. The binding is trusted provisioning configuration:
  // `deckIds`, when present, is the non-empty list of provisioned decks
  // (the leader's own deck first, then owner-approved workers); a legacy
  // `deckId` alone normalizes to a singleton list.
  if (grant.deckId !== undefined && !isNonEmptyString(grant.deckId)) {
    errors.push("deckId must be a non-empty string when present");
  }
  if (grant.deckIds !== undefined) {
    if (
      !Array.isArray(grant.deckIds) ||
      grant.deckIds.length === 0 ||
      grant.deckIds.some((v) => !isNonEmptyString(v))
    ) {
      errors.push("deckIds must be a non-empty array of non-empty strings when present");
    }
  }
  // Optional managed-grant caller binding (NOT-1485): the caller deck this
  // grant was provisioned for, recorded at provisioning from trusted
  // configuration (never from a submitted job). The dispatcher derives
  // the shared worker-deck policy caller from it. Standalone grants
  // carry no binding and keep legacy grant-membership behaviour.
  if (grant.callerDeckId !== undefined) {
    if (!isNonEmptyString(grant.callerDeckId) || !DECK_UUID_RE.test(grant.callerDeckId)) {
      errors.push("callerDeckId must be a deck UUID when present");
    }
  }
  if (grant.callerName !== undefined && !isNonEmptyString(grant.callerName)) {
    errors.push("callerName must be a non-empty string when present");
  }
  if (grant.subject?.kind === "leader" && grantDeckIds(grant).length === 0) {
    errors.push(
      "deckId must be a non-empty string for a leader grant (the leader's provisioned deck) " +
        "or deckIds must be a non-empty array of non-empty strings for a leader grant " +
        "(provisioned decks, first the leader's own, then owner-approved workers)",
    );
  }
  if (!Array.isArray(grant.scopes) || grant.scopes.length === 0) {
    errors.push("scopes must be a non-empty array (absent scope fails validation)");
  } else {
    checkStringArray(grant.scopes, "scopes", errors);
    for (const scope of grant.scopes) {
      if (!KNOWN_SCOPES.has(scope)) errors.push(`unknown scope: ${scope}`);
    }
  }
  if (!isFiniteNumber(grant.issuedAt)) errors.push("issuedAt must be a finite number");
  if (!isFiniteNumber(grant.expiresAt)) {
    errors.push("expiresAt must be a finite number");
  } else if (isFiniteNumber(grant.issuedAt) && grant.expiresAt <= grant.issuedAt) {
    errors.push("expiresAt must be after issuedAt");
  }
  if (!["active", "revoked"].includes(grant.status)) {
    errors.push("status must be active or revoked");
  }
  if (!("revokedAt" in grant)) {
    errors.push("revokedAt is required (null while active, a finite number when revoked)");
  } else if (grant.status === "revoked" && !isFiniteNumber(grant.revokedAt)) {
    errors.push("revokedAt must be a finite number when status is revoked");
  } else if (grant.status === "active" && grant.revokedAt !== null) {
    errors.push("revokedAt must be null while status is active");
  }
  return result(errors);
}

export function validateGrant(grant, { now = Date.now } = {}) {
  const errors = [...validateGrantShape(grant).errors];
  const at = now();
  if (isFiniteNumber(grant?.expiresAt) && at >= grant.expiresAt) {
    errors.push("grant is expired");
  }
  if (grant?.status === "revoked") errors.push("grant is revoked");
  return result(errors);
}

/** Validate a grant and that it holds `scope`, at virtual time `now`. */
export function validateGrantForScope(grant, scope, { now = Date.now } = {}) {
  const errors = [...validateGrant(grant, { now }).errors];
  if (!KNOWN_SCOPES.has(scope)) {
    errors.push(`unknown scope: ${scope}`);
  } else if (!Array.isArray(grant?.scopes) || !grant.scopes.includes(scope)) {
    errors.push(`grant is missing required scope: ${scope}`);
  }
  return result(errors);
}

/** Build a validated, frozen v1 grant. Throws TypeError when invalid. */
export function createGrant(fields, { now = Date.now } = {}) {
  const grant = structuredClone(fields ?? {});
  grant.contractVersion = CONTRACT_VERSION;
  grant.issuedAt = grant.issuedAt ?? now();
  grant.status = grant.status ?? "active";
  grant.revokedAt = grant.revokedAt ?? null;
  const check = validateGrant(grant, { now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid grant: ${e}`));
  return deepFreeze(grant);
}

/**
 * Renew a grant to a later expiry. Returns a new grant; input is untouched.
 * Throws TypeError when the grant is malformed, revoked, or the new expiry
 * is not in the future and after the current one. The result is re-checked
 * against the grant shape before it is returned.
 */
export function renewGrant(grant, { expiresAt, now = Date.now } = {}) {
  const errors = [...validateGrantShape(grant).errors];
  if (isObject(grant) && grant.status === "revoked") errors.push("cannot renew a revoked grant");
  if (!isFiniteNumber(expiresAt)) errors.push("expiresAt must be a finite number");
  else if (expiresAt <= now()) errors.push("expiresAt must be in the future");
  else if (isFiniteNumber(grant?.expiresAt) && expiresAt <= grant.expiresAt) {
    errors.push("expiresAt must be after the current expiresAt");
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid grant renewal: ${e}`));
  const renewed = { ...structuredClone(grant), expiresAt, status: "active", revokedAt: null };
  const check = validateGrantShape(renewed);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid grant renewal: ${e}`));
  return deepFreeze(renewed);
}

/**
 * Revoke a grant. Returns a new frozen grant; input is untouched. Throws
 * TypeError when the grant is malformed or already revoked. The result is
 * re-checked against the grant shape before it is returned.
 */
export function revokeGrant(grant, { reason, now = Date.now } = {}) {
  const errors = [...validateGrantShape(grant).errors];
  if (isObject(grant) && grant.status === "revoked") errors.push("cannot revoke a revoked grant");
  if (reason !== undefined && !isNonEmptyString(reason)) {
    errors.push("reason must be a non-empty string when present");
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid grant revocation: ${e}`));
  const revoked = structuredClone(grant);
  revoked.status = "revoked";
  revoked.revokedAt = now();
  if (reason !== undefined) revoked.revokeReason = reason;
  const check = validateGrantShape(revoked);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid grant revocation: ${e}`));
  return deepFreeze(revoked);
}

function grantMessage(type, grant, options, verb) {
  if (!isObject(grant)) throw new TypeError(`invalid grant ${verb}: grant must be an object`);
  // Complete shape first, then the state the operation publishes: issue
  // and renew carry an active grant, revoke carries the revoked grant.
  // Expiry at a point in time stays validateGrant's concern.
  const errors = [...validateGrantShape(grant).errors];
  const expectedStatus = verb === "revoke" ? "revoked" : "active";
  if (grant.status !== expectedStatus) {
    errors.push(
      `grant ${verb} requires a ${expectedStatus} grant (status must be ${expectedStatus}), got ${JSON.stringify(grant.status ?? null)}`,
    );
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid grant ${verb}: ${e}`));
  return wrapMessage(type, grant, options);
}

/** Wrap a grant in a `grant.issue` message. */
export function createGrantIssueMessage(grant, options = {}) {
  return grantMessage(MESSAGE_TYPES.GRANT_ISSUE, grant, options, "issue");
}

/** Wrap a grant in a `grant.renew` message. */
export function createGrantRenewMessage(grant, options = {}) {
  return grantMessage(MESSAGE_TYPES.GRANT_RENEW, grant, options, "renew");
}

/** Wrap a revoked grant in a `grant.revoke` message. */
export function createGrantRevokeMessage(grant, options = {}) {
  return grantMessage(MESSAGE_TYPES.GRANT_REVOKE, grant, options, "revoke");
}

// -- leader grants: one scoped grant per configured leader -------------------
//
// A leader owner id is `leader:<name>`. Its grant is distinct per leader:
// id `grant-leader-<name>-edit-1`, subject `{ kind: "leader", id:
// "leader:<name>" }`, scopes exactly `[job.edit, job.readonly]` and a
// `deckIds` binding listing the decks this leader may submit to: its own
// deck first, then any owner-approved worker decks (a legacy `deckId`
// normalizes to a singleton list and is kept as the first entry's
// short-hand, so the grant authorizes edit and readonly jobs for those decks only;
// `validateJobForGrant` and the Runner authentication path reject any
// other `job.deckId`). The binding
// is trusted operator configuration supplied at provisioning time; it is
// never copied from a caller-supplied job at submit time. The opaque
// `reference` is provisioned by the operator out of band and is never
// derived from the leader name; provisioning a grant here only builds the
// record, it does not register it with any Runner. Registration stays an
// explicit operator step (for the fixture transport, the `additionalGrants`
// seed), and revoking one leader's grant (see `revokeGrant`) leaves every
// other leader's grant untouched.

export const LEADER_OWNER_PREFIX = "leader:";

const LEADER_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

function leaderNameErrors(name) {
  if (!isNonEmptyString(name)) return ["leader name must be a non-empty string"];
  if (name.length > 64 || !LEADER_NAME_RE.test(name)) {
    return ["leader name must be 1-64 characters of letters, digits, '-' or '_' starting with a letter or digit"];
  }
  return [];
}

/** Owner id for a leader name: `leader:<name>`. Throws TypeError when invalid. */
export function leaderOwnerId(name) {
  const errors = leaderNameErrors(name);
  if (errors.length > 0) throw fail(errors.map((e) => `invalid leader name: ${e}`));
  return `${LEADER_OWNER_PREFIX}${name}`;
}

/** Grant id for a leader name: `grant-leader-<name>-edit-1`. Throws TypeError when invalid. */
export function leaderGrantId(name) {
  const errors = leaderNameErrors(name);
  if (errors.length > 0) throw fail(errors.map((e) => `invalid leader name: ${e}`));
  return `grant-leader-${name}-edit-1`;
}

/**
 * Provision the scoped Runner grant for one explicitly configured leader.
 * `reference` is the operator-provisioned opaque credential bound to the
 * grant (required, never derived from the name), and `deckIds` is the
 * non-empty list of decks this leader may submit to (required trusted
 * configuration, never taken from a submitted job): the leader's own
 * deck first, followed by any owner-approved worker decks. A legacy
 * `deckId` is accepted instead and normalizes to the singleton list
 * `[deckId]`; the resulting grant carries both `deckIds` (authoritative)
 * and `deckId` (its first entry, the leader's own deck) so legacy
 * readers keep working. The grant authorizes edit and readonly jobs for those decks
 * only. Expiry
 * defaults to one hour after issue, mirroring the golden deck grants.
 * Throws TypeError when the leader name or grant fields are invalid.
 * Returns a new frozen grant; independent revocation uses `revokeGrant`
 * on the result.
 */
export function createLeaderGrant(name, { reference, deckId, deckIds, callerDeckId, callerName, expiresAt, issuedAt, now = Date.now } = {}) {
  const errors = [...leaderNameErrors(name)];
  if (!isNonEmptyString(reference)) {
    errors.push("reference must be a non-empty string (provisioned out of band, never derived from the leader name)");
  }
  let normalizedDeckIds;
  if (deckIds !== undefined) {
    if (
      !Array.isArray(deckIds) ||
      deckIds.length === 0 ||
      deckIds.some((v) => !isNonEmptyString(v))
    ) {
      errors.push("deckIds must be a non-empty array of non-empty strings (the leader's provisioned decks from trusted provisioning configuration, never from a submitted job)");
    } else {
      normalizedDeckIds = [...deckIds];
    }
  } else if (isNonEmptyString(deckId)) {
    normalizedDeckIds = [deckId];
  } else {
    errors.push("deckId must be a non-empty string (the leader's deck from trusted provisioning configuration, never from a submitted job) or deckIds must be a non-empty array of non-empty strings (provisioned decks, first the leader's own, then owner-approved workers)");
  }
  if (deckId !== undefined && !isNonEmptyString(deckId)) {
    errors.push("deckId must be a non-empty string when present (the leader's provisioned deck from trusted provisioning configuration, never from a submitted job)");
  }
  if (callerDeckId !== undefined && (!isNonEmptyString(callerDeckId) || !DECK_UUID_RE.test(callerDeckId))) {
    errors.push("callerDeckId must be a deck UUID when present (the caller deck recorded at trusted provisioning, never from a submitted job)");
  }
  if (callerName !== undefined && !isNonEmptyString(callerName)) {
    errors.push("callerName must be a non-empty string when present");
  }
  const at = now();
  const issued = issuedAt ?? at;
  if (!isFiniteNumber(issued)) errors.push("issuedAt must be a finite number");
  const expires = expiresAt ?? (isFiniteNumber(issued) ? issued + 3_600_000 : undefined);
  if (!isFiniteNumber(expires)) errors.push("expiresAt must be a finite number");
  if (errors.length > 0) throw fail(errors.map((e) => `invalid leader grant: ${e}`));
  const grant = {
    contractVersion: CONTRACT_VERSION,
    id: leaderGrantId(name),
    subject: { kind: "leader", id: leaderOwnerId(name) },
    deckId: normalizedDeckIds[0],
    deckIds: normalizedDeckIds,
    ...(callerDeckId !== undefined ? { callerDeckId, ...(callerName !== undefined ? { callerName } : {}) } : {}),
    scopes: [SCOPES.JOB_EDIT, SCOPES.JOB_READONLY],
    issuedAt: issued,
    expiresAt: expires,
    revokedAt: null,
    status: "active",
    reference,
  };
  const check = validateGrant(grant, { now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid leader grant: ${e}`));
  return deepFreeze(grant);
}

// -- node: capacity, enrol, heartbeat, lease fence, claim --------------------

/**
 * Node kinds supported by this build: local VPS pull nodes (the default)
 * and tailnet Mac pull nodes, which enrol and claim only through the
 * authenticated tailnet transport (see private/tailnet.js). Eligibility
 * admits Mac nodes only for explicitly remote-opted-in work on their
 * host. Any other kind fails validation.
 */
export const NODE_KINDS = Object.freeze(["local-vps", "tailnet-mac"]);
export const DEFAULT_NODE_KIND = "local-vps";
/** Remote Mac pull-node kind reached over the authenticated tailnet transport. */
export const TAILNET_NODE_KIND = "tailnet-mac";

function checkLabels(labels, errors) {
  if (labels === undefined) return;
  if (!isObject(labels)) {
    errors.push("labels must be an object");
    return;
  }
  for (const [key, value] of Object.entries(labels)) {
    if (!isNonEmptyString(key) || typeof value !== "string") {
      errors.push("labels values must be strings");
      return;
    }
  }
}

/**
 * Optional pull-node snapshot fields shared by enrol and heartbeat:
 * OS, labels, free CPU/RAM/slots, load and CLI login/account. Each field
 * is validated only when present, so pre-existing enrol/heartbeat
 * payloads without them stay valid.
 */
function checkNodeSnapshotFields(obj, errors) {
  if (obj.os !== undefined && !isNonEmptyString(obj.os)) {
    errors.push("os must be a non-empty string when present");
  }
  checkLabels(obj.labels, errors);
  if (obj.freeCpu !== undefined && (!isFiniteNumber(obj.freeCpu) || obj.freeCpu < 0)) {
    errors.push("freeCpu must be a non-negative finite number when present");
  }
  if (obj.freeRamMb !== undefined && (!isFiniteNumber(obj.freeRamMb) || obj.freeRamMb < 0)) {
    errors.push("freeRamMb must be a non-negative finite number when present");
  }
  if (obj.freeSlots !== undefined && (!Number.isInteger(obj.freeSlots) || obj.freeSlots < 0)) {
    errors.push("freeSlots must be a non-negative integer when present");
  }
  if (obj.load !== undefined && (!isFiniteNumber(obj.load) || obj.load < 0)) {
    errors.push("load must be a non-negative finite number when present");
  }
  if (obj.cliLogin !== undefined && !isNonEmptyString(obj.cliLogin)) {
    errors.push("cliLogin must be a non-empty string when present");
  }
  if (obj.cliAccount !== undefined && !isNonEmptyString(obj.cliAccount)) {
    errors.push("cliAccount must be a non-empty string when present");
  }
  if (obj.runnerVersion !== undefined && obj.runnerVersion !== null && !isNonEmptyString(obj.runnerVersion)) {
    errors.push("runnerVersion must be a non-empty string or null when present");
  }
  // Headroom sample (runner.fleet.headroom.v1, NOT-1728): shape-only
  // here (object or null); the contract fields/units are validated
  // and projected by src/headroom.js before storage.
  if (obj.headroom !== undefined && obj.headroom !== null && !isObject(obj.headroom)) {
    errors.push("headroom must be an object or null when present");
  }
  // Runtime capability view: booleans/provider names only (binary/auth/
  // available per client, meta source name). Shape-only here; the
  // allowlist sanitization happens before storage in jobs.js/adapters.js.
  if (obj.runtimeCapabilities !== undefined && obj.runtimeCapabilities !== null) {
    if (!isObject(obj.runtimeCapabilities)) {
      errors.push("runtimeCapabilities must be an object when present");
    } else {
      const view = obj.runtimeCapabilities;
      if (view.clients !== undefined && !isObject(view.clients)) {
        errors.push("runtimeCapabilities.clients must be an object when present");
      }
      if (isObject(view.clients)) {
        for (const [runtime, client] of Object.entries(view.clients)) {
          if (!isObject(client)) {
            errors.push(`runtimeCapabilities.clients.${runtime} must be an object`);
            continue;
          }
          for (const field of ["binary", "auth", "available"]) {
            if (client[field] !== undefined && typeof client[field] !== "boolean") {
              errors.push(`runtimeCapabilities.clients.${runtime}.${field} must be a boolean when present`);
            }
          }
          if (client.state !== undefined && !["yes", "no", "unknown"].includes(client.state)) {
            errors.push(`runtimeCapabilities.clients.${runtime}.state must be one of yes, no, unknown when present`);
          }
          if (client.cappedUntil !== undefined && client.cappedUntil !== null && !isFiniteNumber(client.cappedUntil)) {
            errors.push(`runtimeCapabilities.clients.${runtime}.cappedUntil must be a finite number when present`);
          }
          // Login-bound caps (NOT-1541): the current-login fingerprint
          // and the cap's login/node are plain strings when present
          // (the safe hash shape is enforced again by the sanitizer).
          for (const field of ["capLogin", "loginFingerprint", "capNodeId"]) {
            if (client[field] !== undefined && client[field] !== null && !isNonEmptyString(client[field])) {
              errors.push(`runtimeCapabilities.clients.${runtime}.${field} must be a non-empty string when present`);
            }
          }
          if (client.reason !== undefined && !(typeof client.reason === "string" && client.reason.length > 0)) {
            errors.push(`runtimeCapabilities.clients.${runtime}.reason must be a non-empty string when present`);
          }
          // Normalized tool version (NOT-1833): a version token or null;
          // the allowlist sanitizer re-derives the token before storage.
          if (client.version !== undefined && client.version !== null
            && !(typeof client.version === "string" && client.version.length > 0)) {
            errors.push(`runtimeCapabilities.clients.${runtime}.version must be a non-empty string or null when present`);
          }
          if (client.provider !== undefined && client.provider !== null && !isNonEmptyString(client.provider)) {
            errors.push(`runtimeCapabilities.clients.${runtime}.provider must be a non-empty string or null when present`);
          }
          if (client.providers !== undefined
            && (!Array.isArray(client.providers) || client.providers.some((p) => !isNonEmptyString(p)))) {
            errors.push(`runtimeCapabilities.clients.${runtime}.providers must be an array of provider names when present`);
          }
        }
      }
      if (view.meta !== undefined) {
        if (!isObject(view.meta)) {
          errors.push("runtimeCapabilities.meta must be an object when present");
        } else {
          if (view.meta.available !== undefined && typeof view.meta.available !== "boolean") {
            errors.push("runtimeCapabilities.meta.available must be a boolean when present");
          }
          if (view.meta.source !== undefined && view.meta.source !== null
            && !["env", "muse-auth"].includes(view.meta.source)) {
            errors.push('runtimeCapabilities.meta.source must be "env", "muse-auth" or null when present');
          }
        }
      }
      if (view.ember !== undefined && typeof view.ember !== "boolean") {
        errors.push("runtimeCapabilities.ember must be a boolean when present");
      }
      if (view.inputFiles !== undefined && typeof view.inputFiles !== "boolean") {
        errors.push("runtimeCapabilities.inputFiles must be a boolean when present");
      }
      if (view.tools !== undefined
        && (!Array.isArray(view.tools) || view.tools.some((t) => !isNonEmptyString(t)))) {
        errors.push("runtimeCapabilities.tools must be an array of tool names when present");
      }
      // Measured node facts (NOT-1833): shape-only here, like the rest of
      // the view — the sanitizer re-derives normalized versions, the
      // closed v2 capability list, the working-container boolean and the
      // fixed failure reasons before anything is stored.
      if (view.versions !== undefined && view.versions !== null) {
        if (!isObject(view.versions)) {
          errors.push("runtimeCapabilities.versions must be an object when present");
        } else if (Object.values(view.versions).some((v) => v !== null && !isNonEmptyString(v))) {
          errors.push("runtimeCapabilities.versions values must be version strings or null when present");
        }
      }
      if (view.container !== undefined && typeof view.container !== "boolean") {
        errors.push("runtimeCapabilities.container must be a boolean when present");
      }
      if (view.nodeReport !== undefined && view.nodeReport !== null) {
        if (!isObject(view.nodeReport)) {
          errors.push("runtimeCapabilities.nodeReport must be an object when present");
        } else {
          if (view.nodeReport.profile !== undefined && !isObject(view.nodeReport.profile)) {
            errors.push("runtimeCapabilities.nodeReport.profile must be an object when present");
          }
          if (view.nodeReport.capabilities !== undefined && !Array.isArray(view.nodeReport.capabilities)) {
            errors.push("runtimeCapabilities.nodeReport.capabilities must be an array when present");
          }
        }
      }
      if (view.failures !== undefined && view.failures !== null) {
        if (!isObject(view.failures)) {
          errors.push("runtimeCapabilities.failures must be an object when present");
        } else if (Object.values(view.failures).some((v) => !isNonEmptyString(v))) {
          errors.push("runtimeCapabilities.failures values must be fixed reason strings when present");
        }
      }
    }
  }
}

export function validateNodeEnrol(enrol) {
  if (!isObject(enrol)) return result(["enrol must be an object"]);
  const errors = [];
  checkContractVersion(enrol, errors);
  collectSecretKeys(enrol, "enrol", errors);
  checkString(enrol, "nodeId", errors);
  checkStringArray(enrol.capabilities, "capabilities", errors);
  if (!isObject(enrol.labels)) errors.push("labels must be an object");
  if (!isFiniteNumber(enrol.enrolledAt)) errors.push("enrolledAt must be a finite number");
  if (enrol.kind !== undefined && !NODE_KINDS.includes(enrol.kind)) {
    errors.push(`kind must be one of ${NODE_KINDS.join(", ")} (local VPS and tailnet Mac pull nodes are supported)`);
  }
  checkNodeSnapshotFields(enrol, errors);
  return result(errors);
}

/** Build a validated, frozen v1 enrol payload. */
export function createNodeEnrol(fields, { now = Date.now } = {}) {
  const enrol = structuredClone(fields ?? {});
  delete enrol.capacity;
  enrol.contractVersion = CONTRACT_VERSION;
  enrol.enrolledAt = enrol.enrolledAt ?? now();
  enrol.labels = enrol.labels ?? {};
  const check = validateNodeEnrol(enrol);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid enrol: ${e}`));
  return deepFreeze(enrol);
}

/** Wrap an enrol payload in a `node.enrol` message. */
export function createEnrolMessage(enrol, options = {}) {
  const check = validateNodeEnrol(enrol);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid enrol: ${e}`));
  return wrapMessage(MESSAGE_TYPES.NODE_ENROL, enrol, options);
}

export function validateNodeHeartbeat(heartbeat) {
  if (!isObject(heartbeat)) return result(["heartbeat must be an object"]);
  const errors = [];
  checkContractVersion(heartbeat, errors);
  collectSecretKeys(heartbeat, "heartbeat", errors);
  checkString(heartbeat, "nodeId", errors);
  if (!isFiniteNumber(heartbeat.ts)) errors.push("ts must be a finite number");
  checkStringArray(heartbeat.runningJobIds, "runningJobIds", errors);
  checkNodeSnapshotFields(heartbeat, errors);
  return result(errors);
}

/** Build a validated, frozen v1 heartbeat payload. */
export function createNodeHeartbeat(fields, { now = Date.now } = {}) {
  const heartbeat = structuredClone(fields ?? {});
  delete heartbeat.capacity;
  heartbeat.contractVersion = CONTRACT_VERSION;
  heartbeat.ts = heartbeat.ts ?? now();
  heartbeat.runningJobIds = heartbeat.runningJobIds ?? [];
  const check = validateNodeHeartbeat(heartbeat);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid heartbeat: ${e}`));
  return deepFreeze(heartbeat);
}

/** Wrap a heartbeat payload in a `node.heartbeat` message. */
export function createHeartbeatMessage(heartbeat, options = {}) {
  const check = validateNodeHeartbeat(heartbeat);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid heartbeat: ${e}`));
  return wrapMessage(MESSAGE_TYPES.NODE_HEARTBEAT, heartbeat, options);
}

export function validateLeaseFence(lease, { now = Date.now } = {}) {
  if (!isObject(lease)) return result(["lease must be an object"]);
  const errors = [];
  checkContractVersion(lease, errors);
  collectSecretKeys(lease, "lease", errors);
  for (const field of ["leaseId", "jobId", "nodeId"]) checkString(lease, field, errors);
  if (!isPositiveInt(lease.fencingToken)) {
    errors.push("fencingToken must be a positive integer");
  }
  if (!isFiniteNumber(lease.acquiredAt)) errors.push("acquiredAt must be a finite number");
  if (!isFiniteNumber(lease.expiresAt)) {
    errors.push("expiresAt must be a finite number");
  } else if (isFiniteNumber(lease.acquiredAt) && lease.expiresAt <= lease.acquiredAt) {
    errors.push("expiresAt must be after acquiredAt");
  }
  if (isFiniteNumber(lease.expiresAt) && now() >= lease.expiresAt) {
    errors.push("lease is expired");
  }
  return result(errors);
}

/** Build a validated, frozen lease fence. */
export function createLeaseFence(fields, { now = Date.now } = {}) {
  const lease = structuredClone(fields ?? {});
  lease.contractVersion = CONTRACT_VERSION;
  lease.acquiredAt = lease.acquiredAt ?? now();
  const check = validateLeaseFence(lease, { now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid lease fence: ${e}`));
  return deepFreeze(lease);
}

/** Wrap a lease fence in a `lease.fence` message. */
export function createLeaseFenceMessage(lease, options = {}) {
  const check = validateLeaseFence(lease, { now: options.now ?? Date.now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid lease fence: ${e}`));
  return wrapMessage(MESSAGE_TYPES.LEASE_FENCE, lease, options);
}

/**
 * Check a presented fencing token against a lease: it must match exactly
 * and the lease must be unexpired. A smaller token is a stale fence.
 */
export function checkLeaseFence(lease, fencingToken, { now = Date.now } = {}) {
  const errors = [...validateLeaseFence(lease, { now }).errors];
  if (!isPositiveInt(fencingToken)) {
    errors.push("fencingToken must be a positive integer");
  } else if (isPositiveInt(lease?.fencingToken) && fencingToken !== lease.fencingToken) {
    errors.push(
      fencingToken < lease.fencingToken
        ? `stale fencing token ${fencingToken}; current fence is ${lease.fencingToken}`
        : `fencing token ${fencingToken} does not match lease fence ${lease.fencingToken}`,
    );
  }
  return result(errors);
}

/** Throwing form of checkLeaseFence. */
export function assertLeaseFenceCurrent(lease, fencingToken, options = {}) {
  const check = checkLeaseFence(lease, fencingToken, options);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid lease fence: ${e}`));
  return lease;
}

export function validateClaim(claim, { job, node, now = Date.now } = {}) {
  if (!isObject(claim)) return result(["claim must be an object"]);
  const errors = [];
  checkContractVersion(claim, errors);
  collectSecretKeys(claim, "claim", errors);
  checkString(claim, "claimId", errors);
  checkString(claim, "nodeId", errors);
  checkString(claim, "jobId", errors);
  errors.push(...validateLeaseFence(claim.lease, { now }).errors);
  if (isObject(claim.lease)) {
    if (claim.lease.jobId !== claim.jobId) errors.push("lease.jobId must match claim jobId");
    if (claim.lease.nodeId !== claim.nodeId) errors.push("lease.nodeId must match claim nodeId");
  }
  if (job !== undefined) {
    if (job?.id !== claim.jobId) errors.push("claim jobId must match job id");
  }
  if (node !== undefined) {
    if (node?.nodeId !== claim.nodeId) errors.push("claim nodeId must match node nodeId");
  }
  return result(errors);
}

/** Build a validated, frozen claim; cross-checks job/node when supplied. */
export function createClaim(fields, { job, node, now = Date.now } = {}) {
  const claim = structuredClone(fields ?? {});
  delete claim.weight;
  claim.contractVersion = CONTRACT_VERSION;
  if (claim.lease && typeof claim.lease === "object") {
    claim.lease.contractVersion = CONTRACT_VERSION;
  }
  const check = validateClaim(claim, { job, node, now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid claim: ${e}`));
  return deepFreeze(claim);
}

/** Wrap a claim in a `node.claim` message. */
export function createClaimMessage(claim, options = {}) {
  const check = validateClaim(claim, { now: options.now ?? Date.now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid claim: ${e}`));
  return wrapMessage(MESSAGE_TYPES.NODE_CLAIM, claim, options);
}

// -- events: sequenced log / artifact / status / terminal --------------------

function validateFailure(failure, errors, path = "failure") {
  if (failure === undefined || failure === null) return;
  if (!isObject(failure)) {
    errors.push(`${path} must be an object when present`);
    return;
  }
  if (failure.exitCode !== undefined && failure.exitCode !== null && !Number.isInteger(failure.exitCode)) {
    errors.push(`${path}.exitCode must be an integer or null when present`);
  }
  if (failure.signal !== undefined && failure.signal !== null && typeof failure.signal !== "string") {
    errors.push(`${path}.signal must be a string or null when present`);
  }
  for (const field of ["stderrTail", "stdoutTail", "code", "reason"]) {
    if (failure[field] !== undefined && failure[field] !== null && typeof failure[field] !== "string") {
      errors.push(`${path}.${field} must be a string when present`);
    }
  }
  if (failure.resetAt !== undefined && failure.resetAt !== null && !isFiniteNumber(failure.resetAt)) {
    errors.push(`${path}.resetAt must be a finite number when present`);
  }
}

export function validateJobStatus(snapshot) {
  if (!isObject(snapshot)) return result(["job status must be an object"]);
  const errors = [];
  checkContractVersion(snapshot, errors);
  collectSecretKeys(snapshot, "jobStatus", errors);
  checkString(snapshot, "jobId", errors);
  if (!JOB_STATUSES.includes(snapshot.status)) {
    errors.push(`status must be one of ${JOB_STATUSES.join(", ")}`);
  }
  if (snapshot.status === "queued" && !isNonEmptyString(snapshot.reason)) {
    errors.push("reason must be a non-empty string for a queued status");
  }
  if (snapshot.reason !== undefined && snapshot.reason !== null && typeof snapshot.reason !== "string") {
    errors.push("reason must be a string or null when present");
  }
  validateFailure(snapshot.failure, errors);
  if (snapshot.currentNodeId !== undefined && snapshot.currentNodeId !== null && !isNonEmptyString(snapshot.currentNodeId)) {
    errors.push("currentNodeId must be a non-empty string or null when present");
  }
  if (!isPositiveInt(snapshot.seq)) errors.push("seq must be a positive integer");
  if (!isFiniteNumber(snapshot.ts)) errors.push("ts must be a finite number");
  return result(errors);
}

function validateEventPayload(event, errors) {
  const payload = event.payload;
  if (!isObject(payload)) {
    errors.push("payload must be an object");
    return;
  }
  if (event.kind === "log") {
    if (!isNonEmptyString(payload.stream)) errors.push("payload.stream must be a non-empty string");
    if (typeof payload.text !== "string") errors.push("payload.text must be a string");
  } else if (event.kind === "artifact") {
    if (!isNonEmptyString(payload.artifactRef)) {
      errors.push("payload.artifactRef must be a non-empty string");
    }
    if (payload.mediaType !== undefined && !isNonEmptyString(payload.mediaType)) {
      errors.push("payload.mediaType must be a non-empty string when present");
    }
    if (
      payload.sizeBytes !== undefined &&
      (!Number.isInteger(payload.sizeBytes) || payload.sizeBytes < 0)
    ) {
      errors.push("payload.sizeBytes must be a non-negative integer when present");
    }
  } else if (event.kind === "status") {
    if (!["queued", "running"].includes(payload.status)) {
      errors.push("payload.status must be queued or running for a status event");
    } else if (payload.status === "queued" && !isNonEmptyString(payload.reason)) {
      errors.push("payload.reason must be a non-empty string for a queued status event");
    }
  } else if (event.kind === "terminal") {
    if (!TERMINAL_JOB_STATUSES.includes(payload.status)) {
      errors.push(`payload.status must be one of ${TERMINAL_JOB_STATUSES.join(", ")}`);
    } else if (payload.status === "failed" && !isNonEmptyString(payload.reason)) {
      errors.push("payload.reason must be a non-empty string for a failed terminal event");
    }
    if (payload.exitCode !== undefined && !Number.isInteger(payload.exitCode)) {
      errors.push("payload.exitCode must be an integer when present");
    }
    validateFailure(payload.failure, errors, "payload.failure");
  }
}

export function validateEvent(event) {
  if (!isObject(event)) return result(["event must be an object"]);
  const errors = [];
  checkContractVersion(event, errors);
  collectSecretKeys(event, "event", errors);
  for (const field of ["eventId", "jobId", "attemptId", "nodeId"]) checkString(event, field, errors);
  if (!isPositiveInt(event.seq)) errors.push("seq must be a positive integer");
  if (!isFiniteNumber(event.ts)) errors.push("ts must be a finite number");
  if (!isPositiveInt(event.fencingToken)) errors.push("fencingToken must be a positive integer");
  if (!EVENT_KINDS.includes(event.kind)) {
    errors.push(`kind must be one of ${EVENT_KINDS.join(", ")}`);
  } else {
    validateEventPayload(event, errors);
  }
  return result(errors);
}

function buildEvent(kind, fields, { now = Date.now } = {}) {
  const event = structuredClone(fields ?? {});
  event.contractVersion = CONTRACT_VERSION;
  // Builders take kind-specific fields flat (stream/text, status, ...) and
  // nest them under payload; a pre-nested `payload` is accepted as-is.
  if (event.payload === undefined) {
    const payload = {};
    for (const key of ["stream", "text", "artifactRef", "mediaType", "sizeBytes", "status", "reason", "exitCode", "failure"]) {
      if (key in event) {
        payload[key] = event[key];
        delete event[key];
      }
    }
    event.payload = payload;
  }
  event.kind = kind;
  event.ts = event.ts ?? now();
  const check = validateEvent(event);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid ${kind} event: ${e}`));
  return deepFreeze(event);
}

/** Build a validated, frozen log event. */
export function createLogEvent(fields, options = {}) {
  return buildEvent("log", fields, options);
}

/** Build a validated, frozen artifact event. */
export function createArtifactEvent(fields, options = {}) {
  return buildEvent("artifact", fields, options);
}

/** Build a validated, frozen status (queued/running) event. */
export function createStatusEvent(fields, options = {}) {
  return buildEvent("status", fields, options);
}

/** Build a validated, frozen terminal event. */
export function createTerminalEvent(fields, options = {}) {
  return buildEvent("terminal", fields, options);
}

/** Wrap a validated event in its `event.<kind>` message. */
export function createEventMessage(event, options = {}) {
  const check = validateEvent(event);
  if (!check.ok) throw fail(check.errors.map((e) => `invalid event: ${e}`));
  const type = MESSAGE_TYPES[`EVENT_${event.kind.toUpperCase()}`];
  return wrapMessage(type, event, options);
}

/**
 * Validate a sequenced stream: one job, strictly consecutive ascending
 * seq values, every event individually valid. Replay windows are checked
 * with replayEvents; a full stream must have no duplicates or gaps.
 */
export function validateEventSequence(events) {
  if (!Array.isArray(events)) return result(["events must be an array"]);
  const errors = [];
  let jobId = null;
  events.forEach((event, index) => {
    errors.push(...validateEvent(event).errors.map((e) => `events[${index}]: ${e}`));
    if (isObject(event)) {
      if (jobId === null) jobId = event.jobId;
      else if (event.jobId !== jobId) errors.push(`events[${index}] jobId ${event.jobId} does not match ${jobId}`);
      if (index > 0 && isPositiveInt(event.seq) && isPositiveInt(events[index - 1]?.seq)) {
        if (event.seq === events[index - 1].seq) {
          errors.push(`duplicate seq ${event.seq}`);
        } else if (event.seq !== events[index - 1].seq + 1) {
          errors.push(`seq gap: expected ${events[index - 1].seq + 1}, got ${event.seq}`);
        }
      }
    }
  });
  return result(errors);
}

// -- cursor replay -----------------------------------------------------------

/** Create a replay cursor positioned after `afterSeq` for one job. */
export function createCursor({ jobId, afterSeq } = {}) {
  const errors = [];
  if (!isNonEmptyString(jobId)) errors.push("cursor jobId must be a non-empty string");
  if (!Number.isInteger(afterSeq) || afterSeq < 0) {
    errors.push("cursor afterSeq must be a non-negative integer");
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid cursor: ${e}`));
  return deepFreeze({ contractVersion: CONTRACT_VERSION, jobId, afterSeq });
}

/** Encode a cursor as an opaque `v1.<base64url-json>` string. */
export function encodeCursor(cursor) {
  const errors = [];
  checkContractVersion(cursor ?? {}, errors);
  if (!isNonEmptyString(cursor?.jobId)) errors.push("cursor jobId must be a non-empty string");
  if (!Number.isInteger(cursor?.afterSeq) || cursor.afterSeq < 0) {
    errors.push("cursor afterSeq must be a non-negative integer");
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid cursor: ${e}`));
  const body = Buffer.from(
    JSON.stringify({ jobId: cursor.jobId, afterSeq: cursor.afterSeq }),
    "utf8",
  ).toString("base64url");
  return `v${CONTRACT_MAJOR}.${body}`;
}

/** Decode a cursor string. Throws TypeError on unknown major or malformed body. */
export function parseCursor(encoded) {
  if (typeof encoded !== "string" || !/^v\d+\./.test(encoded)) {
    throw new TypeError("invalid cursor: expected a v<major>.<body> string");
  }
  const [prefix, body] = encoded.split(".", 2);
  if (Number(prefix.slice(1)) !== CONTRACT_MAJOR) {
    throw new TypeError(`invalid cursor: unknown major ${prefix} in cursor`);
  }
  let decoded;
  try {
    decoded = JSON.parse(Buffer.from(body ?? "", "base64url").toString("utf8"));
  } catch {
    throw new TypeError("invalid cursor: malformed body");
  }
  return createCursor(decoded);
}

/**
 * Replay events for a cursor's job with seq > cursor.afterSeq, ascending.
 * Accepts a cursor object or an encoded cursor string. Every event in the
 * input is validated; TypeError is thrown on the first invalid one.
 */
export function replayEvents(events, cursorOrEncoded) {
  if (!Array.isArray(events)) throw new TypeError("invalid replay: events must be an array");
  const cursor =
    typeof cursorOrEncoded === "string" ? parseCursor(cursorOrEncoded) : cursorOrEncoded;
  const errors = [];
  checkContractVersion(cursor ?? {}, errors);
  if (!isNonEmptyString(cursor?.jobId)) errors.push("cursor jobId must be a non-empty string");
  if (!Number.isInteger(cursor?.afterSeq) || cursor.afterSeq < 0) {
    errors.push("cursor afterSeq must be a non-negative integer");
  }
  if (errors.length > 0) throw fail(errors.map((e) => `invalid cursor: ${e}`));
  for (const event of events) {
    const check = validateEvent(event);
    if (!check.ok) throw fail(check.errors.map((e) => `invalid event in replay: ${e}`));
  }
  return events
    .filter((event) => event.jobId === cursor.jobId && event.seq > cursor.afterSeq)
    .sort((a, b) => a.seq - b.seq);
}

// -- attempts: Dealer submit / completion ------------------------------------

function attemptCommon(attempt, errors) {
  for (const field of ["attemptId", "jobId", "nodeId", "leaseId"]) checkString(attempt, field, errors);
  if (!isPositiveInt(attempt.fencingToken)) {
    errors.push("fencingToken must be a positive integer");
  }
}

// A lease may be supplied either directly or as an options bag
// `{ lease, now }`; both forms bind the attempt to the current fence.
function leaseFromArg(arg) {
  if (arg === undefined) return { lease: undefined, now: undefined };
  if (
    isObject(arg) &&
    !("leaseId" in arg) &&
    !("fencingToken" in arg) &&
    !("contractVersion" in arg)
  ) {
    return { lease: arg.lease, now: arg.now };
  }
  return { lease: arg, now: undefined };
}

function checkAttemptAgainstLease(attempt, lease, errors, { now = Date.now } = {}) {
  if (lease === undefined) return;
  errors.push(...validateLeaseFence(lease, { now }).errors.map((e) => `lease: ${e}`));
  if (!isObject(lease)) return;
  for (const field of ["leaseId", "jobId", "nodeId"]) {
    if (attempt[field] !== lease[field]) {
      errors.push(
        `attempt ${field} ${JSON.stringify(attempt[field] ?? null)} does not match lease ${field} ${JSON.stringify(lease[field] ?? null)}`,
      );
    }
  }
  if (
    isPositiveInt(attempt.fencingToken) &&
    isPositiveInt(lease.fencingToken) &&
    attempt.fencingToken !== lease.fencingToken
  ) {
    errors.push(
      attempt.fencingToken < lease.fencingToken
        ? `stale fencing token ${attempt.fencingToken}; current fence is ${lease.fencingToken}`
        : `fencing token ${attempt.fencingToken} does not match lease fence ${lease.fencingToken}`,
    );
  }
}

/**
 * Validate an attempt submit. When a current lease is supplied — directly
 * or as `{ lease, now }` — the attempt's leaseId, jobId, nodeId and
 * fencingToken must match it exactly, so a stale fence fails validation.
 */
export function validateAttemptSubmit(attempt, leaseOrOptions) {
  const { lease, now } = leaseFromArg(leaseOrOptions);
  if (!isObject(attempt)) return result(["attempt submit must be an object"]);
  const errors = [];
  checkContractVersion(attempt, errors);
  collectSecretKeys(attempt, "attemptSubmit", errors);
  attemptCommon(attempt, errors);
  if (!isFiniteNumber(attempt.submittedAt)) errors.push("submittedAt must be a finite number");
  checkAttemptAgainstLease(attempt, lease, errors, { now: now ?? Date.now });
  return result(errors);
}

/**
 * Validate an attempt completion. When `submit` is supplied the completion
 * must match it field for field; when a current lease is supplied —
 * directly or as `{ lease, now }` — the completion (and the submit, when
 * present) must match the lease fence exactly, so a matching pair carrying
 * an arbitrary stale leaseId/fencingToken still fails.
 */
export function validateAttemptCompletion(completion, submit, leaseOrOptions) {
  // Allow (completion, { lease, now }) when no submit is supplied.
  if (
    leaseOrOptions === undefined &&
    isObject(submit) &&
    !("attemptId" in submit) &&
    ("lease" in submit || "now" in submit)
  ) {
    leaseOrOptions = submit;
    submit = undefined;
  }
  const { lease, now } = leaseFromArg(leaseOrOptions);
  if (!isObject(completion)) return result(["attempt completion must be an object"]);
  const errors = [];
  checkContractVersion(completion, errors);
  collectSecretKeys(completion, "attemptCompletion", errors);
  attemptCommon(completion, errors);
  if (!TERMINAL_JOB_STATUSES.includes(completion.status)) {
    errors.push(`status must be one of ${TERMINAL_JOB_STATUSES.join(", ")}`);
  }
  if (completion.status === "failed" && !isNonEmptyString(completion.reason)) {
    errors.push("reason must be a non-empty string for a failed completion");
  }
  if (completion.exitCode !== undefined && completion.exitCode !== null && !Number.isInteger(completion.exitCode)) {
    errors.push("exitCode must be an integer or null when present");
  }
  validateFailure(completion.failure, errors);
  checkStringArray(completion.artifactRefs, "artifactRefs", errors);
  if (!isFiniteNumber(completion.completedAt)) {
    errors.push("completedAt must be a finite number");
  }
  checkAttemptAgainstLease(completion, lease, errors, { now: now ?? Date.now });
  if (submit !== undefined) {
    errors.push(
      ...validateAttemptSubmit(submit, { lease, now: now ?? Date.now }).errors.map((e) => `submit: ${e}`),
    );
    if (isObject(submit)) {
      for (const field of ["attemptId", "jobId", "nodeId", "leaseId", "fencingToken"]) {
        if (completion[field] !== submit[field]) {
          errors.push(`completion ${field} must match submit ${field}`);
        }
      }
    }
  }
  return result(errors);
}

/**
 * Build a validated, frozen attempt submit. Pass `lease` (with `now`) to
 * also bind the submit to the current lease fence.
 */
export function createAttemptSubmit(fields, { now = Date.now, lease } = {}) {
  const attempt = structuredClone(fields ?? {});
  attempt.contractVersion = CONTRACT_VERSION;
  attempt.submittedAt = attempt.submittedAt ?? now();
  const check = validateAttemptSubmit(attempt, { lease, now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid attempt submit: ${e}`));
  return deepFreeze(attempt);
}

/**
 * Wrap an attempt submit in an `attempt.submit` message. Pass `options.lease`
 * to also enforce the current lease fence binding.
 */
export function createAttemptSubmitMessage(attempt, options = {}) {
  const check = validateAttemptSubmit(attempt, { lease: options.lease, now: options.now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid attempt submit: ${e}`));
  return wrapMessage(MESSAGE_TYPES.ATTEMPT_SUBMIT, attempt, options);
}

/**
 * Build a validated, frozen attempt completion, bound to its submit. Pass
 * `lease` (with `now`) to also bind it to the current lease fence.
 */
export function createAttemptCompletion(fields, submit, { now = Date.now, lease } = {}) {
  const completion = structuredClone(fields ?? {});
  completion.contractVersion = CONTRACT_VERSION;
  completion.completedAt = completion.completedAt ?? now();
  completion.artifactRefs = completion.artifactRefs ?? [];
  const check = validateAttemptCompletion(completion, submit, { lease, now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid attempt completion: ${e}`));
  return deepFreeze(completion);
}

/**
 * Wrap an attempt completion in an `attempt.complete` message. Pass the
 * matching submit as `options.submit` to also enforce the submit binding,
 * and `options.lease` to enforce the current lease fence binding.
 */
export function createAttemptCompletionMessage(completion, options = {}) {
  const { submit, lease, ...stampOptions } = options;
  const check = validateAttemptCompletion(completion, submit, { lease, now: options.now });
  if (!check.ok) throw fail(check.errors.map((e) => `invalid attempt completion: ${e}`));
  return wrapMessage(MESSAGE_TYPES.ATTEMPT_COMPLETE, completion, stampOptions);
}

// -- golden consumer vectors -------------------------------------------------
//
// Deterministic fixtures (virtual time 1700000000000) for consumer
// round-trip tests. They carry opaque references only — no reusable secrets.

const GOLDEN_TS = 1_700_000_000_000;

const goldenDeckReadonlyGrant = {
  contractVersion: CONTRACT_VERSION,
  id: "grant-deck-readonly-1",
  subject: { kind: "deck", id: "owner-deck-1" },
  scopes: [SCOPES.JOB_READONLY],
  issuedAt: GOLDEN_TS,
  expiresAt: GOLDEN_TS + 3_600_000,
  revokedAt: null,
  status: "active",
  reference: "grant-ref-deck-readonly-1",
};

const goldenDeckEditGrant = {
  contractVersion: CONTRACT_VERSION,
  id: "grant-deck-edit-1",
  subject: { kind: "deck", id: "owner-deck-1" },
  scopes: [SCOPES.JOB_EDIT],
  issuedAt: GOLDEN_TS,
  expiresAt: GOLDEN_TS + 3_600_000,
  revokedAt: null,
  status: "active",
  reference: "grant-ref-deck-edit-1",
};

// Golden stored jobs: the expanded v2 shape the dispatcher stores and
// the fixture transport preloads. Runner-known facts (the deck grant's
// subject owner, its grant id, the account binding, the submission
// time, the wake handle's delivery state) are not job fields — the
// granting records above carry the identities, and the wake handle is
// the v2 `wakeTarget`.
const goldenDeckReadonlyJob = {
  contractVersion: CONTRACT_VERSION,
  id: "job-deck-readonly-1",
  clientId: "claude",
  prompt: "Summarize the workspace README (read only).",
  mode: "readonly",
  deckId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  workspace: { path: "/workspaces/deck-readonly", ref: "main" },
  wakeTarget: "callback-ref-deck-readonly-1",
};

const goldenDeckEditJob = {
  contractVersion: CONTRACT_VERSION,
  id: "job-deck-edit-1",
  clientId: "claude",
  prompt: "Update the workspace README and run the focused tests.",
  mode: "edit",
  deckId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  workspace: { path: "/workspaces/deck-edit", ref: "main" },
  resumeSessionId: "session-deck-1",
  wakeTarget: "callback-ref-deck-edit-1",
};

const goldenNodeEnrol = {
  contractVersion: CONTRACT_VERSION,
  nodeId: "node-dealer-1",
  capabilities: ["agent", "shell"],
  labels: { pool: "dealer" },
  enrolledAt: GOLDEN_TS,
};

const goldenNodeHeartbeat = {
  contractVersion: CONTRACT_VERSION,
  nodeId: "node-dealer-1",
  ts: GOLDEN_TS + 1_000,
  runningJobIds: ["job-deck-edit-1"],
};

const goldenLeaseFence = {
  contractVersion: CONTRACT_VERSION,
  leaseId: "lease-1",
  jobId: "job-deck-edit-1",
  nodeId: "node-dealer-1",
  fencingToken: 7,
  acquiredAt: GOLDEN_TS + 2_000,
  expiresAt: GOLDEN_TS + 120_000,
};

const goldenClaim = {
  contractVersion: CONTRACT_VERSION,
  claimId: "claim-1",
  nodeId: "node-dealer-1",
  jobId: "job-deck-edit-1",
  lease: goldenLeaseFence,
};

const goldenDealerAttemptSubmit = {
  contractVersion: CONTRACT_VERSION,
  attemptId: "attempt-dealer-1",
  jobId: "job-deck-edit-1",
  nodeId: "node-dealer-1",
  leaseId: "lease-1",
  fencingToken: 7,
  submittedAt: GOLDEN_TS + 3_000,
};

const goldenDealerAttemptCompletion = {
  contractVersion: CONTRACT_VERSION,
  attemptId: "attempt-dealer-1",
  jobId: "job-deck-edit-1",
  nodeId: "node-dealer-1",
  leaseId: "lease-1",
  fencingToken: 7,
  status: "completed",
  reason: null,
  exitCode: 0,
  artifactRefs: ["artifact-deck-edit-1"],
  completedAt: GOLDEN_TS + 90_000,
};

function goldenEvent(eventId, jobId, seq, offsetMs, kind, payload, fencingToken = 7) {
  return {
    contractVersion: CONTRACT_VERSION,
    eventId,
    jobId,
    attemptId: "attempt-dealer-1",
    nodeId: "node-dealer-1",
    seq,
    ts: GOLDEN_TS + offsetMs,
    fencingToken,
    kind,
    payload,
  };
}

const goldenEvents = [
  goldenEvent("evt-1", "job-deck-edit-1", 1, 3_000, "status", {
    status: "queued",
    reason: "waiting: queued for an eligible node",
  }),
  goldenEvent("evt-2", "job-deck-edit-1", 2, 4_000, "status", { status: "running" }),
  goldenEvent("evt-3", "job-deck-edit-1", 3, 5_000, "log", {
    stream: "stdout",
    text: "starting\n",
  }),
  goldenEvent("evt-4", "job-deck-edit-1", 4, 60_000, "artifact", {
    artifactRef: "artifact-deck-edit-1",
    mediaType: "text/plain",
    sizeBytes: 128,
  }),
  goldenEvent("evt-5", "job-deck-edit-1", 5, 90_000, "terminal", {
    status: "completed",
    exitCode: 0,
  }),
];

const goldenTerminalEvents = [
  {
    ...goldenEvent("evt-failed-1", "job-dealer-failed-1", 3, 10_000, "terminal", {
      status: "failed",
      reason: "handler exited 1",
      exitCode: 1,
    }, 3),
    attemptId: "attempt-dealer-failed-1",
  },
  {
    ...goldenEvent("evt-canceled-1", "job-deck-canceled-1", 2, 10_000, "terminal", {
      status: "canceled",
      reason: "canceled by owner",
    }, 2),
    attemptId: "attempt-deck-canceled-1",
  },
  {
    ...goldenEvent("evt-lost-1", "job-dealer-lost-1", 4, 10_000, "terminal", {
      status: "lost",
      reason: "node heartbeat expired",
    }, 5),
    attemptId: "attempt-dealer-lost-1",
  },
];

const goldenStatuses = [
  { contractVersion: CONTRACT_VERSION, jobId: "job-deck-edit-1", status: "queued", reason: "waiting: queued for an eligible node", seq: 1, ts: GOLDEN_TS + 3_000 },
  { contractVersion: CONTRACT_VERSION, jobId: "job-deck-edit-1", status: "running", reason: null, seq: 2, ts: GOLDEN_TS + 4_000 },
  { contractVersion: CONTRACT_VERSION, jobId: "job-deck-edit-1", status: "completed", reason: null, seq: 5, ts: GOLDEN_TS + 90_000 },
  { contractVersion: CONTRACT_VERSION, jobId: "job-dealer-failed-1", status: "failed", reason: "handler exited 1", seq: 3, ts: GOLDEN_TS + 10_000 },
  { contractVersion: CONTRACT_VERSION, jobId: "job-deck-canceled-1", status: "canceled", reason: "canceled by owner", seq: 2, ts: GOLDEN_TS + 10_000 },
  { contractVersion: CONTRACT_VERSION, jobId: "job-dealer-lost-1", status: "lost", reason: "node heartbeat expired", seq: 4, ts: GOLDEN_TS + 10_000 },
];

/** Golden Deck and Dealer consumer vectors, deeply frozen. */
export const GOLDEN_VECTORS = deepFreeze({
  contractVersion: CONTRACT_VERSION,
  deckReadonlyGrant: goldenDeckReadonlyGrant,
  deckEditGrant: goldenDeckEditGrant,
  deckReadonlyJob: goldenDeckReadonlyJob,
  deckEditJob: goldenDeckEditJob,
  nodeEnrol: goldenNodeEnrol,
  nodeHeartbeat: goldenNodeHeartbeat,
  leaseFence: goldenLeaseFence,
  claim: goldenClaim,
  dealerAttemptSubmit: goldenDealerAttemptSubmit,
  dealerAttemptCompletion: goldenDealerAttemptCompletion,
  events: goldenEvents,
  terminalEvents: goldenTerminalEvents,
  statuses: goldenStatuses,
});
