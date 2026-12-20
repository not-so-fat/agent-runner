// Versioned wire protocol for agent-runner consumers.
//
// Loading this module is side-effect free: it defines constants and pure
// helpers only. It opens no sockets, starts no timers and starts no service.

export const PROTOCOL_NAME = "agent-runner";
export const PROTOCOL_VERSION = "0.1.0";
export const PROTOCOL_ID = `${PROTOCOL_NAME}/${PROTOCOL_VERSION}`;

export const MESSAGE_TYPES = Object.freeze({
  JOB_REQUEST: "job.request",
  JOB_RESULT: "job.result",
  JOB_ERROR: "job.error",
  NODE_HELLO: "node.hello",
  NODE_HEARTBEAT: "node.heartbeat",
  DISPATCH_ASSIGN: "dispatch.assign",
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
