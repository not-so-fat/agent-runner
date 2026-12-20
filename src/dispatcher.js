// In-memory job dispatcher.
//
// Handlers are registered per job type. Dispatching a job runs the handler
// and resolves to a protocol result/error message stamped with the injected
// clock, so tests can run on virtual time with no timers or services.

import { createMessage, MESSAGE_TYPES } from "./protocol.js";

export class Dispatcher {
  #handlers = new Map();
  #now;
  #idGenerator;

  constructor({ now = Date.now, idGenerator } = {}) {
    this.#now = now;
    this.#idGenerator = idGenerator;
  }

  /** Register `handler(job, message)` for `type`. Returns this dispatcher. */
  register(type, handler) {
    if (typeof type !== "string" || type.length === 0) {
      throw new TypeError("handler type must be a non-empty string");
    }
    if (typeof handler !== "function") {
      throw new TypeError(`handler for ${type} must be a function`);
    }
    this.#handlers.set(type, handler);
    return this;
  }

  has(type) {
    return this.#handlers.has(type);
  }

  unregister(type) {
    return this.#handlers.delete(type);
  }

  types() {
    return [...this.#handlers.keys()];
  }

  /** Wrap a job in a `job.request` protocol message. */
  createJob(type, payload = {}) {
    return createMessage(
      MESSAGE_TYPES.JOB_REQUEST,
      { jobType: type, job: payload },
      { now: this.#now, idGenerator: this.#idGenerator },
    );
  }

  /**
   * Dispatch a job by type/payload or by protocol message.
   * Resolves to a `job.result` message on success, or a `job.error` message
   * when no handler is registered or the handler throws. Result and error
   * payloads carry `replyTo` set to the request message id.
   */
  async dispatch(messageOrType, maybePayload = {}) {
    const message =
      typeof messageOrType === "string"
        ? this.createJob(messageOrType, maybePayload)
        : messageOrType;
    if (message === null || typeof message !== "object") {
      throw new TypeError("dispatch requires a type string or a protocol message");
    }
    const jobType = message.payload?.jobType ?? message.type;
    const handler = this.#handlers.get(jobType) ?? this.#handlers.get(message.type);
    const stamp = { now: this.#now, idGenerator: this.#idGenerator };
    if (!handler) {
      return createMessage(
        MESSAGE_TYPES.JOB_ERROR,
        { jobType, replyTo: message.id, error: `no handler registered for ${jobType}` },
        stamp,
      );
    }
    try {
      const job = message.payload?.job ?? message.payload;
      const result = await handler(job, message);
      return createMessage(
        MESSAGE_TYPES.JOB_RESULT,
        { jobType, replyTo: message.id, result },
        stamp,
      );
    } catch (error) {
      return createMessage(
        MESSAGE_TYPES.JOB_ERROR,
        {
          jobType,
          replyTo: message.id,
          error: error instanceof Error ? error.message : String(error),
        },
        stamp,
      );
    }
  }
}

export function createDispatcher(options) {
  return new Dispatcher(options);
}
