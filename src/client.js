// Request/response client over an injected transport.
//
// A transport is any object providing `send(message)` and, optionally,
// `onMessage(handler)` returning an unsubscribe function. Responses are
// correlated to requests by `payload.replyTo`. The client starts no timers
// unless a request passes `timeoutMs`, and never opens sockets itself.

import { createMessage } from "./protocol.js";

export class Client {
  #send;
  #now;
  #idGenerator;
  #pending = new Map();
  #unsubscribe = null;

  constructor({ transport, send, onMessage, now = Date.now, idGenerator } = {}) {
    if (typeof send === "function") {
      this.#send = send;
    } else if (transport && typeof transport.send === "function") {
      this.#send = (message) => transport.send(message);
    } else {
      throw new TypeError("client requires a transport with send(message) or a send function");
    }
    this.#now = now;
    this.#idGenerator = idGenerator;
    const subscribe =
      onMessage ?? (transport && typeof transport.onMessage === "function"
        ? transport.onMessage.bind(transport)
        : null);
    if (subscribe) {
      const unsubscribe = subscribe((message) => this.#receive(message));
      this.#unsubscribe = typeof unsubscribe === "function" ? unsubscribe : null;
    }
  }

  #stamp() {
    return { now: this.#now, idGenerator: this.#idGenerator };
  }

  /** Send a fire-and-forget message. Returns the sent message. */
  notify(type, payload = {}) {
    const message = createMessage(type, payload, this.#stamp());
    this.#send(message);
    return message;
  }

  /**
   * Send a request and resolve with the response message whose
   * `payload.replyTo` equals the request id. Rejects on send failure,
   * on close, or after `timeoutMs` when a positive timeout is given.
   */
  request(type, payload = {}, { timeoutMs = 0 } = {}) {
    const message = createMessage(type, payload, this.#stamp());
    return new Promise((resolve, reject) => {
      let timer = null;
      const settle = (finish, value) => {
        if (timer !== null) clearTimeout(timer);
        this.#pending.delete(message.id);
        finish(value);
      };
      if (timeoutMs > 0) {
        timer = setTimeout(
          () => settle(reject, new Error(`request ${message.id} timed out after ${timeoutMs}ms`)),
          timeoutMs,
        );
        timer.unref?.();
      }
      this.#pending.set(message.id, {
        resolve: (value) => settle(resolve, value),
        reject: (value) => settle(reject, value),
      });
      try {
        Promise.resolve(this.#send(message)).catch((error) => settle(reject, error));
      } catch (error) {
        settle(reject, error);
      }
    });
  }

  /** Alias for request(). */
  call(type, payload, options) {
    return this.request(type, payload, options);
  }

  /** Feed an inbound message for transports without onMessage subscribe. */
  handleMessage(message) {
    this.#receive(message);
  }

  #receive(message) {
    const replyTo = message?.payload?.replyTo;
    if (typeof replyTo !== "string") return;
    this.#pending.get(replyTo)?.resolve(message);
  }

  get pendingCount() {
    return this.#pending.size;
  }

  close() {
    this.#unsubscribe?.();
    this.#unsubscribe = null;
    for (const entry of [...this.#pending.values()]) {
      entry.reject(new Error("client closed"));
    }
    this.#pending.clear();
  }
}

export function createClient(options) {
  return new Client(options);
}
