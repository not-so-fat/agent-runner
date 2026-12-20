// Worker node descriptor and lifecycle.
//
// Creating a node starts nothing. `start()` only opts into an optional
// unref'd heartbeat timer when `intervalMs > 0`; `stop()` clears it.

import { createMessage, MESSAGE_TYPES, PROTOCOL_ID } from "./protocol.js";

export class Node {
  #now;
  #idGenerator;
  #budget = null;
  #timer = null;

  constructor({ id = "node-1", capabilities = [], now = Date.now, idGenerator, budget } = {}) {
    if (typeof id !== "string" || id.length === 0) {
      throw new TypeError("node id must be a non-empty string");
    }
    if (
      budget !== undefined &&
      (budget === null ||
        typeof budget.capacitySnapshot !== "function" ||
        typeof budget.runningJobIds !== "function")
    ) {
      throw new TypeError("budget must be a LinuxBudget (capacitySnapshot/runningJobIds)");
    }
    this.id = id;
    this.capabilities = [...capabilities];
    this.running = false;
    this.#now = now;
    this.#idGenerator = idGenerator;
    this.#budget = budget ?? null;
  }

  describe() {
    return {
      id: this.id,
      capabilities: [...this.capabilities],
      protocol: PROTOCOL_ID,
      running: this.running,
    };
  }

  hello() {
    return createMessage(MESSAGE_TYPES.NODE_HELLO, this.describe(), {
      now: this.#now,
      idGenerator: this.#idGenerator,
    });
  }

  heartbeat() {
    const payload = { nodeId: this.id, ts: this.#now() };
    // With a Linux budget attached, advertise the residual fit (protocol
    // capacity plus which weights still fit) and the reserved jobs.
    if (this.#budget) {
      payload.capacity = this.#budget.capacitySnapshot();
      payload.runningJobIds = this.#budget.runningJobIds();
    }
    return createMessage(MESSAGE_TYPES.NODE_HEARTBEAT, payload, {
      now: this.#now,
      idGenerator: this.#idGenerator,
    });
  }

  start({ intervalMs = 0, onHeartbeat } = {}) {
    if (this.running) return this;
    this.running = true;
    if (intervalMs > 0 && typeof onHeartbeat === "function") {
      this.#timer = setInterval(() => onHeartbeat(this.heartbeat()), intervalMs);
      this.#timer.unref?.();
    }
    return this;
  }

  stop() {
    this.running = false;
    if (this.#timer !== null) {
      clearInterval(this.#timer);
      this.#timer = null;
    }
    return this;
  }
}

export function createNode(options) {
  return new Node(options);
}
