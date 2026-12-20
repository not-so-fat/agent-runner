// Worker node descriptor and lifecycle.
//
// Creating a node starts nothing. `start()` opts into an optional
// unref'd heartbeat timer: with an `onHeartbeat` callback and no explicit
// `intervalMs` it beats every 15s (HEARTBEAT_INTERVAL_MS); an explicit
// `intervalMs: 0` disables the timer, and `stop()` clears it. The
// heartbeat payload carries the pull-node snapshot (OS, labels, free
// CPU/RAM/slots, load, CLI login/account, capacity, running jobs) for
// whichever fields were configured; unset fields are omitted.

import {
  createHeartbeatMessage,
  createMessage,
  createNodeHeartbeat,
  MESSAGE_TYPES,
  PROTOCOL_ID,
} from "./protocol.js";

/** Default heartbeat cadence for worker nodes (15s). */
export const HEARTBEAT_INTERVAL_MS = 15_000;

export class Node {
  #now;
  #idGenerator;
  #budget = null;
  #timer = null;

  constructor({
    id = "node-1", capabilities = [], now = Date.now, idGenerator,
    os, labels, capacity, freeCpu, freeRamMb, freeSlots, load,
    cliLogin, cliAccount, runningJobIds = [], budget,
  } = {}) {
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
    this.os = os;
    this.labels = labels === undefined ? undefined : { ...labels };
    this.capacity = capacity === undefined ? undefined : { ...capacity };
    this.freeCpu = freeCpu;
    this.freeRamMb = freeRamMb;
    this.freeSlots = freeSlots;
    this.load = load;
    this.cliLogin = cliLogin;
    this.cliAccount = cliAccount;
    this.runningJobIds = [...runningJobIds];
    this.#now = now;
    this.#idGenerator = idGenerator;
    this.#budget = budget ?? null;
  }

  describe() {
    const described = {
      id: this.id,
      capabilities: [...this.capabilities],
      protocol: PROTOCOL_ID,
      running: this.running,
    };
    if (this.os !== undefined) described.os = this.os;
    if (this.labels !== undefined) described.labels = { ...this.labels };
    return described;
  }

  hello() {
    return createMessage(MESSAGE_TYPES.NODE_HELLO, this.describe(), {
      now: this.#now,
      idGenerator: this.#idGenerator,
    });
  }

  /** Heartbeat payload: nodeId/ts plus every configured snapshot field. */
  heartbeatPayload() {
    const payload = { nodeId: this.id, ts: this.#now() };
    if (this.capacity !== undefined) payload.capacity = { ...this.capacity };
    payload.runningJobIds = [...this.runningJobIds];
    if (this.os !== undefined) payload.os = this.os;
    if (this.labels !== undefined) payload.labels = { ...this.labels };
    if (this.freeCpu !== undefined) payload.freeCpu = this.freeCpu;
    if (this.freeRamMb !== undefined) payload.freeRamMb = this.freeRamMb;
    if (this.freeSlots !== undefined) payload.freeSlots = this.freeSlots;
    if (this.load !== undefined) payload.load = this.load;
    if (this.cliLogin !== undefined) payload.cliLogin = this.cliLogin;
    if (this.cliAccount !== undefined) payload.cliAccount = this.cliAccount;
    return payload;
  }

  setRunningJobIds(jobIds) {
    this.runningJobIds = [...(jobIds ?? [])];
    return this;
  }

  heartbeat() {
    // With a Linux budget attached, advertise the residual fit (protocol
    // capacity plus which weights still fit) and the reserved jobs. The
    // payload is built through the frozen v1 heartbeat contract, so it
    // carries `contractVersion` and every required field a v1 consumer
    // validates — a bare generic payload would be rejected there.
    if (this.#budget) {
      const ts = this.#now();
      const payload = createNodeHeartbeat(
        {
          nodeId: this.id,
          ts,
          capacity: this.#budget.capacitySnapshot(),
          runningJobIds: this.#budget.runningJobIds(),
        },
        { now: () => ts },
      );
      return createHeartbeatMessage(payload, {
        now: () => ts,
        idGenerator: this.#idGenerator,
      });
    }
    return createMessage(
      MESSAGE_TYPES.NODE_HEARTBEAT,
      this.heartbeatPayload(),
      { now: this.#now, idGenerator: this.#idGenerator },
    );
  }

  start({ intervalMs, onHeartbeat } = {}) {
    if (this.running) return this;
    this.running = true;
    const every = intervalMs ?? (typeof onHeartbeat === "function" ? HEARTBEAT_INTERVAL_MS : 0);
    if (every > 0 && typeof onHeartbeat === "function") {
      this.#timer = setInterval(() => onHeartbeat(this.heartbeat()), every);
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
