// Transport/executor adapter registry plus an in-memory test double.
//
// An adapter is any object providing `send(message)`. The registry only
// stores and looks up adapters; it performs no I/O itself.

export class AdapterRegistry {
  #adapters = new Map();

  register(name, adapter) {
    if (typeof name !== "string" || name.length === 0) {
      throw new TypeError("adapter name must be a non-empty string");
    }
    if (adapter === null || typeof adapter !== "object" || typeof adapter.send !== "function") {
      throw new TypeError(`adapter ${name} must provide send(message)`);
    }
    this.#adapters.set(name, adapter);
    return this;
  }

  get(name) {
    return this.#adapters.get(name);
  }

  require(name) {
    const adapter = this.#adapters.get(name);
    if (!adapter) throw new Error(`unknown adapter: ${name}`);
    return adapter;
  }

  has(name) {
    return this.#adapters.has(name);
  }

  unregister(name) {
    return this.#adapters.delete(name);
  }

  list() {
    return [...this.#adapters.keys()];
  }

  /** Names alias for list(). */
  names() {
    return this.list();
  }
}

export function createAdapterRegistry() {
  return new AdapterRegistry();
}

/**
 * In-memory adapter double. Records every sent message in `sent`, delivers
 * sent messages to the subscribed listener, and lets tests push inbound
 * messages with `emit(message)`. Performs no I/O.
 */
export function createMemoryAdapter(name = "memory") {
  const sent = [];
  let listener = null;
  return {
    name,
    sent,
    async send(message) {
      sent.push(message);
      listener?.(message);
      return message;
    },
    onMessage(handler) {
      listener = handler;
      return () => {
        if (listener === handler) listener = null;
      };
    },
    emit(message) {
      listener?.(message);
    },
    async close() {
      listener = null;
    },
  };
}
