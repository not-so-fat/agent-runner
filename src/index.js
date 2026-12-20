// Main entry point. Re-exports the public surface of every subpath.
// Importing this module starts no service and performs no I/O.

export {
  PROTOCOL_NAME,
  PROTOCOL_VERSION,
  PROTOCOL_ID,
  MESSAGE_TYPES,
  createMessage,
  isKnownType,
  validateMessage,
  assertMessage,
  protocol,
} from "./protocol.js";
export { Dispatcher, createDispatcher } from "./dispatcher.js";
export { Node, createNode } from "./node.js";
export {
  AdapterRegistry,
  createAdapterRegistry,
  createMemoryAdapter,
} from "./adapters.js";
export { Client, createClient } from "./client.js";
