// Compatibility re-export: the Deck MCP endpoint client is public core
// (src/deck-mcp.js, shipped in the npm tarball since NOT-1671). This
// private path remains for existing owner-checkout imports only.
export * from "../src/deck-mcp.js";
