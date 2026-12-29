// Compatibility re-export: the standing Deck key store is public core
// (src/deck-keys.js, shipped in the npm tarball since NOT-1671). This
// private path remains for existing owner-checkout imports only.
export * from "../src/deck-keys.js";
