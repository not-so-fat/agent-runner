// Shared test helper: seed a standing Deck key into a dispatcher's key
// store so submits for that deck pass the `deck_key_missing` check.
//
// Accepts a JobDispatcher (its `deckKeyStore` is used), a DeckKeyStore
// directly, or a dispatcher database path (a store is opened, seeded and
// closed). `deckIdOrIds` is one deck UUID or a list of them. There is no
// production default key: every suite that submits seeds explicitly here.

import { createDeckKeyStore } from "../src/standing-keys.js";

export const SEEDED_DECK_KEY = "adg_test-seeded-key";

export function seedDeckKey(target, deckIdOrIds, key = SEEDED_DECK_KEY) {
  const deckIds = Array.isArray(deckIdOrIds) ? deckIdOrIds : [deckIdOrIds];
  if (typeof target === "string") {
    const store = createDeckKeyStore({ path: target });
    try {
      for (const deckId of deckIds) store.set({ deckId, key });
    } finally {
      store.close();
    }
    return;
  }
  const store = target?.deckKeyStore ?? target;
  if (typeof store?.set !== "function") {
    throw new TypeError("seedDeckKey requires a dispatcher, a DeckKeyStore, or a database path");
  }
  for (const deckId of deckIds) store.set({ deckId, key });
}
