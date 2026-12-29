// Shared test helper: seed a standing Deck key into a dispatcher's key
// store so submits for that deck pass the `deck_key_missing` check.
//
// Accepts a JobDispatcher (its `setDeckKey` seam is used — the raw key
// store stays private to the dispatcher), a DeckKeyStore directly, or a
// dispatcher database path (a store is opened, seeded and closed).
// `deckIdOrIds` is one deck UUID or a list of them. There is no
// production default key: every suite that submits seeds explicitly here.

import { createDeckKeyStore } from "../private/standing-keys.js";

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
  if (typeof target?.setDeckKey === "function") {
    for (const deckId of deckIds) target.setDeckKey({ deckId, key });
    return;
  }
  if (typeof target?.set === "function") {
    for (const deckId of deckIds) target.set({ deckId, key });
    return;
  }
  throw new TypeError("seedDeckKey requires a dispatcher, a DeckKeyStore, or a database path");
}
