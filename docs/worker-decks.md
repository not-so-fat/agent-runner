# Shared worker-deck approvals — Runner/Box integration contract

Version: `agent-runner-worker-decks/1` (policy export/import),
`agent-runner-worker-decks-catalog/1` (Deck catalog).

This document is the versioned integration between this repository
(agent-runner, the dispatcher) and box (leader provisioning). It ships
with Runner support only: box switches provisioning, submit lookup and
the cutover steps to it in its own release. Until box activates it,
legacy operation is preserved — see "Activation" below.

## Model

An administrator approves worker decks **once per caller deck**. The
policy for a caller is an ordered, caller-first list of `{id, name}`
deck pairs: the caller deck itself first, then its approved worker
decks. Every leader grant bound to that caller shares the one policy —
personal and another leader using the same caller deck submit to the
approved workers by name (resolved box-side) or UUID, without a
per-leader approval list that could silently split the shared approval.

Approval is by deck **UUID** only. Names are display data: they are
refreshed from the Deck catalog by UUID, and a new deck reusing a name
never inherits the old deck's approval. v2 jobs stay UUID-only
(`deckId` is a UUID); name resolution happens in box, from the scoped
read below.

## Who derives what

- **Box admin integration** resolves names through the authenticated
  Deck catalog and invokes the local CLI with validated UUID/name
  pairs. Runner never looks names up in Deck.
- **The dispatcher** derives the caller from the grant registration
  (the managed binding below), never from the request or the job. It
  enforces current policy in the admission transaction and rechecks
  queued work at claim.
- **Leaders** read their caller's approved decks through the scoped
  read, which returns only `policy ∩ grant` for their own caller.

## Local CLI: `agent-runner worker-decks`

Operates on the dispatcher database (`--db <file>`, else the default
state dir), like `grant` and `deck-key`. No new service, no dashboard.

```
agent-runner worker-decks <caller> [<worker>... | --clear] [--json] [--meta]
                          [--catalog <file>] [--expected-revision <n>] [--db <file>]
agent-runner worker-decks <caller> --init ...
agent-runner worker-decks <caller> --refresh --catalog <file> ...
agent-runner worker-decks --export [--out <file>] ...
agent-runner worker-decks --import <file|-> [--catalog <file>] ...
```

Caller/worker references may be a deck UUID, a `name=uuid` or
`uuid=name` pair, or a plain name resolved through `--catalog`.
Show (caller only), exact replacement (workers), and `--clear`
(self-only) all print the caller-first `[{id, name}...]` JSON array —
the Deck 4.0.0 `worker-decks` CLI shape. `--meta` wraps the output as
`{"caller": {...}, "revision": n, "decks": [...]}` for CAS
reconciliation; `--expected-revision <n>` makes a write fail with
`worker_deck_revision_conflict` (writing nothing) when the stored
revision differs (0 = "no row yet" for first writes).

Rules, all fail-closed before anything is written:

- missing, unknown, orphan (not in a supplied catalog) or ambiguous
  (one name on two UUIDs, one UUID with two names, stale pair name)
  targets are rejected (`validation` / `worker_deck_ambiguous`);
- the caller listed as its own worker is rejected
  (`worker_deck_self_target`);
- duplicate workers are deduplicated by UUID, first occurrence wins;
- showing a caller with no policy row fails
  `worker_deck_policy_missing` — an explicit self-only row (from
  `--init` or `--clear`) is a real row and shows `[caller]`;
- `--init` creates a self-only row for a new caller and is inert when
  the row already exists. New callers are initialized explicitly;
  there is no implicit row creation at submit.

`--refresh --catalog <file>` updates display names by UUID from a
refreshed catalog without changing the approved UUIDs, their order, or
the revision. Box runs it at setup and on catalog change; until a
rename is refreshed, name-based submission uses the stored (stale)
name only for the same UUID — never for a new UUID reusing the name.

## Managed grant binding

`agent-runner grant issue --owner leader:<name> --deck <self>
[--deck <worker>...] --caller <self> --caller-name <name>` binds the
grant to its caller deck at provisioning. The binding is recorded in
the dispatcher database (`runner_grants.caller_deck_id`); the
authenticated grant rebuilt by the dispatcher carries `callerDeckId`,
and the dispatcher derives the policy caller from that registration.

- Box provisions `grant issue --owner leader:<name>` with self first,
  using the caller's policy list (`worker-decks` show) for the deck
  set and standing-key setup.
- `--keep-if-unchanged` keeps the existing reference when the deck
  list and caller binding already match (Runner 0.9.0 `grant issue`
  rotates on every issue): it prints `{..., "unchanged": true}` with
  no reference. Any drift rotates and returns the fresh reference;
  box must store it and refresh the affected leaders' references
  before resuming submissions. Reconciliation is reported incomplete
  until every affected leader has the refreshed grant; retry against
  the current policy revision (`--meta` / `--expected-revision`).
- Additions require key readiness: Runner must hold the worker's
  standing Deck key (`deck-key set`) and the leader's grant must list
  the deck before submissions to it can succeed.
- Grants issued without `--caller` are standalone: Runner leaves them
  alone and they keep legacy grant-membership behaviour indefinitely.
  A policy edit for one caller never revokes or alters a grant shared
  by other callers, and never touches standalone grants.

## Scoped read (leader-facing)

`SubmitClient.listWorkerDecks()` (owner RPC `workerDecks.list`,
authenticated exactly like submit) returns
`{callerId, revision, decks}` where `decks` is the caller-first
policy array intersected with the presenting grant's provisioned
decks, in policy order. Workers approved for the caller but not yet
provisioned on this grant are excluded — box surfaces an addition
only after grant reconciliation. A bound caller with no policy row
(or any leader caller after migration completes) fails
`worker_deck_policy_missing` rather than returning an empty list.
From the CLI, `agent-runner worker-decks [--json]` with no caller, under
the same owner environment as submit (`AGENT_RUNNER_OWNER_ID`,
`AGENT_RUNNER_GRANT_REFERENCE`, optional `AGENT_RUNNER_GRANT_ID`,
`AGENT_RUNNER_DISPATCHER`), prints the `decks` array; `--meta` prints
`{callerId, revision, decks}` (the RPC shape). Write flags are refused there.
Workers get no policy write interface: the write surface is the local
CLI on the dispatcher host only.

## Enforcement semantics (dispatcher)

Retained grant membership (`src/protocol.js`) plus current caller
policy, checked:

1. **At admission**, inside the submit transaction: a new job is
   stored only if its deck is the caller or a currently approved
   worker *and* is listed on the submitting grant. A removal takes
   effect on commit even for a stale grant that still lists the deck.
2. **At claim**, inside the claim transaction: queued work admitted
   under a caller is claimed only while current policy still approves
   its deck. A removed target's queued jobs stay queued (blocked,
   never claimed); other queued work proceeds.
3. **Already-running sessions are not rechecked**: a claimed job
   finishes under its existing fence/access rules after a clear.

Legacy preservation: a leader grant with no caller binding is
policy-enforced only once its caller deck has a policy row or
migration has completed; before that it behaves exactly as before.
Standalone (non-leader, unbound) grants are never policy-enforced.

`submit --dry-run` reports the same policy verdict
(`worker_deck_not_approved` / `worker_deck_policy_missing`) when it
can evaluate policy locally.

Error codes added: `worker_deck_policy_missing`,
`worker_deck_not_approved`, `worker_deck_revision_conflict`,
`worker_deck_import_conflict`, `worker_deck_ambiguous`,
`worker_deck_self_target`. These pass through the HTTP owner RPC and
the typed client unchanged so box can reconcile and retry.

## Migration: atomic import/export

Export (`worker-decks --export`) emits every stored caller — including
self-only and dormant callers with no grants or jobs — as:

```json
{
  "contract": "agent-runner-worker-decks/1",
  "version": 1,
  "migrationId": "optional-operator-label",
  "callers": [
    { "caller": {"id": "...", "name": "leader"},
      "workers": [{"id": "...", "name": "planner"}],
      "revision": 1 }
  ]
}
```

Import (`worker-decks --import <file|-> [--catalog <file>]`) accepts
that shape plus legacy shapes: per-caller caller-first arrays
(`{caller, decks}` / `{callerId, workers}`), a bare array of
caller-first arrays, and a bare `{<callerUuid>: [{id,name}...]}`
object (the raw legacy Deck CLI answer per caller — where the legacy
CLI substituted an ID for a deleted name, that ID must still resolve
against `--catalog`, or the import stops on the orphan). Import is
one transaction and records migration completion
(`worker_deck_meta`):

- identical reruns are inert (no revision bump, `unchanged` counts);
- any differing existing row conflicts
  (`worker_deck_import_conflict`) and rolls back the whole import —
  import never overwrites newer Runner edits; post-migration edits go
  through the replace CLI with `--expected-revision`;
- with `--catalog`, every caller/worker UUID must be in the catalog
  and pair names must match it (orphans/stale names stop the import);
- porting back is the reverse: `--export` from Runner, compared
  caller-by-caller (caller, worker UUIDs, resolved names, including
  self-only rows) against the source before any revert.

Migration fixtures live in `test/fixtures/worker-decks/`
(`catalog.json`, `legacy-export.json`).

## Cutover / rollback (box-owned runbook, Runner mechanics)

1. Ship capable Runner first; freeze legacy approval edits. Export
   each legacy caller's JSON answer once, enumerate every stored
   caller plus configured leader decks (dormant included), and compare
   against raw approval IDs and the live catalog (orphan IDs or grant
   drift stop the cutover; never union conflicting lists).
2. `worker-decks --import` the compared export in one transaction;
   verify `worker-decks --export` matches and scoped reads return the
   same authorized UUID sets per leader as before.
3. Switch box provisioning (managed `--caller` binding +
   `--keep-if-unchanged`), standing-key enumeration, name→UUID submit
   lookup (scoped read), version pins and runbooks together; disable
   legacy writers. No fallback to legacy approvals after cutover.
   Runner-side, activation is exactly: policy rows exist for the
   callers, grants are bound, and the recorded migration completion
   makes missing rows fail closed for leader callers.
4. Rollback before reopening edits: switch box back with the legacy
   store intact (kept read-only through rollback). After edits have
   reopened, pause submissions, `--export` current Runner policy,
   reconcile grants, compare again, and only then revert; if parity
   fails, keep submissions paused.
5. Retire the legacy Deck CLI/store only after all consumers pass
   without it; keep the rollback export until the previous box
   release is retired.

## Evidence

`node --test test/worker-decks.test.js` covers: show/replace/clear
persistence across restart with invalid-target/stale-revision/
missing-row failures; two bound grants sharing one caller policy with
a third caller refused despite a held planner key, and clear blocking
stale admissions and queued claims while self, standalone grants and
running sessions survive; atomic import of self-only/dormant callers
with inert reruns, rollback on conflict, export parity, scoped-read
intersection, missing-migrated-row failure, and rename/name-reuse.
