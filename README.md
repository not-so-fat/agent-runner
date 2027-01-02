# agent-runner

Use the Node.js scheduler and worker runtime to submit a job and follow it to completion.
Install the CLI (currently `0.16.1`) with Node.js 22.5 or later.

```sh
npm install -g @not-so-fat/agent-runner
agent-runner --help
```

[Start a dispatcher and worker](#production-transport-dispatcher-and-node-daemons)
or see [ARCHITECTURE.md](ARCHITECTURE.md) for responsibilities, interfaces,
state and deployment options.

## Entry points

| Subpath | Purpose |
| --- | --- |
| `@not-so-fat/agent-runner` | Main entry; re-exports every subpath surface. |
| `@not-so-fat/agent-runner/protocol` | Versioned wire protocol (`PROTOCOL_VERSION`, message types, validation). Side-effect free: loading it starts no service. |
| `@not-so-fat/agent-runner/dispatcher` | In-memory job dispatcher with an injectable clock. |
| `@not-so-fat/agent-runner/node` | Worker node descriptor, hello/heartbeat messages, explicit start/stop, and `LocalWorker`: one local pull worker from claim through cleanup. |
| `@not-so-fat/agent-runner/adapters` | Adapter registry, an in-memory adapter double, and the unified Claude/Codex/Cursor/Muse launch adapters. |
| `@not-so-fat/agent-runner/client` | Generic request/response client plus the typed submit client (`createSubmitClient`) over an injected transport. |
| `@not-so-fat/agent-runner/contract` | Job contract v2 (the only contract accepted): `validateJobV2` and the submit door (`prepareJobSubmission`). A v1 job is refused at the door naming the retired version. |
| `@not-so-fat/agent-runner/fixture` | Deterministic in-memory fixture transport built from the golden vectors; accepts only v2 jobs. |
| `@not-so-fat/agent-runner/mcp` | Leader MCP tools (including Dealer stream/completion) over a typed submit client. |
| `@not-so-fat/agent-runner/jobs` | Durable SQLite job queue / loopback dispatcher: authenticated submit/status/list/wait/cancel/resume/transfer, idempotent by owner/key, fenced claim/terminal hooks, transactional callback outbox. |
| `@not-so-fat/agent-runner/failure` | Structured adapter-failure capture: capped (last 64 KiB / last 200 lines per stream) and secret-scrubbed stdout/stderr tails with exit code/signal, sign-in and usage-limit error classification (with provider reset parsing), stored on failed job records and exposed through status snapshots and terminal events. |
| `@not-so-fat/agent-runner/callback` | Terminal-callback hook invocation: opaque wake target + run id argv, exit-0 acknowledgement, exponential backoff. |
| `@not-so-fat/agent-runner/leases` | Pull-node client: single-use enrol, identity-bound credential, outbound claim, 15s heartbeat snapshot, 180s fenced lease. |
| `@not-so-fat/agent-runner/linux-budget` | Linux worker units with no local throttle: running-job ledger advertising unbounded capacity, worker units as first OOM victims, systemd slice/unit properties, fail-closed transient-unit launcher over an injected runner. |
| `@not-so-fat/agent-runner/darwin` | Mac process groups, pressure telemetry and shared caffeinate leases. |
| `@not-so-fat/agent-runner/eligibility` | The one eligibility rule (`eligibility(job, node)`) deciding submit, claim and status, plus node compatibility and version comparison. |
| `@not-so-fat/agent-runner/quota` | Centralized runtime quota probes by provider account: one deduplicated allowance per (client, account) across every machine sharing it, 60s freshness, reset propagation, `unknown` on stale/failed probes, credentials kept local and out of diagnostics. |
| `@not-so-fat/agent-runner/fleet` | Fleet snapshot projection (healthy/drained nodes, running jobs, queue reasons, per-account quota counted once, node-profile conformance) and the deduplicated health-event log (`node_lost` / `login_expired` / `account_capped` / `node_nonconforming`) with cursor replay. |
| `@not-so-fat/agent-runner/node-profile` | The one `node-profile/1` the dispatcher serves (standalone default unless configured) and the shared check a node runs at startup and every five minutes under its job identity — tool/client versions, PATH, writable home and scratch — also behind `agent-runner node doctor`. |
| `@not-so-fat/agent-runner/http` | Production loopback HTTP transport: dispatcher server, SubmitClient transport and node RPC client. |
| `@not-so-fat/agent-runner/grants` | Durable leader grant registry (hashed references, registry-bound decks). |
| `@not-so-fat/agent-runner/service` | Dispatcher and pull-node daemons behind `dispatcher --bind` and `node --name`. |
| `@not-so-fat/agent-runner/workspace` | Disposable GitHub checkouts with per-run credentials: exact repository/ref grant validation, job-scoped git transport, checkout-SHA verification, authorized-branch push, and cleanup on failure/cancel/dispose. |

The package also installs an `agent-runner` binary:

```sh
agent-runner --version   # prints 0.16.1
agent-runner protocol    # prints agent-runner/0.16.1
agent-runner --help
```

Consumers negotiate on the protocol version:

```js
import { PROTOCOL_VERSION } from "@not-so-fat/agent-runner/protocol";
// PROTOCOL_VERSION === "0.16.1"
```

## v1 contracts

The protocol and main entry points also publish versioned v1 contract
schemas and validators (`CONTRACT_VERSION` is `"1.0.0"`; only major 1 is
accepted, any other major fails validation):

- **Job (stored)** — the expanded v2 job: client, prompt, mode
  (`readonly`/`edit`), deck UUID, workspace ref, and the optional v2
  fields (`model`, `effort`, `outboxReturn`, `result`, `placement`,
  `audit`, `resumeSessionId`, `wakeTarget`). Runner-known facts are
  never job fields: owner, grant and account bindings live on the
  dispatcher record, the submission time is the record timestamp, and
  the scope a mode needs is derived from `mode`.
  `SCHEMAS.job` publishes the required fields plus the optional
  fields (together: `SCHEMAS.job.fields`). The schema is closed: `validateJob` rejects
  an unknown top-level field by name, so a typo cannot queue a job
  whose setting would be silently ignored. Every retired v1 job field
  (`idempotencyKey`, `owner`, `grantId`, `accountId`, `profileId`,
  `requiredScopes`, `constraints`, `outbox`, `callback`, `createdAt`,
  `resumeAffinity`, `dealerJob`) is no longer declared, validated or
  read: a job carrying one is refused by name as an unknown field. `model` is passed
  verbatim to the runtime CLI, and `effort` becomes that CLI's effort
  pin at launch — Claude `--effort`, Codex
  `-c model_reasoning_effort="…"`, Muse `--reasoning-effort`. Effort
  is validated at submit against the runtime named by `clientId`:
  a runtime with no effort flag (Cursor) or a value outside that
  runtime's list (`RUNTIME_EFFORTS`, the same table the launch
  adapters use) is refused at admission with a named error, never
  silently dropped at launch. An effort pin whose `clientId` does
  not name a launch runtime (`claude`, `codex`, `cursor`, `muse`) —
  e.g. an aliased deck client id — is likewise refused at admission:
  the launching node would map that alias to its own configured
  default runtime, which admission cannot determine (it may be
  Cursor, with no effort flag), so the pin must not be admitted to
  fail only after claim. Jobs without an effort pin are unaffected
  by this rule.
  `validateJob`, `validateJobForGrant`, `createJobMessage`.
- **Grant** — subject, scopes (`job.readonly`, `job.edit`, `node.enrol`,
  `node.heartbeat`, `node.claim`, `events.read`, `events.write`,
  `grant.issue`, `grant.renew`, `grant.revoke`), issue/renew/revoke on
  virtual time. Grants carry an opaque `reference`, never a reusable secret;
  validators reject secret-bearing keys anywhere in a payload.
- **Node** — enrol, heartbeat and claim, plus the
  lease fence (`fencingToken`) a claim is bound to; stale fences fail.
  Enrol/heartbeat also carry optional pull-node snapshot fields — `os`,
  `labels`, `freeCpu`, `freeRamMb`, `freeSlots`, `load`, `cliLogin`,
  `cliAccount`, `runtimeCapabilities` — and `kind` (`local-vps` by default; `tailnet-mac` for
  remote Mac pull nodes, admitted only through the authenticated
  tailnet transport and only for explicitly remote-opted-in work).
  `runtimeCapabilities` is the node's live client/model capability view
  (see "Eligibility and runtime capabilities" below): per-client sign-in
  state/reason strings, booleans and provider names only, never a
  credential value or probe output. Enrol/heartbeat also carry
  `runnerVersion`.
- **Events** — sequenced log/artifact/status/terminal events per job with
  cursor encoding and replay (`createCursor`, `replayEvents`). Statuses are
  `queued` (reason required), `running`, `completed`, `failed`, `canceled`
  and `lost`.
- **Attempts** — Dealer attempt submit/completion. When a current lease is
  supplied (`{ lease, now }`), `leaseId`, `jobId`, `nodeId` and
  `fencingToken` are cross-checked against the lease fence; stale fences
  fail.

Golden Deck (readonly/edit) and Dealer (submit/completion, enrol, heartbeat,
claim, sequenced events) vectors ship as `GOLDEN_VECTORS` from the protocol
entry point and round-trip in `test/protocol.test.mjs`.

## Job contract v2

Use the [job schema and examples](ARCHITECTURE.md#contracts) with
`validateJobV2` from `@not-so-fat/agent-runner/contract` to check a job
before submitting it. Files in `contract/vectors/reject/*.json`
carry the expected error code for jobs the door refuses (a top-level
`labels`, a deck-name `deckId`, `model: null`, `model: ""`, an empty
`placement` object, and v1 jobs).

A v2 job carries only what the caller decides:

- **Required:** `contractVersion` (`"2.0.0"`), `id` (the submitter's job
  id and the per-owner dedupe key), `clientId`
  (`claude|codex|cursor|muse`), `mode` (`readonly|edit`), `deckId` (a deck
  **UUID** — a deck name fails `invalid_job: deckId must be a deck UUID`),
  `workspace` (`{path}` for a local folder or `{repository, ref, sha}` for
  a checkout) and `prompt`.
- **Optional:** `model` and `effort` (omitted when unset — `null` or `""`
  is rejected at submit; effort is checked against the named runtime),
  `wakeTarget`, `result` (`{path}` — the worker result file whose fenced
  `agent-result` outcome decides completion; see contract/agent-result.md),
  `placement`
  (`{host, remote, node}`; must carry `host`, `remote: true`, `node`, or a
  combination — an empty
  `placement` object is rejected `invalid_job` naming `placement`. A
  `host` pins the job to that host. `remote: true` with **no** host makes
  a self-contained job eligible on any capable node, including nodes not
  on the dispatcher's host — Runner then picks the least busy one (see
  "Eligibility and runtime capabilities"). `node` pins the job to the one
  named node (a node id): the job runs on that node or not at all, and
  the pin is itself the remote opt-in for that node only, so
  `placement: {node}` alone is valid. A submit naming a node that is not
  enrolled is refused `unschedulable`, naming the node and listing the
  enrolled node ids, and stores nothing. Absent placement means
  Runner's default host only; a local-folder
  `{path}` job that may run off the dispatcher's host — a non-default
  `placement.host`, `placement: {remote: true}` with no host, or a
  `placement.node` whose `placement.host` is not the dispatcher's host —
  requires `outboxReturn`, while a
  `{repository, ref, sha}` checkout returns its work through the fenced
  publish of `workspace.ref` and needs none), `outboxReturn` (unchanged from v1),
  `resumeSessionId` (pins the job to the node that ran the session),
  `inputFiles` (staged files a node delivers into a repository checkout;
  see "Input files" below) and `audit` (a free object, stored and never
  read — with one narrow exception: at claim time Runner may read only
  its `issueId`/`role`/`attemptId` correlation strings so a fresh attempt
  can yield to another node after an infrastructure failure; see
  "Eligibility and runtime capabilities"). No other audit field is read,
  node hints inside `audit` are never honoured, and no new contract
  field steers placement.
  `requires` names capability strings a claiming node must offer
  (the pilot is `tool:browser`, the node's browser MCP server — see
  "Eligibility and runtime capabilities"); the measured v2 names
  `os`, `arch`, `container`, and `xcode` are enforced against a node's
  conforming v2 report at submit and claim (fail closed on missing
  facts) — see docs/node-report.md (`contract/node-report.schema.json`).

Runner-known facts are **not** in a v2 job — and not on the stored job
either: `owner` and `grantId` come from the authenticated grant onto
the dispatcher record, `accountId`/`createdAt` are record columns,
the wake handle is the record's wake-target column (default
`job-events:<id>`), and there is no deduplication key field — a repeat
submit with the same owner and `id` returns the first job. An unknown
top-level field is rejected by name with `invalid_job` (so a caller sending
`labels` fails naming `labels`, never queues silently).

**Contract v1 is retired at the submit door.** A job whose
`contractVersion` major is 1 is rejected with
`invalid_job: contractVersion 1 is retired; send 2.0.0` and nothing
is stored. There is no converter: each fact has the one v2 field
(runtime and model are `clientId`/`model`, effort is the top-level
`effort`, placement is `placement`, resume is `resumeSessionId`, the
wake handle is `wakeTarget`), and Runner-known facts are derived at
the door from the authenticated grant and clock onto the dispatcher
record, never read from a submitted job and never stored on the job.
A grant's deck list is matched by UUID only: a
`deckId` that is a deck name fails validation, and a grant whose
deck list holds only names authorizes no deck. Everything after the door reads the stored job:
runtime and model come from `clientId` and `model` only — the old
eight-place runtime/model lookup across job/launch
fields is gone.

**Dry run.** `agent-runner submit --dry-run --job <file>` runs the job
through the same door — validation, the grant check, the deck check and
(when a local dispatcher database is present to read) the standing Deck
key check (`deck_key_missing` when the dispatcher
holds no key for the job's deck; see "The node's Deck MCP endpoint" below) —
prints `{ "accept": true, ... }` or the reject code, exits nonzero on
reject, and stores nothing (also available in-process as
`JobDispatcher.dryRunSubmit`). Without a local dispatcher database the
CLI cannot see a remote dispatcher's key store, so it does not invent a
`deck_key_missing` verdict: it accepts with a `note` that standing Deck
key presence is checked at the dispatcher at real submit. The grant is resolved from a configured
leader (`AGENT_RUNNER_LEADERS`), the fixture grant under `--fixture`, or
— for an opaque grant id — the local grant registry when the dispatcher
database is present locally; otherwise the door validates the job alone
and the dispatcher applies the deck binding at real submit. No eligibility/capability step runs yet.

**Result-based completion and the failure shape.** A job carrying
`result.path` completes by the worker's own verdict, read on the node
that ran it: the file at that workspace-relative path must contain a
fenced `agent-result` JSON block (schema `agent-result/1`, named in
`contract/agent-result.md`) whose `outcome` is `done|partial|blocked|failed`.
Exit 0 with `done`/`partial` completes; `blocked` fails
`worker_blocked` and `failed` fails `worker_failed`, each with the
block's `summary` as the reason; a missing file fails `result_missing`,
an unreadable outcome `result_invalid`, and a nonzero CLI exit
`adapter_exit` (the result is not read). A job with no `result` keeps
the exit-code rule. Every
failed terminal job carries one shape in its status snapshot and its
terminal event: `{ status, failure: { code, reason } }` (adapter exit
code/signal and capped tails ride alongside `code`/`reason`).

Focused evidence: `node --test test/contract.test.mjs` — every golden
vector validates against the schema, every reject vector fails with its named code, a
v1 job is rejected at submit with the retired-version message and
nothing stored, a v2 submit takes its owner from the grant and
dedupes by owner+id with no second row, a v2 job submitted end to
end is claimed and completes, and the CLI dry-run prints
accept/reject without storing.

## Input files

A repository-checkout job (`{repository, ref, sha}` workspace) may declare
`inputFiles`: files the submitter stages with the dispatcher first and a
node delivers into the checkout under its claim fence before launch (see
"Node delivery" below). `inputFiles` with a `{path}` workspace
is rejected `invalid_job` naming `inputFiles`. The declaration is identity
only — an optional array of `{path, sha256, sizeBytes}` objects with no
other keys, and no bytes ever ride in the job:

- `path` is a relative POSIX path: every segment matches
  `^[A-Za-z0-9._-]+$`, no segment is `.` or `..`, the first segment is not
  `.git`, and no two entries share a path.
- `sha256` is 64 lower-case hex characters.
- `sizeBytes` is an integer from 1 to 104857600 (100 MiB) per file, and
  the entries total at most 262144000 bytes (250 MiB). Both limits refuse
  `invalid_job` naming `inputFiles`, as do the path rules above.

**Staging.** `stageInputFile({sha256, sizeBytes, offset, dataBase64})` on
`JobDispatcher`, over the owner HTTP door (`job.inputFile.stage`), and on
the typed client (`SubmitClient.stageInputFile`, plus
`stageInputFileBytes` for a whole in-memory file) is authenticated exactly
like submit. Each call carries at most 4194304 raw bytes; `offset` must
equal the bytes already held for that owner and `sha256`, and repeating
the last accepted call is a no-op. Staging a file already held complete
for that owner returns at once without bytes. On the final piece the
dispatcher checks size and SHA-256 and keeps the file; a mismatch discards
it with `input_file_integrity_mismatch`, and a piece at the wrong offset
is refused (`input_file_offset_mismatch`) with the held bytes unchanged.
Staged bytes live in an `input-files/` directory beside the dispatcher
database (mode `0700`, no new setting), keyed by content.

**Submit and read.** A job whose `inputFiles` names a file not staged by
the same owner with the same `sha256` and `sizeBytes` is refused
`input_file_missing` naming the path, and no job row is written; on accept
the files are bound to the job in the same transaction. A node reads them
back with `readInputFile({jobId, nodeId, credential, attemptId,
fencingToken, sha256, offset, length})` (also in `NODE_RPC_METHODS`),
returning `{dataBase64, eof}` at most 4194304 raw bytes a call, allowed
only under the job's current claim fence and worker credential — a stale
fence, a wrong credential, or a terminal job fails with the existing
fence errors and returns no bytes. A job's files are deleted when the job
reaches a terminal status (completed, failed, canceled or lost); a staged
file never bound to a job is deleted 24 hours after staging.

**Node delivery.** `LocalWorker` delivers a job's declared input files
into its prepared repository checkout after `WorkspacePreparer.prepare`
succeeds and before the client is launched: it fetches each file with
`readInputFile` through the worker's dispatcher handle (the same handle
for an in-process dispatcher and a remote node, under the claim fence),
writes it to `<checkout>/<path>` creating parent directories, and checks
the received size and SHA-256 against the declaration. Each delivered
path is appended as `/<path>` to `<checkout>/.git/info/exclude`, so
`git status` stays clean in the checkout and the delivered bytes can
never be committed or pushed. After a successful delivery the run emits
one transcript event,
`{"kind":"workspace","status":"inputs_ready","files":<count>,"bytes":<total>}`.
Any delivery failure — the path already exists in the checkout, a parent
directory that is a symlink or resolves outside the checkout, a read
error, or a size or checksum mismatch — ends the job `failed` with
`failure.code: workspace_input_failed` and a reason naming the path: the
client is never launched, partly written files are removed, and the
checkout is disposed exactly as for any other setup failure. A cancel
arriving during delivery is checked between chunks and ends the job
`canceled` (`workspace_aborted`) instead, with the same cleanup and no
launch. A job with
no `inputFiles` makes no `readInputFile` call and its event stream is
unchanged, and there is no delivery into `{path}` workspaces. A node's
capability report carries `inputFiles: true`
(`discoverLocalCapabilities`), which is what makes such a job eligible
on it (next paragraph).

**Eligibility.** A job with a non-empty `inputFiles` is `never` on a node
whose capability report lacks `inputFiles: true`, with reason
`incompatible: node cannot deliver input files` (checked with check 1) —
so a submit with no capable node is refused `unschedulable` carrying that
reason. A job without `inputFiles` is unaffected on every node. A current
node reports `inputFiles: true` (see "Node delivery" above), so such a
job is accepted and claimed by it.

**CLI.** `agent-runner submit --job <file> --input-file <path>=<local
file>` (repeatable) stages each local file, then submits. A
`--input-file` whose path is not in the job's `inputFiles`, or an
`inputFiles` entry with no `--input-file`, fails before any call with
`invalid_job` naming `inputFiles`.

Error codes: `invalid_job` (contract and CLI binding refusals),
`input_file_missing` (submit naming an unstaged/other-owner/wrong-size
file), `input_file_integrity_mismatch` (final-piece size/SHA-256
mismatch; the file is discarded), `input_file_offset_mismatch` (wrong
staging offset), `workspace_input_failed` (node-side delivery into the
checkout failed, naming the path; the client never launched), plus the existing fence errors on read (`stale_fence`,
`unauthorized`, `already_terminal`).

## Typed submit client, CLI and MCP tools

`createSubmitClient` (from `client`, and re-exported by the main entry)
exposes typed operations over one injected transport, authenticated for one
owner at construction — pass a v1 `grant` object, or `grantId` +
`authReference` for an opaque credential. The credential travels only in
the request envelope and never appears in results or errors. `wakeTarget`
is an opaque caller-owned handle passed through untouched.

- `submit(job, { wakeTarget })` — queued acknowledgement with run ID,
  queued reason and cursor; idempotent by (owner, job id), scoped per
  owner and grant.
- `status(jobId)`, `list()` — status snapshots (queued carries its reason).
- `wait(jobId, { cursor, onEvent, signal })` — blocks on streamed events
  until the terminal event; it subscribes and issues one replay request,
  never polling status.
- `cancel(jobId)` — resolves with the terminal result actually reached.
- `resume(jobId, { cursor, wakeTarget })` — events after the cursor plus
  the next cursor; rejects with `ResumeUnavailableError`
  (`resume_node_unavailable`) when the resume node is unavailable, and
  `OwnerAuthError` (`owner_unauthorized`) on owner/grant failures.
- `capacity()`, `drain({ nodeId })` — capacity snapshots.
- Dealer primitives: `stream(jobId, { cursor, onEvent })` (replay then
  live sequenced events to terminal) and `completeAttempt(completion,
  { submit, lease })`.

The same client backs the CLI submit commands and the leader MCP tools, so
both submit the same fixture to one job:

```sh
agent-runner submit --fixture            # runId, queued reason, cursor
agent-runner resume <runId> --cursor <cursor> --fixture
agent-runner wait <runId> --fixture      # streams events to terminal
agent-runner mcp --fixture               # MCP tools over stdio JSON-RPC
```

`--fixture` selects the in-memory fixture transport
(`createFixtureTransport`, golden vectors, virtual time, no service;
it accepts only v2 jobs);
without it the commands use the dispatcher daemon (see "Production
transport" below). MCP
tools mirror the typed operations: `submit_job`, `job_status`, `list_jobs`,
`wait_job`, `cancel_job`, `resume_job`, `transfer_job`,
`retarget_job_callback`, `job_capacity`, `drain_jobs`, `fleet_snapshot`,
`fleet_health_events`, plus `dealer_stream` and `dealer_complete`.
Focused evidence lives in `test/client.test.mjs`.

### Leader grants (scoped per-leader Runner grants)

A leader submits as its own owner — `leader:<name>` — under a distinct
grant provisioned for that leader alone. The exact contract a consumer
(such as agent-box) builds against is:

| Field | Value |
| --- | --- |
| Owner id | `leader:<name>` — the grant subject; recorded as the job record's owner, never a job field |
| Grant id | `grant-leader-<name>-edit-1` — recorded as the job record's grant binding, never a job field |
| Grant subject | `{ kind: "leader", id: "leader:<name>" }` |
| Grant scopes | exactly `["job.edit", "job.readonly"]` |
| Grant deck binding | grant `deckIds` = non-empty list of provisioned decks (trusted configuration, see below): the leader's own deck first, then owner-approved worker decks; a legacy grant instead carries `deckId` (the leader's own deck), which normalizes to the singleton list `[deckId]` and is kept on provisioned grants as the first `deckIds` entry |
| Job | `mode: "edit"` or `"readonly"` (the required scope is derived from the mode), and `deckId` — a deck UUID — equal to one of the grant's provisioned `deckIds`; an unlisted deck is rejected and queues no job |
| Grant reference | an opaque, per-leader provisioned value (see below) |

**Provisioning.** The operator explicitly configures each leader name
together with the decks that leader may submit to, and creates one grant
per leader with
`createLeaderGrant(name, { reference, deckIds, expiresAt })` (from the
protocol entry point, also re-exported by the main entry;
`leaderOwnerId(name)` / `leaderGrantId(name)` derive the owner and grant
ids). `deckIds` is a non-empty list: the leader's own deck first,
followed by any owner-approved worker decks that leader may dispatch to
(for example `deckIds: ["leader", "planner"]` lets one personal grant
submit work on both the `leader` deck and the listed `planner` worker).
The legacy single-deck form `createLeaderGrant(name, { reference, deckId,
expiresAt })` still works and normalizes to the singleton
`deckIds: [deckId]`. Both the `reference` and the deck binding are
required trusted configuration: the `reference` is a provisioned secret
held by the Runner and presented by the client — it is never derived
from the leader name and never appears in this README, results, or
errors — and the provisioned decks are never copied from a submitted
job; provisioning without a `deckId`/`deckIds`, with an empty `deckIds`
list, or with an empty deck entry fails closed. There is no wildcard:
authorization is exact membership of the job's `deckId` in the grant's
`deckIds`. Provisioning only builds
the grant record; registering it with the Runner is a separate operator
step (for the fixture transport, seeding `additionalGrants` in
`createFixtureTransport`). Grants are never minted from caller-supplied
names at submit time: an unconfigured `leader:<name>` has no grant, and
presenting another leader's valid grant under a different owner fails the
Runner's subject check with `owner_unauthorized` and queues no job. The
same valid grant aimed at any deck not listed in its `deckIds` likewise
fails — `owner_unauthorized` at the Runner authentication path, job
validation at the typed client and the dispatcher — and queues no job.
In `--fixture` mode only, references
are public test doubles (`grant-ref-leader-<name>-edit-1`, like the golden
grant references) unless `AGENT_RUNNER_GRANT_REFERENCE` supplies the
provisioned value.

**Selection.** A submit client is constructed with the leader's own grant
— `createSubmitClient({ transport, grant })` defaults the owner to the
grant subject — or with the opaque pair `{ ownerId: "leader:<name>",
grantId: "grant-leader-<name>-edit-1", authReference }` (the Runner then
enforces the deck binding server-side). The CLI selects the same way from
configuration: `--owner leader:<name>` (or
`AGENT_RUNNER_OWNER_ID=leader:<name>`) plus `AGENT_RUNNER_LEADERS`, which
lists one entry per leader separated by commas, with the decks for one
leader separated by pipes (`<name>:<deck>[|<deck>…]` — first the leader's
own deck, then owner-approved worker decks). Quote the value so the
shell keeps the separators together:

```sh
AGENT_RUNNER_LEADERS='personal:leader|planner,other:second'  # multi-deck
AGENT_RUNNER_LEADERS='personal:leader'                        # legacy (single deck)
```

That picks the named leader's deck-bound grant, with
`AGENT_RUNNER_GRANT_REFERENCE` presenting its reference; an entry without
its deck, with an empty deck entry (such as `personal:leader|`), or with
a duplicate leader name fails closed — there is no fallback to a deck
taken from the submitted job, and a job aimed at an unlisted deck is
denied with `owner_unauthorized` and queues no job. A legacy
single-deck entry (`personal:leader`) admits only the `leader` deck and
denies the `planner` worker deck. There is no deck-owner fallback either:
a leader owner never submits under the deck grant, and the accepted job
retains the leader identity in its stored `owner` (a job a personal
leader dispatches to the `planner` worker deck still stores owner
`leader:personal`).

**Revocation.** Each leader grant is independently revocable: replace the
Runner's record with `revokeGrant(grant, { now })` (or remove it from the
Runner's grant store / the configured leader list). A revoked or removed
grant then fails `owner_unauthorized` on every operation while other
leaders' grants are unaffected; rotation is registering a replacement
record with a fresh reference, which supersedes the old reference.
Focused evidence: `node --test --test-name-pattern="leader grant"
test/client.test.mjs test/protocol.test.mjs` — the configured leader
submits successfully through the Runner as itself to its bound deck, one
personal grant admits both its own `leader` deck and the listed
`planner` worker deck while retaining owner `leader:personal`, the same
valid grant presented by an unknown leader fails `owner_unauthorized` and
queues no job, and the same grant aimed at an unlisted deck is rejected
(`owner_unauthorized` at the Runner, job validation at the client and
dispatcher) and queues no job; the CLI cases exercise
`AGENT_RUNNER_LEADERS='personal:leader|planner,other:second'` and the
legacy `AGENT_RUNNER_LEADERS='personal:leader'`, which accepts `leader`
and denies `planner`.

## Durable job queue (`@not-so-fat/agent-runner/jobs`)

`JobDispatcher` persists stored jobs and their sequenced events in SQLite
(`node:sqlite`, no dependencies) and exposes an in-process loopback handler
(`handle({ method, path, query, body, principal })` — no sockets are opened)
plus direct async methods: `submit`, `status`, `list`, `wait`, `cancel`,
`resume`, `enrollNode`, `claimNext`, `appendLog`/`appendArtifact`, `complete`.

- **Idempotent submit** — jobs are unique by (owner, job id), so
  a repeat submit, including after reopening the same database file, returns
  the one existing job instead of inserting a second.
- **Owner authorization** — any session whose principal owner matches the job
  owner may read/cancel/resume it; a different owner fails `forbidden`.
- **Resumable stream** — events are sequenced per job; `wait`/`readEvents`
  with a cursor (`afterSeq` or encoded cursor) deliver just the later events.
- **Fencing** — claims bump the fencing token (executor selection is
  serialized on a promise chain inside `BEGIN IMMEDIATE` transactions) and
  persist the lease bounds. Worker writes must present the current token,
  node and attempt under an unexpired lease; an expired or incomplete fence
  fails `stale_fence`. Cancel bumps the fence and commits the single
  terminal record, so a late worker write fails; it never creates a second
  terminal.
- **Resume affinity** — the first claim records `originalNodeId`; `resume`
  targets only that node, or fails `node_unavailable` without assigning
  elsewhere.
- **Pull-node enrolment** — `createEnrolmentToken` issues a single-use,
  node-bound token; the `POST /enrolments` route requires an authenticated
  principal (the direct method is a trusted in-process operation).
  `enrolNodeWithToken` consumes it exactly once (reuse
  fails `enrolment_reused`) and returns an identity-bound credential whose
  hash alone is stored. Heartbeat and outbound `claimNext` require that
  credential for bound nodes. The legacy credential-less `enrollNode`
  upsert remains for pre-registration callers.
- **Heartbeat and leases** — pull nodes heartbeat every 15s
  (`HEARTBEAT_INTERVAL_MS`) with OS, labels, free CPU/RAM/slots, load and
  CLI login/account; each heartbeat renews the 180s lease
  (`LEASE_MS`, the dispatcher default) of the jobs it reports running,
  without resurrecting an already-expired lease. `createPullNode`
  (`@not-so-fat/agent-runner/leases`) bundles enrol, outbound claim and
  the heartbeat loop with an injectable scheduler.
- **Drain and remove** — `drainNode` stops new claims
  (`node_unavailable`) while the current fence finishes normally; the
  drain persists across offline/heartbeat transitions until `undrainNode`
  (or reactivation, removal, or re-enrolment) clears it. From the
  dispatcher host, `agent-runner admin drain <node-id>` /
  `agent-runner admin undrain <node-id>` apply the same change authorized
  by the admin token instead of the node's credential (see "Production
  transport" below); `removeNode` revokes the credential (later calls
  fail `unauthorized`) and marks running jobs `lost`. To retire a dead
  enrolment whose credential is unavailable, `agent-runner admin retire
  <node-id>` (dispatcher `adminRetireNode`, `POST /v1/admin/node-retire`)
  applies the same removal authorized by the admin token: it clears the
  credential and peer binding, refuses a node with running jobs unless
  `--force` is given (then those jobs are marked `lost` exactly once),
  retains the removed row for counting/audit, and writes a durable
  admin audit event (target, action, time, force flag, outcome — no
  secrets). Repeating a retire succeeds idempotently with no duplicate
  transition, count or audit event.
- **Expiry without replay** — `expireStaleNodes` marks a node `offline`
  and its running jobs `lost` after 180s without a heartbeat
  (`STALE_AFTER_MS`, boundary inclusive), and likewise expires running
  jobs whose lease lapsed: exactly one terminal record, fence bumped so
  late completion fails, partial logs retained, never requeued or
  auto-retried.

Focused evidence: `node --test test/jobs.test.mjs` (three deterministic
cases on doubles and virtual time) and `node --test test/leases.test.mjs`
(three deterministic cases for enrolment, drain and the 180s boundary).

## Durable terminal callbacks and owner transfer

Every terminal commit — worker completion in any terminal status
including `lost`, owner cancel, and the lease-expiry sweep
(`sweepExpiredLeases`, which marks still-running jobs whose lease has
expired as `lost`) — inserts exactly one pending row into the durable
`callback_outbox` table in the same SQLite transaction as the terminal
record. A job therefore never loses its terminal callback across a
crash, and `UNIQUE(job_id)` plus the single-terminal guards mean a
deduplicated cancel or a late worker write never creates a second
delivery. Jobs that reached a terminal state before the outbox existed
are backfilled one pending delivery on open.

Delivery invokes only the hook configured at construction
(`callbackHook`, a single executable path; `callbackSpawn` is injectable
for tests) as:

```
<hook> <wakeTarget> <runId>
```

`wakeTarget` (the opaque handle from submit — default
`job-events:<id>` on the record's wake-target column — or an object JSON-encoded into the one argv entry) and
the run id are separate argv elements, never passed through a shell,
and the runner never parses or routes on the target: session routing
stays outside the runner, in whatever the hook wakes. `dispatchCallbacks({ limit })`
attempts each due pending delivery once per call: exit `0` acknowledges
(persisted, so an acknowledged delivery is never redelivered, including
across restarts); exit `75` — the documented temporary-failure code —
and every other failure (non-zero exit, signal, spawn error, optional
`callbackTimeoutMs` timeout) stays pending with exponential backoff
(`callbackBaseMs` doubling to `callbackMaxMs`) on the injected clock.
With no hook configured, dispatch is a no-op and rows remain pending.
`listCallbacks({ jobId?, status? })` shows an owner's deliveries.

Ownership moves with authorized compare-and-swap:
`transferOwnership({ newOwnerId, expectedOwnerId?, wakeTarget? })`
requires the current owner as principal (`forbidden` otherwise) and the
expected current owner to still match at commit (`owner_conflict` on a
losing race or an idempotency-key collision under the new owner; the
expected owner defaults to the caller). After transfer the old owner
loses status/cancel (owner-scoped reads fail `forbidden`, lists exclude
the job). A `wakeTarget` supplied with the transfer — or via
`retargetCallback({ wakeTarget })` at any time — retargets every
still-pending delivery, so a retry after transfer is invoked with the
new target; acknowledged deliveries are never rewritten, and neither
operation appends a job event. The typed client mirrors both:
`client.transfer(jobId, { newOwnerId, expectedOwnerId, wakeTarget })`
(rejecting conflicts with `OwnerConflictError`) and
`client.retargetCallback(jobId, { wakeTarget })`, also exposed as the
MCP tools `transfer_job` / `retarget_job_callback` and the CLI commands
`transfer` / `retarget`. The fixture double implements the same
boundaries (its `retargeted` count is 0 — it has no delivery engine).

Focused evidence: `node --test test/callback.test.mjs` — hook exit 75
then dispatcher restart retries the same delivery to exit 0 and the
acknowledgement survives another restart; transfer during pending
delivery retargets the retry, the old owner loses status/cancel and a
conflicting transfer fails; completed/canceled/lost each commit exactly
one delivery.

## Finished-job retention: keeping `dispatcher.db` bounded

The dispatcher daemon's sweep deletes terminal jobs (`completed`,
`failed`, `canceled`, `lost`) that finished longer ago than
`AGENT_RUNNER_RETENTION_DAYS` days ago, together with their events and
other per-job rows (callback outbox, deferred publications, input-file
bindings), so the database file stops growing without bound. The
setting is read by the dispatcher daemon at startup: the default is
`8`, and `0` turns deletion off; an invalid value fails startup naming
the setting. Eight days is a weekly client usage cap plus a day to
pick the work up: when a client is usage-capped, a job that already
succeeded may be read back by ID after the cap resets.

Deletion runs in small batches that yield to the event loop, so node
heartbeats are served between batches. A job is kept, however old,
while its callback is still `pending` or `held`, while a deferred
publication is outstanding, and of course while it is queued or
running. Newer terminal jobs are kept until they pass the limit.

Once a job is deleted it is gone: resubmitting the same job ID starts
a new job (the per-owner dedupe row was deleted with it), and status,
event reads and callbacks for the old job no longer exist. Fetch a
job's result within the retention window if you need it later.

Deleting rows frees pages inside the file but does not shrink it: on
an existing large `dispatcher.db` the file reuses its freed space and
stops growing, but it does not get smaller on its own. To compact an
existing file, take the daemon offline for one step — stop the
dispatcher daemon, run SQLite `VACUUM` on the file, then start the
daemon again:

```sh
sqlite3 <state dir>/dispatcher.db 'VACUUM;'
```

The state dir is `$AGENT_RUNNER_STATE_DIR`, else
`$XDG_STATE_HOME/agent-runner` when `XDG_STATE_HOME` is set, else
`~/.local/state/agent-runner`. The daemon never runs `VACUUM` itself:
on the synchronous store that would stall heartbeats.

Focused evidence: `node --test test/jobs.test.mjs` — an old
acknowledged terminal job is deleted with its events and callback rows
while older pending/held/deferred jobs, a newer terminal job and
queued/running jobs keep theirs, a reopened database does not
resurrect the deleted job's callback, `0` deletes nothing, and the
daemon sweep applies the default; `node --test test/heap-bounded.test.mjs`
— deletion takes bounded batches with a heartbeat served between them.

## Launch adapters

One adapter interface covers all four agent CLIs. `createLaunchAdapter(runtime)`
returns an adapter with pure `buildLaunch(spec)` / `parseLine(line)` helpers
and a registry-compatible `send(message)` / `run(spec)` that executes through
an injectable spawner (the real child-process spawner by default):

```js
import { createLaunchAdapter } from "@not-so-fat/agent-runner/adapters";

const adapter = createLaunchAdapter("codex");
const spec = {
  jobId: "job-1",                  // optional; exported as AGENT_RUNNER_JOB_ID
  prompt: "Fix the fixture.",
  mode: "edit",                    // "readonly" | "edit"
  model: "gpt-fixture",
  resumeId: "thread-1",            // optional
  scratchDir: "/tmp/scratch",      // optional; bound as TMPDIR / --add-dir
  pins: { effort: "high" },        // optional per-runtime pins
  deck: { url: "https://deck.example.test", deckId: "deck-1", runToken: "..." },
  grantRef: "grant-ref-1",         // scoped grant for playbook access
  workspaceRoot: "/workspaces/x",
  extraMcpServers: [{ name: "agent-deck", command: "/usr/bin/deck-mcp" }],
};
const plan = adapter.buildLaunch(spec);
const { events, exitCode, sessionId } = await adapter.run(spec);
```

A spec preserves model, resume ID, sandbox (`read-only` / `workspace-write` /
`danger-full-access`, derived from mode when omitted), scratch, pins, extra
MCP servers and the Deck URL/workspace/run-token binding for every runtime.
Read-only Claude launches with `--tools Read,Glob,Grep,Skill,Bash` and
`--permission-mode dontAsk`, pre-approving exactly nine read-only git
prefixes for Bash (`git status`, `git rev-parse`, `git merge-base`,
`git diff`, `git show`, `git log`, `git cat-file`, `git ls-files`,
`git blame`) — so reviewers can run checks such as
`git diff --no-ext-diff --no-textconv -M <base> <head>` while every
other Bash command (including `git commit`) stays denied. The same
profile serves reviewers and leaders' read-only lookups; edit-mode
Claude argv is unchanged.
`buildLaunchPlan(spec)` is pure and throws `LaunchAdapterError` before any
spawn on an unsupported combination — readonly with a writable sandbox,
Codex `exec resume` with a sandbox/scratch/profile override or a readonly
resume (the resumed session's sandbox is inherited), a non-UUID Muse resume
ID, Claude `danger-full-access` (no sandbox equivalent), Cursor effort pins,
Codex MCP headers, unknown fields/pins, and secret-shaped env requests.

Native streams normalize to one event shape
(`{ runtime, kind, text?, sessionId?, toolName?, exitCode?, subtype? }`) via
`parseRuntimeLine` or the chunk-safe `createEventParser`. Result events
(Claude/Cursor `result`, Codex `turn.completed`, Muse `result`) additionally
retain the native accounting fields `usage`, `total_cost_usd` and `is_error`
when the runtime sends them — under their native names and types, so Dealer's
`extractSpawnUsage` can account for the native token/cost numbers straight off
the decoded event. Retention is by presence and type, not truthiness: a zero
cost, zero token counts and `is_error: false` are preserved, absent fields
stay absent (Codex `turn.completed` carries `usage` only), and non-number /
non-boolean / non-object shapes are dropped rather than coerced. String leaves
inside `usage` are scrubbed of the caller's redact values like event text.

The child environment is constructed explicitly: only allowlisted parent
variables, the runtime's own provider-auth variables, validated `spec.env`
additions, the scratch `TMPDIR`, and the Deck binding (`AGENT_DECK_URL`,
`AGENT_DECK_ID`, `AGENT_DECK_WORKSPACE_ROOT`, `AGENT_DECK_RUN_TOKEN`,
`AGENT_RUN_GRANT_REF`) reach the child. When the spec carries a `jobId`, the
child env also contains `AGENT_RUNNER_JOB_ID` with that value for every
runtime — fresh and resumed launches alike. The worker sets it from the
claimed (authoritative) job id; it is a reserved env name, so it cannot be
set via `spec.env` or inherited from the parent environment. Daemon/dealer secrets in the parent
environment never appear in the child env, argv, MCP config, events or logs;
event text is scrubbed of denied parent values and the run token. MCP config
is canonical (`{ mcpServers }`) on the plan for every runtime: Claude takes
`--mcp-config=<path>` to a config file materialized mode-0600 in the private
job scratch dir and removed on teardown (never the inline JSON, so no
`Authorization` header reaches argv), Codex takes `-c mcp_servers.*` overrides, Cursor materializes
`.cursor/mcp.json` under the launched workspace, and Muse applies
`muse mcp add-json --project` from the workspace. The real spawner snapshots
the touched project files before registering and restores them afterwards
(success or failure alike), so launch MCP setup — run token included — never
persists in the repository and a readonly run leaves the tree untouched.
## Linux worker units (no local throttle)

Model runs are cloud-side, so the Linux node never limits how many jobs
run at once: there is **no unit budget, CPU budget, aggregate memory
ceiling or measured-memory floor**, and a claim is never refused, queued
or failed for local room. Workers run as transient `systemd-run --user`
units under `agent-deck-workers.slice` with **no per-job `MemoryMax`
and no per-job `CPUQuota`**. Each worker unit keeps `MemorySwapMax=0`,
`OOMPolicy=kill` and **`OOMScoreAdjust=1000`**: the one protection is
that, under memory pressure, the kernel kills worker units before
leaders, Deck or Dealer. A captured per-job `MemoryMax`, or a worker unit
without `OOMScoreAdjust=1000`, is rejected as unisolated. The slice keeps
its low `CPUWeight` (10): a work-conserving share, not a quota, so
workers use idle CPU freely and only yield to control services under
contention. The slice's own memory limit is reported by the preflight
but never required.

Linux and Darwin track running job IDs for heartbeats and duplicate
prevention. Older submitters may include `weight`; it is discarded
before validation and storage, so it never trips the closed job
schema. Rows stored by older builds are upgraded on open: their grant
and account bindings move to record columns and every retired v1 job
field is stripped from the stored job.
`createLinuxUnitLauncher` records the job,
preflights the slice via `systemctl --user show` (loaded, `CPUWeight`),
and only then starts the unit — a failed preflight or launch releases the
reservation and never falls back to a bare process. `handleOom(jobId)`
frees only the affected job's reservation. See
`test/linux-budget.test.mjs` for the fixture matrix.

## Darwin workers

`createDarwinBudget` reports memory pressure for diagnostics. Pressure
does not pause claims or terminate jobs.

`createDarwinLauncher` reserves, acquires a keep-awake lease, and spawns
the command as a tracked child in its own process group. One shared
`caffeinate -dimsu` handle (refcounted by `KeepAwakeLeaseManager`) exists
only while leases are live and is released on completion, crash (the
child's `done` settlement) or cancel/stop. The handle mirrors the Linux
handle (`done`/`wait()`/`stop()`), so `LocalWorker` drives it unchanged;
`node run-one` selects the Darwin backend automatically on macOS. See
`test/darwin.test.mjs`.

## Eligibility and runtime capabilities

One rule, `eligibility(job, node)` (`@not-so-fat/agent-runner/eligibility`,
also exported from the package root), decides submit, claim and status.
It returns `{ ok: true }` or `{ ok: false, kind: "never" | "not_now", reason }`
and checks, in order, each with its own reason text:

1. **Node compatible** — a capability report is present and
   `runnerVersion` is not below the dispatcher's minimum
   (`incompatible: capability report missing`,
   `incompatible: runnerVersion X below minimum Y`; `never`).
2. **Node pin + host** — `job.placement.node` when present names the one
   node that may run the job (every other node answers `never`); then
   `job.placement.host` when present; **none** when the job declares
   `placement: {remote: true}` or a `node` with no host (a self-contained
   job may run on any capable node, respectively on its named node, on
   the dispatcher's host or not);
   else the job's host label, else the
   dispatcher's default host (`vps`, the only default host;
   `host mismatch: ...`). A node with no host label (legacy enrolment)
   passes, and other explicit labels must match.
3. **Remote opt-in** — a node that is not on the dispatcher's host (or a
   tailnet node) needs `placement.remote` (or a `placement.node` naming
   that very node).
4. **Runtime sign-in state** — `yes` passes, `unknown` is schedulable,
   only `no` blocks (`<runtime>: no: ...`). Every non-Ember Claude
   launch needs Anthropic auth (probe or env key); the Meta key alone
   never satisfies it. A client inside its usage-limit window
   (`cappedUntil` in the report, still in the future) answers
   `not_now` instead (`<runtime>: usage limited (capped) until
   <reset>`) — the job waits or runs elsewhere, and the cap lifts by
   itself at the reset.
5. **Ember Meta key** — a `muse-ember-*` model needs the Meta key on
   that node (`meta: no` otherwise).
6. **Resume affinity** — a session resumes only on the node that ran it.
7. **Online / draining** — offline and draining nodes answer `not_now`.

Compatibility is the first, unconditional gate: a node with no
capability report (or a `runnerVersion` below the minimum) answers
`never` for every job, generic work included, and claims nothing —
it shows `incompatible: <reason>` in the fleet read until a current
Runner enrols it with a fresh report. The three uses:

- **Submit** runs the rule against every enrolled node. When every node
  answers `never`, submit rejects `unschedulable` with the per-node
  reasons and stores nothing. With no enrolled nodes the job queues,
  except a job declaring measured requirements (`os`/`arch`/`container`/
  `xcode`), which refuses immediately naming the missing capability.
  For a `placement.node` job every reason (submit refusal, queued
  status, capacity, terminal failure) names the pinned node and its
  reason only; a pin naming no enrolled node is refused `unschedulable`
  listing the enrolled ids. A pinned node that is offline or draining
  queues the job (`waiting: <node> offline|draining`) and fails it
  `unschedulable` after 10 continuous minutes offline/draining — the
  job never runs on another node.
- **Claim** takes the oldest queued job for which the claiming node
  answers ok — subject to least-busy assignment: the claiming node
  skips a job when another node that also answers ok for it has fewer
  running jobs, or the same number and wins the tie-break (a node not
  on the dispatcher's host first, then the lowest node ID). Running
  jobs are the `running` rows held by each node. A job queued 30000 ms
  or longer skips this comparison, so the next eligible node to poll
  takes it — an offline or otherwise ineligible rival never holds a
  job back.

  One further claim-time preference applies to a **fresh linked
  retry**. When a job carries complete, non-empty string
  `audit.issueId`, `audit.role` and `audit.attemptId`, Runner looks up
  the immediately preceding submission by the same authenticated owner
  for the same issue and role (in insertion order, never searching past
  a newer attempt) and requires a distinct attempt id and a terminal
  outcome recorded before this job was submitted. If that attempt ended
  in an **infrastructure failure** on its recorded node, the failed node
  ranks behind every other eligible node for this attempt during the
  same 30000 ms yield window — however busy the alternative is — while
  the load/host/ID ordering still decides within each group. Missing or
  ambiguous linkage (no predecessor, incomplete metadata, a predecessor
  that had not terminated yet) means normal scheduling. Audit is
  untrusted metadata here: any node hint inside it is never read, and
  only Runner's own recorded node and terminal outcome steer ranking.

  Counted infrastructure failures are exactly: `lost` from node removal
  (`node removed`), heartbeat expiry (`node heartbeat expired`) or lease
  expiry (`lease expired`); `failed` with the structured code
  `deck_bind_failed`; and `failed` with code `adapter_exit` carrying a
  confirmed crash/OOM signal from the adapter producers (core-dump
  signals such as `SIGSEGV`, or `SIGKILL` — the OOM kill shape, which
  ends `failed`, never the `canceled` an abort escalation produces). A
  completed or canceled attempt, a task failure, a usage cap
  (`usage_limited`), a generic nonzero adapter exit, an ambiguous
  `SIGTERM` kill, a bare exit 137 with no structured signal, and log
  substrings alone never count. Eligibility stays authoritative
  throughout: a rival that is offline, draining, incompatible or
  excluded by resume affinity never holds the job back, so the failed
  node still claims at once when no alternative qualifies, and at
  30000 ms when an eligible rival stays silent. This is a ranking at
  claim time only — submit and status still report the node eligible,
  there is no blacklist or exclusion setting, a pinned resume never
  moves, and the old job stays terminal (a retry is a fresh submission
  with a fresh job id; repeating the same id still deduplicates).
- **Status** is computed at read time: a queued job shows
  `waiting: <not_now reasons>` or `blocked: <never reasons>`.

A queued job that stays `blocked` (every node `never`) for 10 minutes
ends `failed: unschedulable` with the reasons; the terminal commit
emits the outbox delivery that wakes the owner. `dispatcher.capacity(...)` reports the same per-node
verdicts (also `GET /capacity`).

### Sign-in probes

Each node asks its CLIs whether they are signed in. One table
(`RUNTIME_PROBES` in `src/adapters.js`) names each runtime's binary and
status command; exit 0 means signed in:

| runtime | probe | env key (counts as `yes` without probing) |
| --- | --- | --- |
| claude | `claude auth status` | `ANTHROPIC_API_KEY` (or `CLAUDE_CODE_OAUTH_TOKEN`) |
| codex | `codex login status` | `OPENAI_API_KEY` |
| cursor | `cursor-agent status` | `CURSOR_API_KEY` |
| muse | — (auth-file check, unchanged) | `META_API_KEY` counts for Ember via the Meta source |

`AGENT_RUNNER_CLAUDE_CONFIG_DIR` (an absolute path) picks the Claude login a
node runs its jobs on. The node passes it as `CLAUDE_CONFIG_DIR` to Claude
jobs and to its own `claude auth status` probe, so a host can keep jobs off
the operator's account under `HOME`. Unset, jobs use the CLI default. A plain
`CLAUDE_CONFIG_DIR` in the node env is never copied, and a Meta-served Claude
model still gets its own per-run config dir.

State per runtime is `yes`, `no` or `unknown` with a short templated
reason (`no: binary not found`, `no: claude auth status exited 1`,
`unknown: probe timed out`). Probe output is discarded and never
stored or reported; reports are re-sanitized on receipt so a smuggled
secret in a reason is re-derived generically. The node probes at start
and every 5 minutes and sends the report plus `runnerVersion` with
every heartbeat. A launch that fails on sign-in — whether the setup
capability check loses the client's provider or the CLI itself exits
reporting it is not logged in — ends `failed: runtime_auth_failed`
(not a generic adapter exit) and marks that runtime `no` on the node
until the next probe passes; a timed-out (`unknown`) refresh does
not lift that suppression, only a passing (`yes`) probe does. Ember
availability still resolves through `META_API_KEY` or the Muse login
(`providers.meta.api_key`).

A launch that ends on the provider's usage limit — a Codex
`You've hit your usage limit. Please try again at 10:43 PM.` error
event, a Claude/Cursor rate-limit error, an HTTP 429 quota error —
ends `failed: usage_limited` instead (a distinct failure code whose
reason is the client's own error text, reset time included). The node
then marks that client capped in its capability report
(`cappedUntil`, the parsed reset time — ISO, same-day clock, relative
or epoch forms — or a one-hour default backoff when the error names
none, `USAGE_LIMIT_DEFAULT_BACKOFF_MS` in `src/failure.js`): every
heartbeat carries the cap until the reset passes, eligibility answers
`not_now` (`<runtime>: usage limited (capped) until <reset>`) for that
client in the meantime, and claim skips the node for those jobs, so
the job waits (not `blocked`) or is claimed elsewhere. The cap lifts
on its own at the reset; the worker also refuses to spawn into a
window it learned from its own earlier launch. The structured failure
carries the reset as `failure.resetAt` alongside `code`/`reason`.
Classification looks only at error sources — parsed `kind: "error"`
events, structured error events in the stdout tail (`type` naming an
error/failure such as Codex `error`/`turn.failed`, or an `error`
field), and stderr — and every pattern names the usage/rate/quota
limit itself. Tool or agent-message output that merely mentions a
limit (a command printing "rate limit", "memory limit exceeded", a
"context window limit reached" note) never classifies as
`usage_limited`, never caps the client, and never replaces the real
failure reason; a bare "limit reached/exceeded" is not enough.

`agent-runner fleet --json` is the feasibility read a leader uses
before choosing a client: per node its host, online/draining state,
`runnerVersion`, `compatible` or `incompatible: <reason>`, each
client's sign-in state and reason, and the model constraints the node
meets (today: Ember models need the Meta key). No secrets and no
probe output. `agent-runner submit --dry-run` prints the same
eligibility verdict with per-node reasons alongside the door verdict.

Account quota (`createAccountQuotaRegistry`, `@not-so-fat/agent-runner/quota`)
still deduplicates probes by client and account and feeds the fleet
snapshot's per-account status when a dispatcher is constructed with
`quotaRegistry`; it no longer gates claims. The former Placement
engine (`src/placement.js`), its separate placed claim path, manual
account caps and the Deck grant manager are gone.

## Local pull worker

`createLocalWorker` (`src/node.js`) runs one local VPS pull worker from
claim through cleanup. It claims outbound through a `PullNode`
(identity-bound 15s heartbeat and 180s fenced lease), resolves the job
workspace to an authorized local root or an isolated per-run scratch
directory, writes a per-run grant file beside the scratch dir, reserves
containment (a `LinuxBudget` ledger, or a unit launcher that reserves and
stops the transient unit), and launches through a launch adapter with a
per-run `LEXICON_ACTOR` env identity, `AGENT_RUNNER_JOB_ID` set from the
claimed job id in every runtime's child env (resumed launches included),
and the configured Deck skill
servers in the launch MCP config. Parsed adapter events stream to the
dispatcher as sequenced log events under the claim fence; a dispatcher
cancel observed by poll readback — or a local `worker.cancel(jobId)` —
aborts the launch, terminating the child process tree, and events flush
before cleanup. Cleanup (unit stop/release, grant-file and scratch
removal) always lands before the single fenced completion, a committed
dispatcher cancel is read back instead of duplicated, and the adapter
session id is preserved on the outcome as resume data. `worker.drain()`
rejects new claims locally and at the dispatcher while the current run
finishes. CLI wiring: `agent-runner node run-one --fixture` runs one
claim through cleanup against the fixture fake CLI, and
`agent-runner dispatcher enrol|claim|heartbeat|drain|undrain|status
--db <file>` operates a persistent dispatcher file.

When an adapter process exits non-zero (or is killed by a signal), the
run keeps a capped tail of its raw stdout and stderr — the last 64 KiB /
last 200 lines of each stream, whichever is smaller — scrubbed of the
credential values the job was given (provider auth env, grant reference,
Deck run token, secret-shaped env values) and of common token shapes
(`sk-…`, `ghp_…`, `xox?-…`, values after `Authorization:`/`Bearer`/
`token=`/`key=`), with secrets replaced by `[redacted]`. The result is
stored on the job record as structured `failure: { exitCode, signal,
stderrTail, stdoutTail }`, recorded on the terminal event, and exposed
through the status snapshot (dispatcher `status`, the typed client's
`status()`/`list()`, and therefore `agent-runner status` output); the
failure reason appends the last structured error event when the run
produced one (parsed event text first, then the message of the last
JSON error line), else the last meaningful stderr line, after
`adapter exited <code>` — systemd/unit footer lines such as
`Memory swap peak: 0B` are filtered and never become the reason.
(`usage_limited` and `runtime_auth_failed` runs carry their own
classified reason instead; see "Sign-in probes" above.) Successful
jobs carry no failure field and are otherwise unchanged.

Focused evidence: `node --test test/node.test.mjs` (three deterministic
cases on doubles and virtual time) — fake CLI receives the Deck skill
binding and writes a local result with ordered replay and one completion
after cleanup; cancel terminates the launch, releases the unit, and
leaves no grant file; drain holds new work while the current run
finishes in isolated scratch.

## Production transport: dispatcher and node daemons

Without `--fixture`, every client command (`submit`, `status`, `list`,
`wait`, `cancel`, `resume`, `transfer`, `retarget`, `fleet`, `mcp`) talks
to the dispatcher daemon over loopback HTTP (`src/http.js`). The daemon
fronts the durable SQLite queue (`src/jobs.js`) and a leader grant
registry (`src/grants.js`).

```sh
# dispatcher (state in $AGENT_RUNNER_STATE_DIR, else ~/.local/state/agent-runner)
RUNNER_WAKE_HOOK=/path/to/wake-hook agent-runner dispatcher --bind 127.0.0.1:2210

# one grant per leader: own deck first, then approved worker decks
agent-runner grant issue --owner leader:personal --deck leader --deck planner \
  --out ~/.config/agent-box/runner/personal.json   # {"deckId","reference"}, 0600

# pull node: enrols once through the local admin token, then claims, runs
# and completes jobs concurrently
agent-runner node --name vps

# leader client
AGENT_RUNNER_LEADERS='personal:leader|planner' AGENT_RUNNER_OWNER_ID=leader:personal \
AGENT_RUNNER_GRANT_ID=grant-leader-personal-edit-1 AGENT_RUNNER_GRANT_REFERENCE=<reference> \
  agent-runner list

# operator on the dispatcher host: drain/undrain a named node by admin
# token only — no SSH into the node, and its credential never leaves it
agent-runner admin drain mac-node-1
agent-runner admin undrain mac-node-1
# retired enrolment: offline for good, its credential is gone with the old
# machine — retire it by exact ID (add --force only to retire it busy)
agent-runner admin retire mac-node-1
```

- Address: clients use `--dispatcher`, else `AGENT_RUNNER_DISPATCHER`,
  else `127.0.0.1:2210`. The node also reads `RUNNER_DISPATCHER_ENDPOINT`
  and `RUNNER_DISPATCHER_BIND`. The HTTP dispatcher listens on loopback
  only: a non-loopback `--bind` (including wildcards) is refused before
  any socket opens — remote nodes use the signed tailnet transport.
- Owner auth: every request carries the owner, grant ID and opaque
  reference. The dispatcher compares the reference with the SHA-256 kept
  in the registry and rebuilds the deck binding from the registry, never
  from the request. `grant issue` rotates the reference, so re-run it (and
  re-render the leader env) when the deck list changes.
- Node auth: the node gets a single-use enrolment token with the admin
  token in the state dir (same user and host), enrols, and keeps its
  credential in `nodes/<name>.credential`. Remote tailnet nodes keep the
  signed tailnet transport. Set `AGENT_RUNNER_NODE_CREDENTIAL` or
  `AGENT_RUNNER_ENROLMENT_TOKEN` to skip the admin-token path.
- Node shutdown: on the first `SIGTERM`/`SIGINT` (an upgrade restart, a
  launchd unload, an operator kill) the pull node stops claiming new
  work but keeps heartbeating and renewing leases while its claimed
  runs are in flight. When the runs finish it stops heartbeats and
  exits `0`. If they have not finished within the stop grace —
  `AGENT_RUNNER_NODE_STOP_GRACE_MS` milliseconds, default `600000`
  (10 minutes) — or a second `SIGTERM`/`SIGINT` arrives, the node
  terminates the in-flight runs' process groups through the usual
  abort path (SIGTERM, then SIGKILL after the launcher grace), reports
  each run's terminal outcome where it can, and then exits. The daemon
  exits explicitly once shutdown completes, and heartbeats stop only
  immediately before that exit — so a restarting node is never alive
  but heartbeat-less, and launchd `KeepAlive` can always start a fresh
  process. `AGENT_RUNNER_NODE_HEARTBEAT_INTERVAL_MS` overrides the 15s
  heartbeat cadence (tests scale it down).
- Drain/undrain from the dispatcher host: `agent-runner admin drain
  <node-id>` and `agent-runner admin undrain <node-id>` (run them on the
  dispatcher host) apply the same persistent drain as the node's own
  `drainNode`/`undrainNode` calls — a drained node gets `node_unavailable`
  on claim, undraining an offline node clears the flag and leaves it
  offline — but they authorize with the dispatcher admin token
  (`POST /v1/admin/node-drain` / `POST /v1/admin/node-undrain`), so the
  node's credential never has to leave the node and no SSH into the node
  is needed. The token comes from `AGENT_RUNNER_ADMIN_TOKEN`, else
  `<state dir>/admin-token` (`$AGENT_RUNNER_STATE_DIR` or
  `~/.local/state/agent-runner`); the endpoint comes from `--dispatcher`,
  then `AGENT_RUNNER_DISPATCHER` / `RUNNER_DISPATCHER_ENDPOINT`, then
  `127.0.0.1:2210`. Each command prints the node record JSON. The
  node-credential drain paths (`/v1/node`, tailnet `node.drain` /
  `node.undrain`) are unchanged.
- Retire from the dispatcher host: `agent-runner admin retire <node-id>
  [--force]` (run it on the dispatcher host) removes a named node by
  admin token alone (`POST /v1/admin/node-retire`, body
  `{ nodeId, force }`) — the path for an enrolment whose node is gone
  and whose credential is therefore unavailable. Without `--force` a
  node with running jobs is refused (`node_busy`, naming them) and left
  untouched; with `--force` its running jobs are marked `lost` exactly
  once, on that node only. The removed record is retained: its
  credential and peer binding are cleared (later heartbeat/claim and
  legacy re-enrolment with the old credential fail `unauthorized` even
  after a dispatcher restart), a fresh-token re-enrolment policy is
  unchanged, and each first retirement writes one durable audit event
  (`listAdminAuditEvents()`: node ID, `admin_retire_node` action, time,
  force flag, outcome, lost-job count — never a secret). Repeating the
  command exits `0` with the same removed record and no duplicate
  transition, count or audit event. The node's own credentialed
  `removeNode` self-removal path is unchanged.
- Jobs launch through the adapter for the job's `clientId`. On Linux each
  job runs in a transient unit in `agent-deck-workers.slice` (no per-job
  `MemoryMax` or `CPUQuota`, `OOMScoreAdjust=1000`), which must pass the
  isolation preflight (slice loaded with `CPUWeight=10`). Claims never
  wait for local room — see "Linux worker units (no local throttle)"
  above.
  Authorized workspaces: `RUNNER_NODE_WORKSPACES` (colon-separated), else
  `$HOME`. `~/.local/bin` is put first on `PATH` for the CLIs.
- Terminal callbacks run `RUNNER_WAKE_HOOK <wakeTarget> <runId>` from the
  dispatcher's sweep every 5 s, which also marks silent nodes' jobs `lost`
  and deletes finished jobs past `AGENT_RUNNER_RETENTION_DAYS` (default
  8; see "Finished-job retention" above).

### The node's Deck MCP endpoint (loopback, or remote over Tailscale)

Each node has exactly one Deck MCP endpoint, configured with
`AGENT_RUNNER_DECK_MCP_URL` (the legacy `AGENT_RUNNER_CLAUDE_MCP_URL` still
works as an alias). On a host that runs Deck it is the loopback endpoint;
a node without a local Deck (a Mac worker) points it at the VPS Deck over
Tailscale. The node's Deck key comes only from the claim (below) — no
per-node key file is read any more:

```sh
# a node on the Deck host: bearer-free loopback
AGENT_RUNNER_DECK_MCP_URL=http://127.0.0.1:1110/mcp agent-runner node --name vps

# a remote node: the VPS Deck behind the box's bearer gate
AGENT_RUNNER_DECK_MCP_URL=http://vps.example.ts.net:1110/mcp \
  agent-runner node --name macbook
```

- Every runtime — Claude, Codex, Cursor and Muse — launches against that
  endpoint with the job's assigned deck always bound: `x-agent-deck-deck-id`
  carries the job's deckId (via the `AGENT_DECK_ID` env template; Codex
  sends it, and `x-agent-deck-workspace`, as `env_http_headers` naming the
  child-env variables), and `x-agent-deck-workspace` carries the job
  workspace. The header is never omitted, so a run can never fall back to
  the node's inherited default deck. When no endpoint is configured, no
  Deck MCP server is launched (the former stdio `agent-deck` command
  fallback behind `AGENT_DECK_URL`/`AGENT_DECK_MCP_COMMAND` is gone).
- The dispatcher sends each job's own standing Deck key with the job:
  when an authenticated node claims work (over either the HTTP or the
  tailnet transport), the claim carries the stored key (`deck-key set`,
  below) for the job's `deckId`, and the node uses that claim key for
  that job only — the `agent-deck` entry of every runtime (as
  `Authorization: Bearer ${AGENT_DECK_RUN_TOKEN}`, an env template the
  runtime expands from its child env; Codex maps it to
  `bearer_token_env_var`; Cursor materializes `${env:…}` only for the
  run) and the pre-launch bind check — on every node, a loopback node on
  the Deck host included. That claim key is the node's only Deck key:
  there is no per-node key file. A claim without a key (older dispatcher,
  or a deck with no stored key) gives a bearer-free entry and bind check,
  and Deck's own answer decides. The key is never added to the stored
  job, events, `status`, `list`, `wait` or the admin job-status answer,
  and the node never writes it to disk, argv, MCP config, logs, job
  records or retained workspace files. The key is read fresh at claim
  time, so `deck-key set` replacing a deck's key applies to the next
  claimed job with no node restart.
- The clear-text rule below applies whenever a claim carries a key: when
  the node's Deck endpoint would carry it over plain `http` to a host
  that is neither loopback nor a tailnet address, the job fails
  `deck_bind_failed` before any CLI starts and the key is not sent.
- Node startup fails, sanitized and with no fallback, on an invalid
  endpoint shape: the endpoint must be http(s) at `/mcp` with no
  userinfo, query or fragment. The retired per-node key-file variable
  (named in the CHANGELOG) is ignored: a node started with it set —
  pointing at a missing, empty or unreadable file — starts normally,
  never opens the file, and prints one notice at startup that the
  variable is ignored because keys now arrive with the job. An existing
  key file can be deleted. With plain `http` and a claim key, the host
  must be loopback or a tailnet address (`100.64.0.0/10`,
  `fd7a:115c:a1e0::/48`, `*.ts.net`); `https` may go anywhere.
- Before the CLI starts, the node preflights the bind: it opens the
  endpoint with the job's deck/workspace headers (and the claim key,
  when the claim carries one) and calls `initialize`, closing the
  session afterwards. A Deck rejection — an unknown deck
  (`LAUNCH_DECK_INVALID: Deck not found`), a deck outside the claim
  key's scope, or a wrong or revoked key — fails the job
  `deck_bind_failed` with Deck's own message as the reason, and no CLI
  is started. Redirects are never followed.

See [Data and secrets](ARCHITECTURE.md#data-and-secrets) before storing a
standing key. Use a deck agent grant (`adg_...`), not a Runner grant (`rgr_...`).

Commands
(next to `grant`, on the dispatcher database given by `--db` or the default
state dir):

```sh
# store (or replace) the standing key for one deck UUID; the key comes
# from stdin only, never argv, and must be one non-empty token
printf '%s' "$DECK_KEY" | agent-runner deck-key set --deck aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa

# list deck UUIDs and the time each key was set (never a key)
agent-runner deck-key list

# remove a deck's stored key
agent-runner deck-key remove --deck aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
```

`--deck` must be a deck UUID (the pattern `grant issue` already uses);
setting a key for a deck that already has one replaces it. Deck UUIDs are
stored in lowercase, so the uppercase and lowercase spellings of a UUID
are the same deck — setting, listing and removing under either spelling
acts on the one stored key.

At submit, after the existing grant and deck authorization passes, the
dispatcher refuses a job whose `deckId` has no stored Deck key with code
`deck_key_missing`. No job is created.
`agent-runner submit --dry-run`
reports the same verdict when it can read the local dispatcher database;
without one (a remote dispatcher over HTTP, the fixture transport) it
cannot see the key store, so it does not invent a `deck_key_missing`
refusal and instead accepts with a note that key presence is checked at
the dispatcher at submit. The order matters: a submitter whose Runner
grant does not list the deck gets the existing grant refusal, so it
learns nothing about which decks have keys. A dispatcher that starts
with an empty key store therefore refuses every submit until its keys
are set.
Presence only is checked at submit — the key is never validated against
Deck there; Deck's own answer at the pre-launch bind check stays the
source of truth.

Shared worker-deck approvals (NOT-1485) live in the same dispatcher
database: `agent-runner worker-decks <caller> [<worker>... | --clear]`
shows, exactly replaces, or clears the caller-first `{id, name}` policy
for one caller deck, with `--init` for explicit self-only creation,
`--expected-revision` CAS writes, `--refresh --catalog <file>` name
refresh by UUID, and atomic `--export`/`--import` migration. Managed
leader grants bind their caller at provisioning (`grant issue
--caller <deck> --caller-name <name>`, `--keep-if-unchanged` to avoid
rotating an unchanged reference); every leader grant bound to a caller
shares that caller's one policy, enforced inside the admission
transaction and rechecked at claim, so a clear blocks stale admissions
and queued claims while self, standalone grants and running sessions
survive. Leaders read their own caller-first array (policy ∩ grant)
via `SubmitClient.listWorkerDecks()`. The versioned Runner/Box
integration contract, catalog/export formats, cutover and rollback
mechanics are in [`docs/worker-decks.md`](docs/worker-decks.md).

The port-2211 Deck worker mode (`AGENT_DECK_WORKER_MCP_URL`, per-run Deck
bearers) is removed: Deck 4.0.0 retired that listener and per-run grants.
The variable is ignored.

Focused evidence: `node --test test/mcp-endpoint.test.mjs` drives a fake
bearer-gated Deck (loopback) through the production node service and the
worker — endpoint and token-file validation, the bearer template for all
four runtimes, a playbook read through the grant, an out-of-grant deck
failing `deck_bind_failed` before the CLI, wrong-grant / redirect /
unavailable fail-closed cases, session cleanup, and the claim-carried
Deck key: two decks each binding with their own dispatcher key and no
node key file, the claim-key > key-file > bearer-free fallback order,
`deck-key set` rotation applying to the next job with no node restart,
the key's absence from status/list/events/admin/logs/argv/MCP
config/workspace files, and a clear-text claim key failing
`deck_bind_failed` before the CLI with nothing sent.
`test/adapters.test.mjs` covers the per-runtime template encodings.

Focused evidence: `node --test test/http.test.mjs` starts both daemons
from the CLI and checks registry auth, deck binding, rotation, cancel,
node enrolment, a full claim-run-complete cycle, `wait` and the wake hook.

## Fenced outbox for remote results and transcripts

`createFencedOutbox` (`private/outbox.js`) returns a finished run's result
and transcript to the leader through an isolated node outbox. With an
`outbox` passed to `createLocalWorker`, the exact submitted result path
— `join(workspaceRoot, resultFileName)`, bytes copied verbatim, brief
wording untouched — and a separate sequenced transcript of the streamed
adapter events are staged under the claim fence (length and SHA-256
recorded per sequenced artifact kind; each is also announced as a
sequenced artifact event) before cleanup removes the scratch dir.
Uploads are untrusted: staging never follows a final-component symlink,
rejects sources canonicalizing under forbidden roots (ledger trees,
leader trees — never read or mounted) or inside the briefs destination,
outside configured `allowedSourceRoots`, multiply-linked files (a
hardlink alias can hide a forbidden inode behind an allowed pathname),
over a size cap, or bound to another leader or a wrong/expired fence,
and a declared length/hash mismatch stages inspectably with
`integrityOk: false` instead of publishing.

Publication is the dispatcher's pre-terminal hook:
`createJobDispatcher({ preTerminalHook: createOutboxPreTerminalHook(outbox), recoverDeferredPublication: createOutboxPublicationRecoverer(outbox) })`
runs inside worker `complete()` after the fence check and before the
terminal transaction inserts the terminal event and its callback
outbox row. On a `completed` completion it re-validates every staged
file (regular file, length, hash — a swapped-in symlink is refused)
and writes the bundle to a hidden temp directory beside its final
name under `<briefsRoot>/<leaderSegment>/<jobId>/` (the leader segment
is derived from the job owner: an owner of the form `leader:<name>`
maps to the folder `<name>` — so a job owned by `leader:personal`
publishes under `<briefsRoot>/personal/<jobId>/` — and any other owner
is used as-is; the mapped segment must be a single safe path segment,
so owners that are unsafe after mapping (`leader:..`, `leader:a/b`,
`leader:`) are refused with `unsafe_path`; symlinked destination
components refused), with `manifest.json` last
inside the temp bundle. The rename into place is deferred: the
dispatcher commits it only after the terminal transaction succeeds
under the same owner and fence snapshotted before the hook ran (the
transaction re-checks both), and aborts — deleting the temp bundle —
when that transaction fails. An owner transfer, cancel, lease loss
or lease expiry landing while the hook runs therefore publishes
nothing: no stale bundle under a former owner and no success bundle
without a terminal record. The terminal commit's callback row starts
`held` with the bundle's recovery descriptor persisted beside it and
activates to `pending` only after the rename succeeds, so the success
callback can never dispatch ahead of a missing bundle: a
deferred-commit failure (e.g. the destination swapped after
preparation) surfaces from `complete()` with the callback still held.
The failed commits are retained in-process and retried by the next
recovery once the destination is repaired (prepared handles re-prepare
a fresh temp bundle on retry), and a crash between rename and
activation is recovered from the descriptor after restart — both via
`recoverHeldCallbacks`, also run at the head of every dispatch, and
both activate the callback only after the bundle is durable. Every
untrusted read — staging, staged
revalidation, manifests — opens the pathname once with `O_NOFOLLOW`
and validates/reads that same descriptor (type, inode identity,
canonical authorization, capped read, final hash), so swapping the
pathname mid-check cannot redirect a read. A rejection at prepare
time — missing required result, integrity failure, wrong fence/leader
— withholds the terminal record entirely: the job stays running under
its lease (later `lost` on expiry, never published as a success) and
staged partials remain inspectable via `outbox.inspect({ jobId })`. A duplicate stage/publish
of identical bytes deduplicates to the one sequenced entry and the
byte-identical published bundle; different bytes conflict. A completed
worker run whose required result cannot be staged surfaces as a failed
completion (`required result unavailable …`) rather than a silent
success. A valid declared blocked/failed worker result (`result.path`
with outcome `blocked`/`failed`, failing `worker_blocked`/
`worker_failed`) publishes its staged bundle through the same
pre-terminal hook before the wake, with the terminal left failed.
For those outcomes the staged bytes are the declared `result.path`
file that decided the outcome, even when
`outboxReturn.resultFileName` names a different (or default) file.
Every other failed ending of a job declaring `result.path`
(`result_invalid`, `adapter_exit`, a timeout, …) returns the worker's
result file the same way whenever that file exists: the node stages
the declared `result.path` file and the bundle publishes with the
terminal left failed. The published `manifest.json` records how the
run ended (`terminal: { status, failureCode }`) and the declared
result name (`artifacts.result.resultFileName`), and the failed job's
`failure.result` (`{ artifactRef, path, sizeBytes, sha256 }`) links
the published file — `failure.reason` is a short excerpt, the linked
file is the whole result. A failed run with no result file, a staged
result recorded under another name, a blocked/failed result that does
not match its terminal, and a cancellation publish nothing. Without an
outbox, the worker's legacy artifact behaviour is unchanged.

Focused evidence: `node --test test/outbox.test.mjs` (three
deterministic cases on doubles and virtual time) — staged result +
transcript publish through the hook before the callback with duplicate
deduplication; required-missing-result failure and hook-withheld
terminal until lease loss with inspectable partials, plus transfer /
cancel / lease-expiry races landing between bundle preparation and
the terminal commit publishing nothing stale, a deferred-commit
failure after the terminal commit leaving the callback `held` until
descriptor recovery across a restart publishes and activates it, and
the same failure recovered in-process by retained-commit retry on the
next dispatch with no recoverer configured; and boundary rejections
for traversal, symlink (including deterministic check-then-open swap
races and hardlink aliases), other leader, wrong fence, ledger
destinations and integrity.

## Portable outbox return through the production service

The section above stages into a `FencedOutbox` on a host that shares
the VPS filesystem. A portable worker (for example a Mac) has no VPS
filesystem, so the production services wire the same outbox protocol
over the authenticated node transport instead — no shared mount, no
SSH copy, and no workspace preparer:

- **Dispatcher (VPS)** — `startDispatcherService` builds the VPS
  `FencedOutbox` when a briefs root is configured (`briefsRoot`, or
  the `AGENT_RUNNER_BRIEFS_ROOT` env var for the daemon; staging root
  `outboxRoot`/`AGENT_RUNNER_OUTBOX_ROOT`, default
  `<stateDir>/outbox`; an `outbox` instance may also be passed
  directly, with `outboxDestination`/`outboxForbiddenRoots`). Passing
  `outbox` to `createJobDispatcher` enables the node staging RPC and
  wires the gated publication hook/recoverer.
- **Node** — `runNodeService` always constructs a
  `RemoteOutboxClient` (`src/service.js`) bound to the node's
  identity-bound credential. No briefs configuration exists on the
  node: it never learns, let alone writes, a VPS path.

A job opts in by declaring `outboxReturn` on the job itself:

| Field | Meaning |
|---|---|
| `outboxReturn.destination` (optional, default `"briefs"`) | Logical destination name, never a filesystem path. It must match both the destination this dispatcher accepts (`outboxDestination`, default `"briefs"`) and the destination declared on the job; the VPS resolves it to `<briefsRoot>/<leaderSegment>/<jobId>/` inside the outbox, where the leader segment is derived from the job-row owner (`leader:<name>` maps to folder `<name>`, e.g. `leader:personal` -> `personal`; any other owner is used as-is, and an owner unsafe after mapping is refused with `unsafe_path`). A mismatch is refused with `forbidden_destination` and nothing is written. |
| `outboxReturn.resultFileName` (optional, default `"result.json"`) | The exact result-file name the worker reads: `join(workspaceRoot, resultFileName)`, bytes verbatim (nested safe relative paths allowed). Absolute paths and empty/`.`/`..` segments are rejected at submit (`validation`) and re-checked in the worker (`unsafe_path`); the canonical path must stay inside the workspace root. |

Jobs without `outboxReturn` never touch either side of this path and
keep the legacy completion behaviour exactly, even on an
outbox-enabled dispatcher and node.

Flow: the worker stages the transcript and the exact result under
the claim fence before cleanup (as above); the remote client reads
each source locally bound to the root the worker authorized for it
(canonical workspace root for the result, per-run scratch dir for
the transcript): the canonical location must stay inside that root,
and the file is opened component by component beneath a pinned
root — pinned directory descriptors on Linux (`/proc/self/fd/<dirfd>/…`,
the openat spelling), a pinned working-directory walk with a verified
dev/ino/ctime chain on macOS (where `/dev/fd/<dirfd>/…` is not an
openat spelling and `/proc/self/fd` does not exist) — with no-follow
semantics on every component,
then bound to that authorized location and the pre-open inode
(final symlink, multiply-linked, non-regular, and over-cap sources
are likewise refused) — so an intermediate directory swapped for a
symlink after the worker's canonical check cannot redirect the read
outside the authorized root. The client uploads the bytes (base64)
via the `stageOutboxArtifact` node RPC.
The dispatcher re-checks the node's credential and the full fence
(token, holding node, attempt, unexpired lease) against the job row,
derives the fence's lease expiry and the leader from the row (never
from node input — a mismatching supplied leader fails
`other_leader`), verifies the declared length/SHA-256, and stages
the bytes into the VPS outbox — the upload temp file lives under the
outbox root and is removed afterwards; only the staged copy remains.
Publication is then the dispatcher's existing deferred
pre-terminal hook at `complete()`: bundle prepared, terminal
transaction committed, bundle renamed, callback activated — so the
bytes are staged on the VPS *before* the worker's cleanup removes
its scratch dir and published *before* any success is reported or
callback dispatched.

Failure behaviour:

- **Stale/expired lease, wrong fence, bad credential, undeclared
  outbox return, destination/leader/result-name mismatch, or a
  dispatcher with no outbox configured** — staging is refused before
  any upload temp is written (`stale_fence`, `unauthorized`,
  `outbox_not_declared`, `forbidden_destination`, `other_leader`,
  `outbox_unavailable`), so nothing is staged or published. A
  would-be-completed worker run surfaces the redacted, coded error
  as a failed completion (`required result unavailable …`); it never
  reports success.
- **Missing, unreadable, symlinked, traversing, or over-cap
  result** — refused locally by the worker/client checks above (a
  traversal declaration is already rejected at submit; a symlink
  escape — including an intermediate directory swapped for a
  symlink after the worker's canonical check — is rejected by the
  client's beneath-the-root open (descriptor-pinned on Linux,
  cwd-pinned with a verified identity chain on macOS)),
  with the same failed-completion outcome and no delivery. A completed
  completion for an `outboxReturn` job on a dispatcher with no
  outbox likewise fails `outbox_unavailable` instead of reporting
  success without delivery.
- **Transient transport failure** — the remote client retries a
  bounded number of times (3 attempts, small backoff) on transient
  codes only; deterministic refusals are not retried. If delivery
  still fails, the worker completes the run as failed with the
  redacted error (the node credential and payload are never
  echoed). An identical re-upload — including a retry after an
  ambiguous outcome — deduplicates to the first sequenced entry;
  different bytes for a staged kind conflict (`outbox_conflict`)
  and never overwrite the accepted copy, and a retry after the
  terminal commit is refused (`already_terminal`).
- **Size** — no artifact is bounded by one transport message. An
  artifact of at most 4 MiB (`OUTBOX_ARTIFACT_CHUNK_BYTES`) goes in
  one staging call; a longer one goes as consecutive fenced pieces
  (`offset`, each at most 4 MiB so a base64 piece fits the transport's
  8 MiB body bound) that the dispatcher assembles and checks against
  the declared whole-file size and SHA-256 before staging. A repeated
  piece is a no-op, an out-of-step piece is refused
  (`outbox_offset_mismatch`), and unfinished pieces are dropped when
  the job ends. The whole-artifact bound is 100 MiB
  (`OUTBOX_ARTIFACT_MAX_BYTES`), the same bound as one input file:
  it protects the dispatcher's disk, and both the node and the VPS
  outbox enforce it. A node sending pieces to a dispatcher that
  predates them fails closed (`integrity_mismatch`) — it never
  delivers a fragment.
- **Publication failure after the terminal commit** — exactly the
  held-callback behaviour described above: the callback stays held
  (never dispatched as a success) until descriptor recovery
  publishes the already-staged bundle.

This wiring serves the production node daemon transport
(`dispatcher --bind` / `node --name` in `src/service.js`). The
tailnet RPC surface in `private/tailnet.js` carries the same two
file routes for remote nodes: `job.readInputFile` (input files down)
and `job.stageOutboxArtifact` (result and transcript up).

Focused evidence: `node --test test/service-outbox.test.mjs` — the
production-service fixture matrix (portable happy path with
before-cleanup staging evidence, ordinary-job legacy path,
missing/symlink/mismatch/traversal failures, manual-claim staging
conflicts) plus the remote client's bounded-retry/redaction unit
checks.

## Remote tailnet pulls

Remote Mac pull nodes (`kind: "tailnet-mac"`) run over the authenticated
tailnet transport (`private/tailnet.js`) and stay opt-in at every layer.
The dispatcher bind is explicit: the dispatcher is constructed with
`tailnet: { bind, serverId, allowRemote: true }` (a concrete,
non-wildcard `host:port`; partial config fails construction before any
socket), and `startTailnetListener` hands that resolved bind to an
injected `listen` factory that owns the real socket and calls
`handler.handle(wireRequest, connection)` with connection metadata
derived from the socket's verified Tailscale peer. Enrolment tokens
may bind the expected verified Tailscale peer identity
(`createEnrolmentToken({ peerId })`); a Mac enrolment must present a
peer-bound token (an unbound token is refused for remote enrolment;
local enrolment retains unbound tokens) plus that peer and a
configured worker MCP endpoint, and both are stored on the node row.
Peer identity reaches the dispatcher only as that listener-attested
connection metadata — the node client sends no peer on the wire and
the handler ignores any wire-claimed peer — so every later call
(heartbeat, claim, fenced log/artifact/complete, drain) is checked
against the connection's verified peer: a credential replayed from
another identity fails `unauthorized`, and `removeNode` revokes
credential and peer binding together. The worker client
(`createTailnetNodeClient`, usable directly as the `PullNode`
dispatcher) is outbound-only: it opens no inbound socket, requires
explicit `remoteOptIn` plus a worker MCP endpoint before it will enrol
or claim, and authenticates the dispatcher cryptographically in every
response — the handler signs each result with its Ed25519
`serverSigningKey` over a transcript binding the `serverId`, the RPC,
a fresh per-request client nonce and the result, and the client
verifies it against its configured `expectedServerPublicKey` before
adopting anything, so a wrong server merely echoing the public
`serverId` cannot get its enrolment credential adopted (keypairs via
`generateTailnetServerKeys()`). Peer identity on the generic
submit/admin surface (`JobDispatcher.handle`) likewise comes only
from trusted transport context (`verifiedPeerId`, supplied by the
hosting server from the verified connection peer): a body-claimed
`peerId` is stripped there, and tailnet enrolment or peer-bound node
RPCs without that context fail closed — they belong on the fenced
tailnet transport, which talks only to the node-RPC allowlist
(submit, enrolment issuance, node removal and fleet traffic are
refused there before dispatch). Eligibility completes the boundary: a
`tailnet-mac` node fits work declaring `placement.remote` — pinned with
`placement: {host: "mac", remote: true}` or unpinned with
`placement: {remote: true}`, which any capable node (VPS included) may
run, least busy first; unlabelled and `host:vps` work stays
pinned to the VPS. Lease renewal after a
reconnect (same peer, same credential) extends the running job's
lease without a second claim.

Focused evidence: `node --test test/tailnet.test.mjs` (three
deterministic cases on doubles and virtual time, no live sockets) —
replay/revoked/wrong-server/missing-config fail-closed with no worker
listener; the labelled-Mac eligibility boundary; and reconnect lease
renewal without a second claim.

## Disposable GitHub workspaces

`createWorkspacePreparer` (`src/workspace.js`) prepares one disposable
GitHub checkout per code job on the node itself — no shared home
mounts. A job names the work in `workspace.repository` (`owner/repo`
or the equivalent `https://github.com/owner/repo[.git]` URL),
`workspace.ref` (the exact branch), and optionally `workspace.sha`
(the pinned 40-hex commit). The preparer asks the injected credential
provider (a function or `requestCredential(request)`) for exactly that
repository and ref, and validates the returned scope
(`{ token, repository, ref, sha?, canPush?, expiresAt? }`) before any
git runs: a cross-repository credential fails
`workspace_cross_repo_credential`, a ref/sha mismatch fails
`workspace_ref_mismatch`, and a missing/expired token fails
`workspace_auth_failed`, all with zero git calls.

The node daemon reads `gh auth token --hostname github.com` for each
repository job using the node account's `GH_CONFIG_DIR` or default gh
configuration — unless the job's authenticated claim carries the one
operator-supplied repository credential matching its repository
(exact `owner/repo` before `owner/*`; see below). Sign in with a fine-grained GitHub token scoped to the
intended repositories. Edit jobs need Contents write permission and an
attempt branch named `runner/<issue>/<session>` already pointing at the
submitted SHA. The agent commits its edits before exit. Claude edit sessions
(including isolated Ember and local workspaces) preapprove Bash, file tools,
Skill, Deck reads and Deck `call_service_tool` (scoped by the job's Deck
grant; a job with `denyDeckMutation` disallows it, and readonly sessions
never get it). Bash can run arbitrary shell commands. Dealer
encodes its permission ceiling in the v2 job it sends (`mode` and the
top-level `effort` pin); Runner no longer reads a `dealerJob` record
off a job. A job's own top-level `effort` reaches every CLI as its
effort pin (see Job above); an effort the named runtime cannot take — or whose
`clientId` names no launch runtime, so the effective runtime cannot
be determined at admission — is refused at submit. For repository edits Runner pushes
the resulting HEAD to that branch at the original clone URL. The ref
restriction is enforced by Runner. The GitHub token itself retains its
configured permissions across jobs. Ambient `GH_TOKEN` and `GITHUB_TOKEN`
are ignored. A missing login or classic token fails before launch with
`workspace_auth_failed`. Jobs without a repository keep their authorized
local path or scratch directory.

Operator repository credentials (NOT-1936): the dispatcher stores
operator-supplied, fine-grained repository tokens separately from job
data, keyed by an exact `owner/repo` pattern or the `owner/*`
wildcard. Store (or replace) one from stdin, never argv — the same
shape as `deck-key set`:

```sh
printf '%s' "$REPO_TOKEN" | agent-runner repository-credential set --pattern 'owner/repo'
printf '%s' "$REPO_TOKEN" | agent-runner repository-credential set --pattern 'owner/*'
agent-runner repository-credential list   # patterns only, never a token
agent-runner repository-credential remove --pattern 'owner/repo'
```

At claim time the dispatcher reads the store fresh and attaches only
the one match for the claimed job's repository to that job's
authenticated claim, alongside the standing Deck key. The claiming
node uses it in memory for that run's clone and push and never writes
it to job records, events, logs, transcripts, argv or workspace
files. Exact `owner/repo` beats `owner/*`; another owner gets only
its own match. No match keeps the node login above exactly as
before. A match that is missing its token, is a classic (or otherwise
non-fine-grained) token, or is refused by GitHub fails the job once
with `workspace_auth_failed` naming the repository owner — the node
never falls back to its login and never retries. Roll this version
out to every node before any caller raises its minimum Runner
version to require claim-carried repository credentials.

The clone runs in an isolated per-run scratch directory with an
isolated `HOME`/gitconfig, system git config disabled, and credential
helpers cleared. The token reaches git only through the
`AGENT_RUNNER_JOB_GIT_TOKEN` environment variable of the git child
processes (an askpass helper inside the scratch dir reads it from
there); it never appears in argv, the remote URL, emitted events, or
retained config, and the child environment is built from scratch so
no owner credential (e.g. `GH_TOKEN`) can leak in or fall back when
the per-run grant fails. After cloning, `rev-parse HEAD` must equal
the requested (or credential) SHA or preparation fails
`workspace_ref_drift`. `prepared.push()` publishes `HEAD` only to the
credential's authorized branch and only when the credential permits
pushing (`workspace_push_denied` otherwise); `prepared.currentHead()`
reads the checkout's current HEAD commit and `prepared.isAncestor()`
reports whether one commit is an ancestor of another (via
`git merge-base --is-ancestor`) — together they let node
finalization tell committed progress ahead of the checkout pin
from unchanged, uncommitted-only, or divergent/behind work — see the salvage publication
rule below). Failure, cancel (via
`AbortSignal`), and `dispose()` all remove the scratch tree; every
error is a `WorkspaceError` with a stable `code` and a
token-redacted message. Non-code work (no `workspace.repository`)
requests no Git credential and runs no git.

`LocalWorker` accepts an optional `workspacePreparer`: repository
jobs launch in the prepared checkout (successful edit runs on a
push-scoped credential push the authorized branch before completion),
the checkout is disposed before the single fenced completion, and a
preparation failure completes the job with the named workspace error
— no launch, and no fallback to a local workspace or owner
credential. `createFakeGit` is the deterministic git double behind
the focused evidence.

If Git rejects the final push to a `runner/` branch as non-fast-forward,
a successful edit still completes and returns its result when the remote
branch contains HEAD or a remote branch or pull request points directly
to HEAD. Runner reports `published: true` with `head` set and `pushedSha`
null in that case. It never force-pushes. If it cannot verify publication,
the push failure stands.

Committed progress is not lost when an edit run fails, times out, or
is canceled. During node finalization — after the run's terminal
status and reason are settled, before the checkout is disposed — an
edit run whose HEAD has commits ahead of its checkout pin publishes
that exact HEAD to the authorized (fenced temporary) branch through
the same job-scoped transport, with no run `AbortSignal` (a timed-out
or canceled run's signal is already aborted). The terminal status,
reason, and exit code are unchanged: the single fenced completion
still carries the original outcome, and the worker outcome reports
`published: true` together with `head` (and `pushedSha`) at the exact
published commit. A successful edit run's return is preserved — it
still completes and reports the same published head. Nothing is
published when HEAD still equals the pin — an unchanged run or
uncommitted-only working-tree edits (no push call is made) — nor for
readonly runs, nor when the credential cannot push (an edit that
cannot push still fails closed before launch); a salvage push failure
is recorded as `publicationError` on the outcome and never masks the
original terminal status or reason. Salvage also fails closed when
HEAD movement ahead of the pin cannot be proven — a prepared
workspace without `currentHead()`/`isAncestor()`, a missing
pin/HEAD, or a HEAD that merely differs from the pin without being
ahead of it (the pin is not an ancestor of HEAD, e.g. the agent
reset or replaced HEAD with an older or unrelated commit) —
recording a `publicationError` and making no push call, rather than
treating an unknown or divergent HEAD as committed progress.

Focused evidence: `node --test test/workspace.test.mjs` (deterministic
cases on doubles and virtual time) — fake git checks
out the requested SHA and permits an authorized branch push with no
token in argv, remote URL/config, events, or retained files; ref
drift and cross-repository/mismatched/expired credentials are
rejected by name with scratch cleaned; non-code work requests no
credential and an auth failure through `LocalWorker` cleans scratch,
launches nothing, and never presents the owner credential; and a
committed edit publishes its exact HEAD on timeout, failure, and
cancel with the original terminal status/reason intact (and a
successful return preserved), while uncommitted-only, unchanged,
divergent-HEAD, and
readonly unsuccessful runs publish nothing.

## Fleet snapshots and health events

`JobDispatcher.fleetSnapshot()` projects the enrolled nodes (healthy,
drained or offline, with stale heartbeats flagged; removed nodes are
retained only in `summary.removed` — omitted from `nodes` and from the
active, total and health counts, and generating no `node_lost`
incident, so `admin retire` clears a retired node's lost-node alert
permanently), running
jobs, queued jobs with their reasons, and per-account quota into one
snapshot (also `GET /fleet`). Accounts are resolved once per
`(client, account)` and include running and queued job counts.
The projection omits sensitive data. Job prompts, wake targets, grant references and
node credentials are narrowed out before it is built, and the typed
client rejects any fleet payload carrying such keys. The same snapshot
is available as `client.fleet()`, the MCP tool `fleet_snapshot`, and
`agent-runner fleet --json --fixture` (the two-node fixture:
`createFleetFixtureSnapshot`).

Health transitions publish into a durable, sequenced log
(`readFleetHealthEvents`, `GET /fleet/health-events`, MCP
`fleet_health_events`, `client.fleetEvents({ cursor })`): one
`node_lost` event per lost node, one `login_expired` per expired CLI
login and one `account_capped` per newly capped account. Observing the
same condition again — a repeated expiry sweep, a repeated failed
heartbeat, another snapshot read — emits nothing; recovery (heartbeat,
fresh login, freed quota or a raised cap) rearms the incident, so the
next occurrence publishes again. Events are observed on heartbeats,
expiry sweeps, drains, enrolment, claims, terminal commits and snapshot
reads, and the incident/login state persists in SQLite, so dedup
survives a restart. A fleet cursor (`encodeFleetCursor`) replays
exactly the transitions after it: reconnecting and resuming from the
last cursor loses none.

Focused evidence: `node --test test/fleet.test.mjs` (three deterministic
cases on doubles and virtual time) — the two-node dispatcher snapshot
with counted-once accounts and no leaked secret/prompt; one event per
incident across repeated failures with rearm-on-recovery for all three
transition types and cursor reconnect; and the client/MCP/CLI fixture
path returning the same snapshot and transitions.

## Local development

No install step is needed (zero dependencies); the committed
`package-lock.json` records the empty dependency graph.

```sh
node --test test/package.test.mjs   # focused packaging checks
node --test test/protocol.test.mjs  # v1 contract / golden-vector checks
node --test test/client.test.mjs    # typed submit client / CLI / MCP checks
node --test test/jobs.test.mjs      # durable fenced job queue checks
node --test test/leases.test.mjs    # pull-node enrol/drain/lease-expiry checks
node --test test/adapters.test.mjs  # launch-adapter snapshot / boundary checks
node --test test/linux-budget.test.mjs  # Linux budget / transient-unit checks
node --test test/darwin.test.mjs        # Darwin telemetry / keep-awake checks
node --test test/callback.test.mjs      # durable callbacks / owner transfer checks
node --test test/eligibility.test.mjs   # eligibility / sign-in probes / blocked expiry checks
node --test test/quota.test.mjs          # account quota registry checks
node --test test/node.test.mjs          # local pull worker claim→cleanup checks
node --test test/fleet.test.mjs         # fleet snapshot / health-event checks
node --test test/outbox.test.mjs        # fenced outbox result/transcript return checks
node --test test/tailnet.test.mjs       # remote tailnet pull authentication checks
node --test test/workspace.test.mjs     # disposable GitHub workspace / per-run credential checks
```

## Pack and install locally (offline)

```sh
# Inspect exactly what would ship:
npm pack --dry-run --json

# Build the tarball (not-so-fat-agent-runner-0.16.1.tgz):
npm pack

# Install the tarball offline into a consumer project:
mkdir -p /tmp/consumer && cd /tmp/consumer
npm init -y
npm install --offline --ignore-scripts /path/to/not-so-fat-agent-runner-0.16.1.tgz
./node_modules/.bin/agent-runner --version   # 0.16.1
```

Consumers on a machine without registry access keep working because the
package has no dependencies to fetch.

## Releasing

See [docs/releasing.md](docs/releasing.md) for the reproducible public
npm release procedure, including checksum recording and verification.
