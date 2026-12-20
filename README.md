# agent-runner

Standalone Node scheduler and worker runtime, published as the private,
versioned npm package `@not-so-fat/agent-runner` (currently `0.1.0`).
The package has zero dependencies and requires Node >= 20.

## Entry points

| Subpath | Purpose |
| --- | --- |
| `@not-so-fat/agent-runner` | Main entry; re-exports every subpath surface. |
| `@not-so-fat/agent-runner/protocol` | Versioned wire protocol (`PROTOCOL_VERSION`, message types, validation). Side-effect free: loading it starts no service. |
| `@not-so-fat/agent-runner/dispatcher` | In-memory job dispatcher with an injectable clock. |
| `@not-so-fat/agent-runner/node` | Worker node descriptor, hello/heartbeat messages, explicit start/stop. |
| `@not-so-fat/agent-runner/adapters` | Adapter registry plus an in-memory adapter double. |
| `@not-so-fat/agent-runner/client` | Generic request/response client plus the typed submit client (`createSubmitClient`) over an injected transport. |
| `@not-so-fat/agent-runner/fixture` | Deterministic in-memory v1 fixture transport built from the golden vectors. |
| `@not-so-fat/agent-runner/mcp` | Leader MCP tools (including Dealer stream/completion) over a typed submit client. |

The package also installs an `agent-runner` binary:

```sh
agent-runner --version   # prints 0.1.0
agent-runner protocol    # prints agent-runner/0.1.0
agent-runner --help
```

Consumers negotiate on the protocol version:

```js
import { PROTOCOL_VERSION } from "@not-so-fat/agent-runner/protocol";
// PROTOCOL_VERSION === "0.1.0"
```

## v1 contracts

The protocol and main entry points also publish versioned v1 contract
schemas and validators (`CONTRACT_VERSION` is `"1.0.0"`; only major 1 is
accepted, any other major fails validation):

- **Job** — idempotency key, owner, client/account, prompt, mode
  (`readonly`/`edit`), deck/profile, workspace ref, weight, constraints,
  resume affinity, outbox topics and an opaque callback reference.
  `validateJob`, `validateJobForGrant`, `createJobMessage`.
- **Grant** — subject, scopes (`job.readonly`, `job.edit`, `node.enrol`,
  `node.heartbeat`, `node.claim`, `events.read`, `events.write`,
  `grant.issue`, `grant.renew`, `grant.revoke`), issue/renew/revoke on
  virtual time. Grants carry an opaque `reference`, never a reusable secret;
  validators reject secret-bearing keys anywhere in a payload.
- **Node** — enrol, heartbeat (with capacity snapshot) and claim, plus the
  lease fence (`fencingToken`) a claim is bound to; stale fences fail.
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

## Typed submit client, CLI and MCP tools

`createSubmitClient` (from `client`, and re-exported by the main entry)
exposes typed operations over one injected transport, authenticated for one
owner at construction — pass a v1 `grant` object, or `grantId` +
`authReference` for an opaque credential. The credential travels only in
the request envelope and never appears in results or errors. `wakeTarget`
is an opaque caller-owned handle passed through untouched.

- `submit(job, { wakeTarget })` — queued acknowledgement with run ID,
  queued reason and cursor; idempotent by `idempotencyKey`, scoped per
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

`--fixture` selects the in-memory v1 fixture transport
(`createFixtureTransport`, golden vectors, virtual time, no service). MCP
tools mirror the typed operations: `submit_job`, `job_status`, `list_jobs`,
`wait_job`, `cancel_job`, `resume_job`, `job_capacity`, `drain_jobs`, plus
`dealer_stream` and `dealer_complete`. Focused evidence lives in
`test/client.test.mjs`.

## Local development

No install step is needed (zero dependencies); the committed
`package-lock.json` records the empty dependency graph.

```sh
node --test test/package.test.mjs   # focused packaging checks
node --test test/protocol.test.mjs  # v1 contract / golden-vector checks
node --test test/client.test.mjs    # typed submit client / CLI / MCP checks
```

## Pack and install locally (offline)

Distribution is by private, versioned tarball — the package is marked
`private` and is never published to a public registry.

```sh
# Inspect exactly what would ship (five entry points + binary):
npm pack --dry-run --json

# Build the tarball (not-so-fat-agent-runner-0.1.0.tgz):
npm pack

# Install the tarball offline into a consumer project:
mkdir -p /tmp/consumer && cd /tmp/consumer
npm init -y
npm install --offline --ignore-scripts /path/to/not-so-fat-agent-runner-0.1.0.tgz
./node_modules/.bin/agent-runner --version   # 0.1.0
```

Consumers on a machine without registry access keep working because the
package has no dependencies to fetch.

## Releasing

See [docs/releasing.md](docs/releasing.md) for the reproducible private
tarball release procedure, including checksum recording and verification.
