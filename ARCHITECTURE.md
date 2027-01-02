# agent-runner architecture

Reviewed: 2026-12-30 at 24ac133

Changes to **Owns** or **Does not own** require Yusuke’s approval.
The leader decides changes to every other section.

## Purpose

Runner lets a caller submit an agent job, follow its progress and collect its result.
A dispatcher schedules the job and a pull node runs it.

## Owns

- The dispatcher serves HTTP on loopback (default `127.0.0.1:2210`).
  It authenticates callers, derives job identity from the grant and deduplicates
  submissions by owner and job ID.
- Its SQLite database records grants, worker-deck approvals, enrolled nodes,
  jobs, leases, events and pending callbacks. The dispatcher decides which
  node can claim work from its capabilities, account availability and headroom.
  Measured requirements need a conforming report. A profile failure alone
  does not disqualify a node for every job.
- The dispatcher fences stale attempts, commits terminal outcomes and queues
  callbacks in the same transaction. Its sweep runs every five seconds by
  default to expire stale state and retry callbacks. Status and list are reads.
  The same sweep deletes terminal jobs that finished longer ago than the
  finished-job retention (`AGENT_RUNNER_RETENTION_DAYS`, default 8 days,
  `0` off) with their events and per-job rows, in small batches that yield
  to the event loop, skipping jobs with a pending/held callback or an
  outstanding deferred publication — so `dispatcher.db` stays bounded.
- The pull node enrols, sends heartbeats (default 15 seconds), refreshes its
  profile every five minutes and claims jobs. It checks local capacity,
  prepares disposable workspaces, launches and stops agent processes,
  collects their results and cleans up.
- The dispatcher stores repository credentials the operator supplies and sends the matching one to the claiming node
  on its authenticated claim (exact `owner/repo` before `owner/*`, one
  match only). The node holds it in memory only, for that run's clone
  and push; no match keeps the node's own login, and a missing,
  classic or refused match fails once naming the owner, with no
  fallback.
- The optional outbox publisher checks staged artifacts against the active
  attempt before publishing results and transcripts.

## Does not own

- No caller workflow or decision about what work to submit next. A wake
  target is opaque to Runner.
- No deck catalog or authority to create decks. Approvals refer to UUIDs.
- No repository access provisioning beyond storing the operator-supplied
  credentials above and delivering the one match on claim. No Deck
  lookup, service-to-service credential lookup or additional owner
  list. A workspace uses the supplied grant for the requested
  repository and ref.

## Contracts

A module names another module only in its **Uses** table.
Only `agent-box` knows the internals of two modules.

Provides

| Interface | Definition or example |
| --- | --- |
| Job submission v2 | [Schema](contract/job.schema.json) and [examples](contract/vectors/) |
| Node report v2 | [Schema](contract/node-report.schema.json) and [selection cases](contract/vectors/node-selection/) |
| `runner.fleet.headroom.v1` | [Heartbeat and fleet example](contract/runner.fleet.headroom.v1.json) |
| `agent-result/1` | [Worker verdict and example](contract/agent-result.md) |
| Wire protocol and v1 record validators | [Protocol](src/protocol.js) |
| Worker-deck policy export and catalog import | [Versioned formats](docs/worker-decks.md) |

Uses

| Interface | Pin |
| --- | --- |
| Agent Deck MCP `/mcp` | MCP `2024-11-05` ([client](src/deck-mcp.js)) |

## Data and secrets

- The state directory (0700) is `$AGENT_RUNNER_STATE_DIR`, then
  `$XDG_STATE_HOME/agent-runner`, then `~/.local/state/agent-runner`.
- `dispatcher.db` stores hashes of grant references. By contrast, its
  `deck_keys` table stores raw standing keys so an authenticated node
  can receive the selected key on claim. Keys stay out of job records and events.
- Its `repository_credentials` table likewise stores raw operator
  repository credentials, separately from every job row, keyed by an
  exact `owner/repo` pattern or the `owner/*` wildcard. Only the one
  match for a claimed job's repository rides that job's claim.
  Repository tokens stay out of job records, events, status/list
  snapshots, logs and transcripts, and the node never writes its
  claim token to workspace files.
- `admin-token` and `nodes/<name>.credential` are local secrets (0600).
  Provider logins stay on the node. Disposable Git workspaces use per-run
  credentials and do not inherit the operator's Git credentials.
- The worker reads the declared result path relative to its workspace.
  Portable returns stage under `$AGENT_RUNNER_OUTBOX_ROOT` (default
  `<state>/outbox`) and publish to `<briefsRoot>/<leader>/<jobId>/`.

## Deploy

- [Release procedure](docs/releasing.md) for public npm package
  `@not-so-fat/agent-runner` uses annotated `vX.Y.Z` tags.
  The package ships the MCP client and standing key store. Fenced outbox
  publishing and signed tailnet transport require the repository's private modules.
- Install with `npm install -g @not-so-fat/agent-runner` on Node >= 22.5.0.
  [Start the dispatcher and pull node](README.md#production-transport-dispatcher-and-node-daemons).
- To roll back, stop the daemons, reinstall the previous compatible version
  with `npm install -g @not-so-fat/agent-runner@<version>` and restart them.

## Open questions

- 2026-12-30: **Runner's contract names its callers.** The test vectors are called `dealer-developer` and `leader-edit`, and agent-dealer's copy notes Runner fields such as `audit.dealerJob`. Is that Runner carrying Dealer's concept, or only an example name?
