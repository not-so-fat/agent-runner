# Worker result block (`agent-result/1`)

A job may declare `result: { path }` in the v2 job contract
(`contract/job.schema.json`): the path, relative to the job workspace,
of the result file the worker writes on the node that runs it.

The worker writes its verdict as a fenced `agent-result` JSON block in
that file:

````markdown
# Worker result

```agent-result
{"schema": "agent-result/1", "outcome": "blocked", "summary": "needs the missing credential"}
```
````

The block is a JSON object (schema `agent-result/1`). Runner reads
exactly two fields from it and nothing else:

- `outcome` — one of `done`, `partial`, `blocked`, `failed`.
- `summary` — a human-readable string; on a failing outcome it becomes
  the job's failure reason verbatim.

## Completion rule

For a job carrying `result.path`, completion is decided by this
outcome, read on the node that ran the job — not by the CLI exit code
alone:

| CLI exit | Result file | Outcome | Job status | `failure.code` | `failure.reason` |
| --- | --- | --- | --- | --- | --- |
| not 0 | (not read) | — | `failed` | `adapter_exit` | adapter exit detail |
| 0 | missing | — | `failed` | `result_missing` | required result not found |
| 0 | present, no readable outcome | — | `failed` | `result_invalid` | no readable `agent-result` outcome |
| 0 | present | `blocked` | `failed` | `worker_blocked` | the block's `summary` |
| 0 | present | `failed` | `failed` | `worker_failed` | the block's `summary` |
| 0 | present | `done` or `partial` | `completed` | — | — |

A job with no `result` keeps the exit-code rule: exit 0 completes,
nonzero fails `adapter_exit`. (Dealer jobs set no `result`.)

## Publication of blocked/failed results (portable outbox)

When a job also declares a portable outbox return (`outboxReturn`),
a `blocked` or `failed` outcome is still a declared worker result the
leader must read. Its bytes are staged under the claim fence like any
result, and the valid staged bundle — the exact result bytes plus its
published manifest — is published through the same fenced
pre-terminal hook and deferred commit as a completed result, before
the wake callback can dispatch. The terminal itself is unchanged: the
job remains `failed` with `worker_blocked`/`worker_failed` and the
block's `summary` as the reason.

`result.path` and `outboxReturn.resultFileName` are accepted
independently, and the outcome above is decided from `result.path`.
For a `blocked`/`failed` outcome the staged (and therefore
published) bytes are the exact bytes the node read from the declared
`result.path` file to decide the outcome — e.g. `verdict.json` when
`result.path` is `verdict.json` and `outboxReturn.resultFileName` is
`result.json` (or absent) — never bytes from the `resultFileName`
file, and never a same-outcome/same-summary rewrite of that file made
while the transcript stage is still in flight: the node snapshots
the deciding bytes in memory before staging and stages the snapshot.
The hook likewise binds
publication to the deciding evidence: the staged result must carry
the outcome and the `summary` the failed terminal carries, compared
verbatim — the summary is the failure reason unchanged, even when
the summary itself starts with `worker_blocked:` or `worker_failed:`.

Only that evidence publishes. A blocked/failed terminal whose staged
result is missing, malformed (no readable outcome), or does not match
its failure code or summary — and every unrelated failure
(`adapter_exit`, `result_missing`, `result_invalid`, …) or
cancellation — publishes
nothing: the terminal commits as failed/canceled, no bundle appears
under the briefs destination, and any staged partials stay
inspectable in the outbox only. A stale fence publishes nothing and
withholds the terminal exactly as it does for a completed result.

## Failure shape

Every failed terminal job carries one shape in its status snapshot and
in its terminal event:

```json
{ "status": "failed", "failure": { "code": "worker_blocked", "reason": "needs the missing credential" } }
```

`code` is the stable machine code from the table above (or
`deck_bind_failed`, `adapter_exit`, `runtime_auth_failed`, … for
pre-launch/launch failures); `reason` is the human-readable detail.
