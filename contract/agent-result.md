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

## Failure shape

Every failed terminal job carries one shape in its status snapshot and
in its terminal event:

```json
{ "status": "failed", "failure": { "code": "worker_blocked", "reason": "needs the missing credential" } }
```

`code` is the stable machine code from the table above (or
`deck_bind_failed`, `adapter_exit`, `runtime_auth_failed`, … for
pre-launch/launch failures); `reason` is the human-readable detail.
