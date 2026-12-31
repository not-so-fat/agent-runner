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
  the job's failure reason (its first 500 characters).

Runner decides the job's status from those two fields. The result
*file* is the worker's full answer and is returned to the job owner
whole — whatever its outcome and whatever its length — see
"Returning the result file" below. A worker never needs to shorten a
result or its summary to get it delivered.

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

**Readonly jobs.** A readonly worker cannot write the result file, so
for a readonly job declaring `result.path` the Runner takes the block
from the worker's *final assistant message* only (Claude/Cursor
`assistant` text, Codex `agent_message`): it extracts the fenced
`agent-result` block there, validates it through the rules above, and
the Runner alone writes the declared path (the final message,
verbatim) before the file is read, staged and published exactly as an
edit-mode result — staging stages that declared `result.path` even
when it differs from `outboxReturn.resultFileName`. The block must be
in an assistant message: a result event carrying one does not count
when no assistant message exists. No block in the final message is
`result_missing`
— even when an earlier message carried one — and an unreadable block
is `result_invalid`; neither writes or publishes anything, and
neither touches a file already at the declared path (it is left
untouched and its staging is skipped). Worker
permissions are unchanged (readonly still has no write tool), and
edit jobs keep deciding from the file the worker itself wrote.

## Returning the result file

A job that runs on a node without access to the owner's filesystem
declares a portable outbox return (`outboxReturn`). For such a job
the result file itself — not an excerpt — is returned to the owner:

| Job ends | Result file at `result.path` | Returned to the owner |
| --- | --- | --- |
| `completed` (`done`/`partial`) | present | yes |
| `failed` `worker_blocked` / `worker_failed` | present | yes |
| `failed` `result_invalid` (block unreadable) | present | yes |
| `failed` `result_invalid` (readonly) | Runner wrote nothing — an invalid readonly final block returns nothing, even if a pre-existing file sits at `result.path` (left untouched and never staged) | nothing |
| `failed` for any other reason (`adapter_exit`, timeout, …) | present | yes |
| `failed` `result_missing`, or any failure before a result was written | absent | nothing to return |
| `canceled` | either | no (the owner ended the run) |

"Returned" means: the node stages the file's exact bytes under the
claim fence, and the dispatcher publishes them — with a manifest —
to the owner's destination through the fenced pre-terminal hook,
before the wake callback can dispatch. The job's status, failure
code and reason are unchanged by the return.

- **Length.** The file travels as fenced pieces of at most 4 MiB, so
  it is never limited by the size of one transport message. The
  only bound is 100 MiB per file, the same bound as one input file,
  which protects the dispatcher's disk. The transcript travels the
  same way.
- **Link.** A failed job's `failure.result` names the returned file:
  `{ artifactRef, path, sizeBytes, sha256 }`, where `path` is the
  published file on the dispatcher host. `failure.reason` stays a
  short excerpt; the linked file is the whole result.
- **Manifest.** The published `manifest.json` carries
  `terminal: { status, failureCode }` and, on the result entry,
  `resultFileName` (the declared `result.path`), so a reader of the
  bundle alone knows how the run ended and what the owner calls the
  file — including when the file has no readable `agent-result`
  block.

Which bytes are returned is bound to the declared file.
`result.path` and `outboxReturn.resultFileName` are accepted
independently, and the outcome is decided from `result.path`. For
every failed ending the staged (and therefore published) bytes are
the declared `result.path` file — e.g. `verdict.json` when
`result.path` is `verdict.json` and `outboxReturn.resultFileName` is
`result.json` (or absent) — never bytes from the `resultFileName`
file. When the node read that file to decide the outcome
(`worker_blocked`, `worker_failed`, `result_invalid`), the bytes
returned are the exact bytes it read, snapshotted in memory before
staging, never a rewrite made while the transcript stage is in
flight. For `worker_blocked`/`worker_failed` the hook additionally
requires the staged result to carry the outcome and the `summary`
the failed terminal carries, compared verbatim over the reason's
500 characters — including any `worker_blocked:`/`worker_failed:`
prefix the summary itself starts with. For the other failed endings
the staged result must be recorded under exactly `result.path`.

A failed run that never read its result (nonzero exit, timeout)
returns the declared file only when that run wrote it: a file last
modified before the run launched is a leftover of an earlier run in
the same workspace and is not returned.

A staged result that is missing, fails its length/hash check, is
recorded under another name, or (for `worker_blocked`/
`worker_failed`) does not match its terminal publishes nothing: the
terminal commits as failed, no bundle appears under the destination,
and any staged partials stay inspectable in the outbox only. A stale
fence publishes nothing and withholds the terminal exactly as it does
for a completed result.

## Failure shape

Every failed terminal job carries one shape in its status snapshot and
in its terminal event:

```json
{ "status": "failed", "failure": { "code": "worker_blocked", "reason": "needs the missing credential" } }
```

A failed job whose result file was returned also carries
`failure.result` (see "Returning the result file").

`code` is the stable machine code from the table above (or
`deck_bind_failed`, `adapter_exit`, `runtime_auth_failed`, … for
pre-launch/launch failures); `reason` is the human-readable detail.
