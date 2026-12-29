# Fleet headroom admission (`runner.fleet.headroom.v1`)

Runner admits work by live node headroom, not by job count, host, or
poll order. Every node reports a headroom sample with its 15-second
heartbeat; the dispatcher persists it, Runner checks it before a
claim and again locally before launch, and the fleet snapshot
publishes it for agent-box leader decisions. A versioned example for
agent-box consumers lives in
[`contract/runner.fleet.headroom.v1.json`](../contract/runner.fleet.headroom.v1.json).

## The sample

| Field | Unit | Meaning |
|---|---|---|
| `load1` | 1-minute load average | `os.loadavg()` first figure |
| `cpuCount` | logical cores | divisor for `loadPerCore` |
| `loadPerCore` | loadavg-1min per logical core | derived: `load1 / cpuCount` |
| `availableMemoryMiB` | MiB | Linux `MemAvailable`; macOS free+inactive+speculative pages (`vm_stat`) |
| `swapUsedMiB` | MiB | Linux SwapTotal−SwapFree; macOS `vm.swapusage` used |
| `runningJobIds` / `runningJobCount` | jobs | jobs this node reports running (count must match the ids) |
| `accounts` | — | account/client attribution for served logins, with `active`/`capped`/`unknown` and `resetAt` where reported |
| `observedAt` | epoch ms | when the OS figures were read |

## Admission

Runner alone checks resources; no other component admits work. A node
is refused — the job stays `queued`, no attempt is burned — when a
fresh sample is:

- below `minAvailableMemoryMiB` available memory, or
- above `maxLoadPerCore` load per core, or
- above `maxSwapUsedMiB` swap used.

Boundary equality admits (refusal is strictly below/above). A stale
sample (older than the freshness window, 30s by default — two
heartbeats) or a missing/invalid sample never proves capacity. A
node with no sample at all waits with an explicit
`headroom unknown: …` refusal whenever admission is required: on a
headroom-configured dispatcher (the production service/bin always
configure limits, and `headroomRequired: true` forces it
programmatically) or once any enrolled peer reports samples, so an
unmeasured node cannot take work while sampled peers are full.
Only a purely legacy fleet — a bare dispatcher with no sample
reported by any node — leaves unmeasured nodes claimable, and even
then they rank behind every sampled node.

Locally, the node re-checks a fresh sample before claiming and again
before launch (including inside the contained launcher, immediately
before the unit starts). Both gates bypass the sampler cache and
re-read the OS figures, so pressure that landed after an earlier
reading refuses instead of riding a cached healthy sample; cached
readings keep their original `observedAt` and age honestly in the
fleet snapshot. A last-second refusal releases the claim
back to `queued` with an `awaiting headroom: …` reason. Check +
reserve admissions are serialized through one gate per node so
concurrent workers cannot overcommit the same sample.

## Ranking

Among online, capable, compatible nodes with room, the least loaded
wins: lowest `loadPerCore`, then more `availableMemoryMiB`, then
fewer running jobs, then the stable node id. There is no host
preference and no elapsed-time bypass — a healthy VPS can win
immediately, and a job queued for 30s or 10 minutes still goes to its
least-loaded eligible peer. Affinity (resume pinned to one node),
draining, and the linked-retry infrastructure-failure yield are
preserved; a pinned job never migrates.

## Configuration

Limits are per-node: a node reports its own limits in its sample
(`limits`), and the dispatcher enforces those, falling back to its
configured defaults for samples without them. Each limit may be
`null` to disable that dimension.

Node service (options or environment, validated at startup — invalid
values fail closed):

| Environment | Option | Light default | `vps` profile |
|---|---|---|---|
| `AGENT_RUNNER_HEADROOM_PROFILE` | `headroomProfile` | `light` | `vps` |
| `AGENT_RUNNER_HEADROOM_MIN_AVAILABLE_MIB` | `headroomLimits.minAvailableMemoryMiB` | 512 | 1024 |
| `AGENT_RUNNER_HEADROOM_MAX_LOAD_PER_CORE` | `headroomLimits.maxLoadPerCore` | 4 | 1.5 |
| `AGENT_RUNNER_HEADROOM_MAX_SWAP_MIB` | `headroomLimits.maxSwapUsedMiB` | 8192 | 1024 |

Dispatcher service accepts the same environment/`headroomLimits` /
`headroomProfile` / `headroomFreshAfterMs` options for its defaults.
Programmatic use: `resolveHeadroomConfig`, `resolveHeadroomLimits`,
`evaluateHeadroom` from `src/headroom.js`
(subpath `@not-so-fat/agent-runner/headroom`).

## Fleet snapshot

`nodes[].headroom` carries the contract id, `fresh`/`stale` status
and age, the figures above with `units`, the effective `limits`, and
`refusalReason` (`null` when admissible). `accounts[]` rows carry
`status` (`active`/`capped`/`unknown`), `resetAt` where reported,
`probedAt`, `fresh`, and `evidence` (`quota`, `capability`, or
`unknown` — missing evidence is explicitly unknown, never implied
available). Quota-registry evidence outranks node capability
evidence; capability evidence (signed-in `yes`, or a login-bound cap
with its reset) fills pairs the registry has never probed.
