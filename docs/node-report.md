# Node report v2 and capability selection

Specification for the node report a node sends about its own profile
and capabilities, and how a job's `requires` and `placement.node`
are checked against it. The schema is
`contract/node-report.schema.json`; the job-side vocabulary lives in
`contract/job.schema.json`. Fixtures live in
`contract/vectors/node-selection/` and are exercised by
`test/contract.test.mjs`.

This document was specified in NOT-1832 (specification only at that
point). NOT-1833 adds the measured reporting: a node now probes these
facts at startup and on the five-minute capability cadence and carries
them in its enrolment/heartbeat capability report, and the fleet read
shows them per node. The runtime gate landed in NOT-1834:
eligibility (`src/eligibility.js` check 1c, shared by submit admission
and claim) enforces `requires` against the measured facts a node
reports — a conforming profile's capability entries, carried on the
sanitized capability report — and fails closed (`never`) on a missing
or failed profile, a missing entry, or a duplicated name. A bare
enrolment capability string never proves a measured name; the legacy
`tool:browser` path is retained, and a measured `browser` capability
also offers `tool:browser`. Nothing here adds job secret support: a
`secrets` field is not part of either contract and is rejected by name
(see the `secrets` reject vector).

## Runtime profile check (NOT-1835)

The dispatcher serves one profile, `node-profile/1` (version
`1.0.0`), with a standalone default when none is configured
programmatically (`getNodeProfile()`; the node RPC of the same name).
A node daemon fetches it at startup and every five minutes and runs
the shared check (`src/node-profile.js`) under the job identity —
its own process environment, exactly what a launched job sees:
required tool and client binary versions (`tools.gh`,
`tools.git`, `tools.node`, `clients.<runtime>`), a non-empty `PATH`,
and writable home and scratch directories. `agent-runner node
doctor` runs the same check, prints one line per check
(`tools.gh: no: binary not found`), and exits nonzero when the node
does not conform.

The report rides the node's heartbeat snapshot (`nodeProfile`) and
projects into the fleet snapshot as `nodes[].profile` with
`conforms: false` and the check lines when a required check fails.
Publishing uses only this document's fixed failure reasons:
`unsupported-profile` (the served profile id/version is not
understood), `probe-failed` (a version probe errored), and
`version-unavailable` (a required binary/version or environment
check is missing), mapped by `toNodeReportV2`. A failing episode
emits exactly one deduplicated `node_nonconforming` fleet health
event; recovery rearms it and a recurrence emits a new one.
Conformance is report-only — no scheduling gate reads it, so
otherwise eligible jobs still flow to a nonconforming node.
Optional capabilities (`os`, `arch`, `container`, `browser`,
`xcode`) are reported separately in the check's `capabilities` and
never affect conformance.

## Node report

A v2 node report is a closed object -- unknown fields are rejected:

| Field | Meaning |
| --- | --- |
| `contractVersion` | Always `"2.0.0"` for this report contract. |
| `nodeId` | The reporting node's id; the same name a job may pin with `placement.node`. |
| `profile` | Conformance profile (below). |
| `capabilities` | Offered capabilities with versions (below). |

### Profile

`profile.version` is the profile version the node reports against
(currently `"1.0.0"`). `profile.status` is:

- `conforms` -- the node meets that profile. `profile.reason` must
  be `null`.
- `failed` -- the node does not meet it. `profile.reason` must be
  exactly one of the fixed failure reasons:

| Reason | Meaning |
| --- | --- |
| `unsupported-profile` | The reported profile version is not understood by the reader. |
| `probe-failed` | A capability probe errored. |
| `version-unavailable` | A capability's version could not be read. |

Any other `reason` string, a non-null reason on a conforming
profile, a missing `version`, or any other status value is invalid
against the schema. A failed profile is a well-formed report: the
node is known, but it conforms to nothing and satisfies no
requirement.

### Capabilities and versions

`capabilities` holds at most one entry per offered capability:
`{ "name": ..., "version": ... }`. The closed name set is `os`,
`arch`, `container`, `browser`, and `xcode`. Presence of an entry
means the capability is offered; `version` is the probed version
string (for example an OS release for `os`, a toolchain release for
`xcode`), or `null` when the capability is offered but its version
could not be read. An unknown capability name is invalid against the
schema, and so is a repeated name: the schema caps each name at one
entry (`contains` with `maxContains: 1`), so a valid report never
carries two conflicting versions for one capability
(`reject/capability-duplicate-name.json`).

## Measured reports (NOT-1833)

The measured facts ride the existing sanitized capability report
(`runtimeCapabilities`) that enrolment and every heartbeat already
carry, so no new transport field is needed and legacy reports without
them keep their exact shape. A measured report adds:

- `nodeReport` -- `{ contractVersion: "2.0.0", profile, capabilities }`
  in the shape above (the fleet read completes it with the node's
  `nodeId`). `os` is `<platform>-<os release>` and `arch` is the
  process architecture. `container` is offered only when `docker
  version --format {{.Server.Version}}` actually answers against its
  daemon (the server-scoped format, so the reported version is the
  daemon's, not the CLI client's): an absent binary or an unusable
  daemon reports `container: false` and offers nothing.
  `browser` is offered when a valid node-local browser MCP tool is
  configured (version `null`: an MCP server is not probed as a version
  command). `xcode` is offered only on macOS when `xcodebuild -version`
  answers.
- `container` -- the same working-daemon verdict as a boolean.
- `versions` -- normalized versions of `claude`, `codex`, `gh`, `git`
  and `node` (each a version token or `null`); the probed runtimes also
  carry their token as `clients.<runtime>.version`. Existing client
  sign-in state/reasons and the `tools` list are preserved unchanged.
- `failures` -- per-probe fixed reasons only (`binary-not-found`,
  `daemon-unavailable`, `probe-failed`, `version-unavailable`,
  `unsupported-profile`).

Probes run as the job user with the node's own environment, and their
output never crosses the wire: a version probe keeps only the first
version-shaped token in the output, bounded structurally (capped
numeric components; a suffix with at most four segments of at most
eight characters, whole token at most 64 characters -- an over-bound
suffix such as marker text glued onto a version is dropped wholesale,
keeping only the numeric core), and a failed probe's
stdout/stderr/error text is never read -- only the outcome branch
becomes a fixed reason. The sanitizer re-derives every field above
from any input report (closed capability names, per-name version
shapes, fixed reasons only), and the fleet projection re-sanitizes
before showing a node, so raw probe output cannot reach a stored
report or `fleet --json` output. `fleet --json` shows each node its
`nodeReport`, `versions` and `container` alongside the existing
capability view.

## Job requirements (`requires`)

A v2 job may declare `requires`: capability strings a claiming node
must offer. The specified vocabulary is `tool:browser` plus the
node-report capability names `os`, `arch`, `container`, and `xcode`.
Existing semantics are preserved:

- `tool:browser` (NOT-1820) requires the node's browser MCP server;
  only requesting edit jobs receive the browser and its tool
  permissions. A node reporting the `browser` capability offers
  `tool:browser`.
- `placement.node` (NOT-1806) pins the job to the one named node;
  the pin is itself the remote opt-in for that node, and an unknown
  node name is refused at submit. A pin is checked against the
  enrolled inventory below exactly as before.

## Contextual validation against the enrolled inventory

Schema validation alone cannot know which nodes exist or what they
offer. Selection is therefore also checked contextually against an
enrolled-node inventory (fixture:
`contract/vectors/node-selection/enrolled-nodes.json`):

- A `requires` entry outside the vocabulary above is an unknown
  capability; the error names the offending entry
  (`reject/requires-unknown-capability.json` names `"gpu"`).
- A `placement.node` naming a node absent from the inventory is
  unenrolled; the error names the offending node against the
  enrolled list (`reject/placement-unenrolled-node.json` names
  `"node-ghost"`).
- A pinned node must be conforming and offer every required
  capability. An unpinned job's requirements must all be offered by
  one single enrolled conforming node — splitting them across nodes
  does not satisfy the job, because no node can claim it
  (`reject/requires-split-across-nodes.json`: `container` and
  `xcode` are each offered by a different fixture node, so
  `requires: ["container", "xcode"]` is rejected naming both). A
  failed-profile node offers nothing.

The positive fixture `leader-container-pin.json` -- a v2 job with
`requires: ["container"]` pinned to the enrolled `node-b`, whose
report conforms and offers `container` -- is accepted by both the
job schema and this contextual check.
