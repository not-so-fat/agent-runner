## v0.16.2

A busy node or a slow dispatcher no longer loses running jobs, finished jobs are deleted after 8 days, and the minimum node version stays 0.16.0.

- Keep the minimum Runner version stable across dispatcher releases (#163)
- NOT-2007: agent-runner: A busy node or a slow dispatcher no longer loses running jobs (#162)
- NOT-1995: agent-runner: The daemon deletes finished jobs after 8 days, so dispatcher.db stays bounded (#161)

## v0.16.1

A dispatcher stall no longer loses healthy nodes' jobs, and fleet health and snapshots read only the job data they need

- NOT-1972: agent-runner: Fleet health and snapshots read only the job columns and rows they need (#159)
- NOT-1973: agent-runner: A dispatcher that stalls while running does not lose healthy nodes' jobs (#158)

## v0.16.0

An operator can supply a repository credential that the Runner sends with its claim

- NOT-1936: Send the operator’s repository credential with the Runner claim (#156)

## v0.15.0

Report measured node capabilities and a fleet profile, keep status reads and dispatcher memory bounded, and keep running jobs across a quick dispatcher restart

- NOT-1843: agent-runner: Dispatcher heap stays bounded under VPS job and event volume (#151)
- NOT-1844: agent-runner: A dispatcher restart within a few lease windows does not lose running jobs (#152)
- docs: clarify module coupling and ownership approval (#154)
- Document Runner architecture and link contributor guidance (#153)
- NOT-1839: agent-runner: Status and list reads do not run queue sweeps (#148)
- Recognize published edits after a rejected final Runner push (#150)
- Revert "Let placement.host name one enrolled node (#147)" (#149)
- NOT-1835: agent-runner: Serve a fleet profile and report node drift through node doctor (#146)
- NOT-1833: agent-runner: Report measured node capabilities and tool versions (#145)
- NOT-1834: agent-runner: Enforce measured capabilities alongside named pins at submit and claim (#144)
- Let placement.host name one enrolled node (#147)
- NOT-1830: agent-runner: Publish readonly results from the final assistant message (#143)
- NOT-1832: agent-runner: Specify node report v2 and capability and node selection (#142)

## v0.14.0

Route jobs by required tools with on-demand browser MCP, pin jobs to a named node, move jobs after sign-in failures, and keep the Deck credential out of Claude worker arguments

- NOT-1820: agent-runner: Route jobs by required tools and attach browser MCP on demand (#139)
- NOT-1823: agent-runner: Keep the Deck credential out of the Claude worker's process arguments (#140)
- NOT-1806: Pin a job to one named node with `placement.node` — the job runs on that node or not at all, an unknown node name is refused `unschedulable` listing the enrolled nodes, and a pinned node offline or draining for 10 continuous minutes fails the job `unschedulable` naming that node. (#138)
- NOT-1795: Offer a client only when it can sign in, and move the job after a sign-in failure — the Cursor probe reads the reported login instead of trusting its exit 0, a launch-time sign-in failure keeps the client `no` until the login changes, and a job that failed on sign-in before its session started returns to the queue for another capable node. (#137)
- release.yml: pass the tarball to npm publish as ./dist/<file> (#136)
- Publish to npm from release.yml through npm trusted publishing (#135)

## v0.13.2

Full job file transfer both ways over the Mac node transport, and valid blocked/failed portable results before wake.

- Return job files in full in both directions over the node transport (#133)
- NOT-1761: Expose readInputFile to Mac workers over tailnet (#132)
- NOT-1753: agent-runner: Publish valid blocked and failed portable results before wake (#131)
- Run the macOS tack-install on our own Macs (#128)

## v0.13.1

Admit Runner jobs by live node headroom and publish fleet resources and quota (NOT-1728)

- NOT-1728: agent-runner: Admit jobs by live node headroom and publish fleet resources and quota (#129)
- NOT-1671: agent-runner: Prove one public worker reads a skill through local Deck (#124)

## v0.13.0

Public npm package for Tack, offline-node retirement and placement-aware capacity routing

- Run the macOS tack-install outside the CI release gate (#126)
- NOT-1644: Publish a security-reviewed Agent Runner npm package for Tack (#123)
- NOT-1639: agent-runner: Retire offline nodes from the dispatcher and clear stale fleet incidents (#122)
- NOT-1636: agent-runner: Preserve job placement in status and list and route authenticated capacity (#121)

## v0.12.3

Allow read-only Codex jobs to read Agent Deck bootstrap context without an approval prompt.

- Pin Deck bootstrap read approvals for read-only Codex jobs (#119)

## v0.12.2

Renew Cursor and Muse job leases while waiting for workspace MCP setup

- Renew claims while Cursor and Muse wait for workspace MCP setup (#117)

## v0.12.1

Codex resume jobs that carry a scratchDir run instead of failing

- Run Codex resume jobs that carry a scratchDir (#115)

## v0.12.0

A usage cap belongs to the login it was observed on, and a failed node is avoided on retry

- NOT-1318: agent-runner: Prefer another eligible node after an infrastructure failure (#113)
- NOT-1541: agent-runner: A usage cap belongs to the login it was observed on (#112)

## v0.11.2

Clears a node's stale usage cap once live client usage shows it usable again.

- Clear a node's usage cap when live usage shows the client usable (#109)

## v0.11.1

Claude edit workers can call Deck service tools without a permission denial

- Pre-approve Deck call_service_tool for Claude edit workers (#107)

## v0.11.0

A leader reads its approved worker decks from the CLI with its grant

- agent-runner: worker-decks with owner credentials and no caller is the leader's scoped read (#105)

## v0.10.0

Runner holds the shared worker-deck approvals and enforces them at admission and claim

- NOT-1485: agent-runner: Enforce shared worker-deck approvals at admission and claim (#103)
- Stop forcing Claude tool search on Meta Ember launches (#102)

## v0.9.0

A self-contained job runs on any capable node, input files travel with the job, and admins can drain remote nodes

- NOT-1457: agent-runner: A node puts a job's input files into its checkout before the agent starts (#100)
- NOT-1469: agent-runner: Restarting a node via SIGTERM never leaves it alive without heartbeats (#99)
- NOT-1456: agent-runner: A job can list input files, and the dispatcher takes and keeps their bytes (#98)
- NOT-1468: agent-runner: An admin can drain and undrain a remote HTTP node from the dispatcher host (#97)
- NOT-1451: agent-runner: A self-contained job runs on any capable node, least busy first (#93)

## v0.8.0

Runner keeps one Deck key per deck and sends it with the job, and a node can run Claude jobs on a separate login

- agent-runner: AGENT_RUNNER_CLAUDE_CONFIG_DIR picks the login a node runs Claude jobs on (#95)
- agent-runner: tests leave nothing in the system temp dir (#94)
- NOT-1447: agent-runner: Stage portable outbox results for leader:<name> owners (#92)
- NOT-1436: agent-runner: Remove the per-node Deck key file (#91)
- NOT-1432: agent-runner: Send the job's deck key with the job, and bind with it on the node (#89)
- NOT-1433: agent-runner: Refuse a submit when Runner holds no key for the job's deck (#90)
- NOT-1426: agent-runner: Keep one Deck key per deck UUID on the dispatcher (#88)

## v0.7.2

Runner sends the node's optional standing Deck grant and drops the port-2211 worker mode

- agent-runner: send the node's standing Deck grant on its Deck endpoint and preflight; remove the port-2211 worker mode (#86)

## v0.7.1

A Mac repository-checkout job needs no outboxReturn

- agent-runner: a Mac repository-checkout job needs no outboxReturn (#84)

## v0.7.0

Contract v2 only: job contract v1, its converter and the retired stored-job fields are gone

- NOT-1415: agent-runner: Remove job contract v1 and its converter (#82)

## v0.6.2

Job contract v2, one eligibility rule, Deck preflight and usage-limit capping

- agent-runner: treat a client usage-limit error as a capped account and put the error text in the failure reason (#80)
- NOT-1412: agent-runner: Deck preflight before launch, result-based completion and read-only git for Claude reviewers (#79)
- NOT-1410: agent-runner: One eligibility rule for submit, claim and status, CLI sign-in probes, node version and a feasibility read (#78)
- NOT-1409: agent-runner: Job contract v2 as a schema, validator and golden examples, with a v1 converter and submit --dry-run (#74)

## v0.6.1

Count Claude and Cursor CLI login files as client auth, and let read-only Claude reviewers run read-only git

- fix(claude): read-only jobs may run read-only git commands (#76)
- fix(capabilities): count the Cursor CLI login file as Cursor auth (#75)
- fix(capabilities): count the Claude CLI login file as Anthropic auth (#73)

## Unreleased

- NOT-1436: the per-node Deck key file is removed. The node no longer reads `AGENT_RUNNER_DECK_MCP_TOKEN_FILE`: a node started with the variable set — pointing at a missing, empty or unreadable file — starts normally, never opens the file, and prints one startup notice that the variable is ignored because Deck keys now arrive with the job on the claim. An existing key file can be deleted. The node's Deck key comes only from the claim; a claim with no key gives a bearer-free entry and bind check and Deck's own answer decides. Endpoint shape (`/mcp`, no userinfo, query or fragment) is enforced at startup, and the plain-http loopback/tailnet rule applies whenever a claim carries a key.
- NOT-1433: the dispatcher refuses a submit whose deck has no stored standing Deck key with code `deck_key_missing` (`Runner holds no Deck key for deck <uuid>; run box setup or: agent-runner deck-key set --deck <uuid>`), after the existing grant/deck authorization passes and storing nothing; `submit --dry-run` reports the same verdict when it can read the local dispatcher database, and without one accepts with a note that key presence is checked at the dispatcher at submit instead of inventing a `deck_key_missing` refusal for a remote dispatcher it cannot see. A submitter whose Runner grant does not list the deck still gets the grant refusal and learns nothing about which decks have keys. A dispatcher that starts with an empty key store refuses every submit until keys are set. The key is not checked against Deck at submit — Deck's pre-launch bind check stays the source of truth.
- NOT-1426: the dispatcher database keeps one standing Deck key per deck UUID (`src/standing-keys.js`). `agent-runner deck-key set --deck <uuid>` reads the key from stdin (never argv) and replaces any key stored for that deck; `deck-key list` prints deck UUIDs and the time each was set, never a key; `deck-key remove --deck <uuid>` deletes it. Deck UUIDs are normalized to lowercase, so alternate casings of the same UUID replace and retrieve the one row rather than creating a second. A non-UUID `--deck`, empty stdin, or a key with whitespace inside the token is rejected without echoing the input. The raw key is stored as-is in the dispatcher database so the dispatcher can send it with the job later; it never appears in output, logs, job records or events.
- NOT-1432: the dispatcher sends the job's deck key with the job. On `claimNext` (both the HTTP and tailnet transports) the claim returned to the authenticated node carries the standing key stored for the job's `deckId` (`deckKey` on the claim only — never on the stored job, events, `status`, `list`, `wait` or the admin job-status answer, and the v2 job schema is unchanged). The node uses the claim key for that job only, in the `agent-deck` entry of every runtime and the pre-launch bind check, on every node including a loopback node on the Deck host. Fallback order when a claim carries no key (older dispatcher, or a deck with no stored key): the node's `AGENT_RUNNER_DECK_MCP_TOKEN_FILE` when configured, otherwise the bearer-free entry; a claim key wins over the key file. A claim key over plain `http` to a host that is neither loopback nor tailnet fails the job `deck_bind_failed` before any CLI starts and the key is not sent. The key is never written to disk on the node, never in argv, MCP config, logs, job records or retained workspace files, and because it is read fresh at claim time a `deck-key set` replacement applies to the next claimed job with no node restart.

One eligibility rule for submit, claim and status; CLI sign-in probes replace hand-written login detection; a fleet feasibility read

- NOT-1410: `eligibility(job, node)` is the only admission rule (compatibility, host, remote opt-in, runtime sign-in state, Ember Meta key, resume affinity, online/draining, memory). Submit rejects `unschedulable` with per-node reasons when every node answers `never`; queued jobs show `waiting:`/`blocked:` reasons computed at read time and expire to `failed: unschedulable` after 10 minutes blocked. The Placement engine and its placed claim path are deleted.
- NOT-1410: nodes probe `claude auth status` / `codex login status` / `cursor-agent status` (env keys count without probing; Muse keeps its auth-file check), cache the report for 5 minutes and carry it with `runnerVersion` on heartbeats. No-report or old-version nodes show `incompatible: <reason>` in `fleet` and claim nothing (compatibility gates every job, generic work included); a launch that fails on sign-in — including a CLI that exits reporting it is not logged in — ends `failed: runtime_auth_failed` and marks the runtime `no` until a probe passes (a timed-out refresh does not lift the suppression).
- NOT-1410: `agent-runner fleet --json` shows per-node host, online/draining state, version, compatibility, each client's sign-in state/reason and the Ember model constraint; `submit --dry-run` prints the eligibility verdict. No secrets or probe output in either.
- NOT-1412: Deck bind preflight before launch in local mode (a rejected bind ends the job `deck_bind_failed` with Deck's message, no CLI started); jobs carrying `result.path` complete by the worker's fenced `agent-result` outcome (`done`/`partial` complete, `blocked`/`failed` fail `worker_blocked`/`worker_failed` with the summary as reason, missing/unreadable results fail `result_missing`/`result_invalid`); every failed terminal job carries `failure: { code, reason }` in status and its terminal event; read-only Claude pre-approves exactly nine read-only git Bash prefixes under `dontAsk`.
- Usage-limit failures: a codex/claude/cursor run ending on the provider quota (e.g. Codex's "You've hit your usage limit… try again at 10:43 PM" error event) now fails `usage_limited` with the client's own error text as the reason (the reset rides `failure.resetAt`; systemd footer lines like `Memory swap peak` never become the reason — the last structured error event is preferred), and the node marks that client capped (`cappedUntil`) until the parsed reset or a one-hour default backoff. Eligibility answers `not_now` and claim skips the client for the window, so jobs wait or run elsewhere instead of repeatedly dispatching into the exhausted quota. Classification is restricted to structured error events (`kind: "error"`, `type` error/`turn.failed`) and stderr with patterns naming the usage/rate/quota limit itself — tool/agent output mentioning a limit, or a bare "limit reached/exceeded" (memory, context window), never classifies or caps.

## v0.6.0

Runner accepts every Dealer job field in a closed schema, launches readonly Claude in dontAsk mode, reports node client and model capabilities, and binds every client to the assigned Deck

- NOT-1380: agent-runner: Bind every client to the assigned Deck name or UUID over local MCP (#71)
- Declare every field Dealer sends in dealerJob, typed and still closed (#70)
- Launch readonly Claude in dontAsk, not plan mode, so Deck bootstrap works (#69)
- NOT-1400: agent-runner: Report live client and model capabilities and enforce them at admission and claim (#68)
- NOT-1379: agent-runner: model, effort and resumeAffinity in the published job schema; effort reaches every CLI; unknown fields rejected (#67)
- NOT-1381: agent-runner: Runner exports the job ID to every worker (#64)
- NOT-1383: agent-runner: Publish committed edit progress when attempts fail, time out or cancel (#65)
- NOT-1382: agent-runner: Preserve usage and cost on normalized result events (#66)
- Default unlabelled Runner jobs to the VPS on both claim paths (#63)

## v0.5.15

Claude and Ember edit jobs get the developer tool set and local Deck MCP again, so Dealer developer runs on Runner can edit and reach Deck.

- Restore Claude and Ember edit tools and local Deck MCP on Runner (#61)

## v0.5.14

Dispatcher legacy claims now enforce explicit job placement labels for every node kind, so a host:vps node never takes host:mac work and vice versa. Unlabelled jobs remain claimable by any otherwise eligible node.

- Enforce job placement labels for every node kind on legacy claims (#53)

## v0.5.13

Use the job’s Agent Deck when it differs from the node default. Codex now sends the selected deck in the MCP request header.

- Honor the job deck through Runner launch and Codex HTTP binding (#58)

## v0.5.12

Send worker prompts through stdin on every launch path, regardless of prompt size. Muse reads the input from a private temporary file.

- Send worker prompts through stdin across runtimes and launch paths (#56)

## v0.5.11

Send large Codex prompts through stdin on Linux so the reviewer can start when a prompt exceeds the argument size limit.

- Pipe oversized Codex prompts through systemd-run stdin on Linux (NOT-1364) (#54)

## v0.5.10

Allow Claude to run git add and git commit in writable GitHub checkouts. Runner still pushes the attempt branch.

- Allow Claude to stage and commit in writable Runner checkouts (#51)

## v0.5.9

Use the Runner node’s GitHub CLI sign-in to check out Dealer jobs and push attempt branches. The VPS node must be signed in with fine-grained repository access before running these jobs.

- Prepare Dealer checkouts using the Runner node’s GitHub sign-in (#49)

## v0.5.8

Allow readonly jobs on provisioned leader decks and collect failed Linux worker units while retaining failure details.

- Allow readonly leader jobs and collect failed Linux worker units (#47)

## v0.5.7

Remove job weights, node job caps, placement reserves and Darwin RSS termination. Keep provider-reported account caps.

- Remove job weights, node concurrency caps and Darwin RSS termination (#45)

## v0.5.6

Drop the default node job cap and the Mac unit budget, pressure pause and RSS kill

- agent-runner: no default node job cap; Mac nodes drop the unit budget, pressure pause and RSS kill (#43)

## v0.5.5

Cursor jobs keep their sandbox where cursor-agent's own probe passes

- Keep cursor's sandbox on where cursor-agent's own probe passes (#41)

## v0.5.4

Launch codex jobs outside git repos and cursor jobs on hosts where AppArmor blocks its sandbox

- Launch codex outside git repos and cursor where its sandbox cannot start (#39)

## v0.5.3

Claude launches on Meta models (muse-ember-*) route to Meta's API

- Route claude launches on Meta models (muse-ember-*) to Meta's API (#37)

## v0.5.2

Jobs no longer get a Linux unit budget, memory floor or per-job CPUQuota

- agent-runner: drop the Linux unit budget, memory floor and per-job CPUQuota (#35)

## v0.5.1

Memory-admission refusal keeps a job queued instead of failing it

- agent-runner: memory-admission refusal leaves the job queued (claimed later), never failed (#33)

## Unreleased

Memory-admission refusals now delay work instead of failing it

- A claim refused solely for insufficient measured memory (slice headroom / host MemAvailable below the 2 GiB floor, or Darwin memory pressure) releases the job back to `queued` with an `awaiting memory: …` reason visible in job status — no `failed` event, no callback wake, queue order and the shared 4 GiB slice unchanged. The worker re-checks headroom on its bounded poll interval and when a running job completes, and claims the job once headroom recovers. CPU-only refusals still fail, and `lost`/`failed` keep meaning real failures.

## v0.5.0

Drop the per-job memory limit; jobs share the worker slice and claims wait for available memory

- agent-runner: Drop per-job MemoryMax and gate claims on available memory (#31)

## v0.4.0

Mac worker enablement: failed jobs keep exit reason and output tail, node daemon returns portable results via the outbox and consumes Deck worker skills over authenticated HTTP

- agent-runner: Consume Deck worker skills over authenticated HTTP from the node daemon (#29)
- agent-runner: Return portable brief results through the production node outbox (#28)
- agent-runner: keep failed job's adapter stdout/stderr tail and exit reason in job status (#27)

## v0.3.0

Production transport: dispatcher --bind and node --name daemons, HTTP client transport and leader grant registry

- Add production transport: dispatcher --bind and node --name daemons (#25)

## v0.2.0

Let one Runner leader grant cover its own and approved worker decks, centralize quota probes by provider account and default placement to healthy eligible nodes.

- NOT-1311: Make healthy eligible nodes the default placement pool (#23)
- NOT-1304: Centralize runtime quota probes by provider account (#22)
- NOT-1333: Allow one Runner leader grant to cover its own and approved worker decks (#21)

## v0.1.0

Ship the first private Runner tarball with the standalone scheduler, worker runtime, submit client and CLI.

- Automate verified private tarball releases (#18)
- NOT-1331: Provision scoped Runner grants for individual leader owners (#17)
- Merge pull request #16 from not-so-fat/yusukemuraoka0208/not-1293-contain-mac-jobs-with-a-process
- Merge pull request #15 from not-so-fat/yusukemuraoka0208/not-1290-return-remote-results-and
- Merge pull request #13 from not-so-fat/yusukemuraoka0208/not-1288-authenticate-remote-pulls-and
- NOT-1291: Prepare disposable GitHub workspaces with per-run credentials (#14)
- Merge pull request #11 from not-so-fat/yusukemuraoka0208/not-1276-run-one-local-pull-worker-from
- NOT-1297: Expose fleet snapshots and deduplicated health events (#12)
- NOT-1271: Admit weighted work against capacity, account quota and Deck grants (#10)
- NOT-1273: Deliver terminal callbacks durably and transfer job ownership (#9)
- NOT-1270: Register pull nodes and expire stale leases without replay (#8)
- NOT-1275: Enforce per-job and aggregate Linux worker budgets (#4)
- NOT-1272: Ship the shared submit library, CLI and leader MCP tools (#7)
- NOT-1274: Unify Claude, Codex, Cursor and Muse launch adapters (#6)
- NOT-1269: Persist a fenced job queue and resumable event stream (#5)
- CI: add minimal GitHub Actions workflow (#3)
- NOT-1267: Publish v1 job, grant, node and event contracts with consumer fixtures (#2)
- NOT-1266: Package agent-runner as a standalone versioned Node module (#1)
- Initial commit (agent-box bootstrap NOT-1265)
