# Security review — public npm distribution of `@not-so-fat/agent-runner`

See [ARCHITECTURE.md](../ARCHITECTURE.md) for the current module boundaries.

Ticket: NOT-1644. Reviewed tree: the NOT-1644 branch on top of the
v0.12.3 release commit `4fb37f3` (package version 0.12.3). This review is
redacted: it records findings by class and location only, never values.

## Verdict

**GO for a public npm publish of the exact reviewed tarball** (MIT,
`publishConfig.access: "public"`, zero dependencies, no install hooks),
subject to the operator steps in [docs/releasing.md](releasing.md):
publish the tarball only (never the git history), record version/commit/
integrity, verify from a fresh signed-out machine, and update the owner
box pins through the existing release process.

No safe-core blocker was found: the core (protocol, contract validation,
durable dispatcher, loopback HTTP transport, local pull worker and
fixture transport) works with every owner-configured feature absent.
The concerning owner features — the fenced outbox publisher, the signed
tailnet transport, the Deck MCP endpoint client and the durable
standing Deck key store — are private modules in the repository's
`private/` directory. They are excluded from the public tarball
(`files` ships only `src/`, `bin/`, `contract/`), from the public
export map and from the dependency graph, and the public core reaches
them only through the fail-closed loader in `src/private-features.js`:
present in an owner checkout they load normally; absent (public
install) every private entry point refuses with
`private_module_unavailable` and the default Deck key store is an
in-memory store that persists nothing, with the operator `deck-key`
CLI refusing to run. Configuration gating
alone was not treated as sufficient — the module boundary itself is
enforced by packaging and proven by `test/package.test.mjs` and
`tests/tack-install.sh`.

## Scope and method

- Packed payload: `npm pack --dry-run --json` at the reviewed tree lists
  `package.json`, `LICENSE`, `README.md`, `bin/agent-runner.js`, `src/`,
  `contract/` — and nothing else (no `test/`, `docs/`, `scripts/`, `.git/`).
- Code: every packed source file read for credential handling, network
  binding, process execution, and filesystem writes.
- Secrets scan: pattern sweep (cloud keys, GitHub token formats, private
  key blocks, bearer literals, `adg_`/`rad-`/`rgr-` tokens, tailnet
  addresses/hosts, home paths, vault/chat-room markers, UUIDs) over every
  tracked file at the base commit, over the full git history patch, and
  again over the packed payload of the reviewed tree.
- Behaviour: `tests/tack-install.sh` plus the packaging tests in
  `test/package.test.mjs` run against the packed tarball in a clean
  environment (empty HOME/cache, no `AGENT_RUNNER_*`/`RUNNER_*` settings).

## Findings in the packed payload (fixed in this change)

1. **Fixture deck identifier in golden vectors.** The golden-vector
   `deckId` (in `src/protocol.js`, `contract/vectors/**`, and README
   examples) was a real-shaped deck UUID reused as a fixture. It is now
   the clearly synthetic `aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa`
   everywhere. A deck UUID alone grants nothing (grant authentication
   and a standing Deck key are still required), but identifiers do not
   belong in a public tarball. The old value remains in already-published
   git history; see the history note below.
2. **Device-name example in README.** A host-name-shaped example node
   name was replaced with a generic placeholder.
3. **Exposed-bind option.** `createRunnerHttpServer.listen()` accepted
   any bind host, including wildcards, so
   `agent-runner dispatcher --bind 0.0.0.0:<port>` would have exposed
   the owner/node/admin surfaces to a network. The HTTP dispatcher now
   listens on loopback only (`localhost`, `::1`, `127.0.0.0/8`) and
   refuses every other host before opening a socket. Remote nodes use
   the signed tailnet transport, which keeps its own explicit
   non-wildcard bind rules. Local dispatch (the documented production
   shape: dispatcher and same-host clients/nodes) is unchanged.
4. **Deck-key database file mode.** Standing Deck keys are stored raw in
   the dispatcher SQLite file because the dispatcher must send each key
   to the authenticated node that claimed its job. Opening the
   standing-key store now tightens the database file (and WAL sidecars
   when present) to mode `0600`, on top of the state directory's `0700`.

## History note (operator action, not a tarball blocker)

The npm tarball contains no `.git`, no history, and no author metadata,
so an npm-only publish does not widen existing exposure. The already
public git history does contain, in commit-author metadata, a personal
email address (not reproduced here), and it contains the former fixture
deck identifier from finding 1. **Do not mirror or republish that
history as part of the npm release.** If the operator wants the public
source history sanitized, that requires a clean fresh-root repository —
deliberately out of scope for this ticket. The operator should privately
confirm that no live credential was ever tied to the fixture values
(golden grant references are expired 2023 test doubles; the
`--fixture`-only Deck key literal is synthetic and used only in-memory)
and rotate anything they judge exposed. No credential-shaped secret was
found in the packed payload or needed rotation by this review.

## Secrets and owner data — negative results

- No private keys, cloud keys, registry tokens, or real-format access
  tokens in packed files. Token-shaped strings in the repo are labelled
  test/fixture doubles under `test/` (not packed) and the golden grant
  references in `src/protocol.js` (public, long-expired).
- No specific tailnet addresses or hosts: only the generic Tailscale
  ranges/magic-DNS suffix rule in `private/mcp-endpoint.js` and an
  `example.ts.net` placeholder in README.
- No owner name, home-directory paths, vault paths, or chat-room
  identifiers in packed files. (`leader:<name>`, `personal`/`leader`/
  `planner` examples are documentation placeholders, not configuration
  values; no real grant references, deck keys, or endpoint URLs ship.)
- External URLs in packed code are limited to provider API endpoints
  used by user-configured CLIs, `github.com` for job-named workspaces,
  the JSON-schema draft identifier, and `deck.example.test` in fixture
  mode. Nothing phones home; nothing is fetched at install or runtime
  by the package itself.

## Authentication, admin secrets, and network exposure

- **No default credentials and no listener by default.** Loading the
  protocol or running `--version` starts nothing. The dispatcher
  requires an explicit `--bind`; clients default to
  `127.0.0.1:2210` and refuse to run without owner configuration.
- **Owner grants** (`src/grants.js`): references are returned once at
  issue, stored only as SHA-256 hashes, compared in constant time, and
  the deck binding is rebuilt from the registry — never taken from the
  request. Grant failures carry a generic message. Deck-key presence is
  checked only after grant authorization, so submitters learn nothing
  about decks outside their grant.
- **Admin token**: minted into `<state dir>/admin-token` at mode `0600`
  inside a `0700` state directory; `/v1/admin/*` requires it as a
  constant-time-compared bearer and answers `401` without it. Node
  credentials are single-use-enrolment-derived, identity-bound, stored
  `0600`, and never leave the node for admin drain/undrain.
- **Deck keys** (`private/standing-keys.js`, `private/mcp-endpoint.js`): read
  from stdin only by the operator CLI (never argv), never printed or
  listed, sent only to the authenticated node on its claim and only for
  that job, carried to runtimes as an env-template bearer (never argv,
  logs, job records, or events), refused over plain HTTP to any host
  that is neither loopback nor tailnet, with redirects never followed
  and errors redacted.
- **Tailnet transport** (`private/tailnet.js`): opt-in only; requires an
  explicit concrete non-wildcard bind, `allowRemote: true`, a dispatcher
  `serverId`, an Ed25519 server-signing key, and a verified-peer
  attestor before any socket exists; peer identity is never accepted
  from caller-claimed request bodies. Absent that configuration it
  refuses construction — it cannot expose a machine by default.
- **Optional owner features, absent by default**: portable outbox
  publishing (requires an operator-set briefs root; otherwise
  `outbox_unavailable`), the wake hook (an operator-named local
  executable invoked argv-only, no shell, when configured), the node's
  Deck MCP endpoint (no server launched when unset), and the GitHub
  workspace credential provider (per-job repo/ref-scoped token read
  from the node's own `gh` login; inherited token env vars are not
  passed through). None of these is a dependency of the public tarball
  or contacted during the clean install.

## Worker execution

Jobs are code execution by design, but only within the authenticated
envelope: argv-formatted spawns with no shell, an environment allowlist
that rejects reserved binding variables, authorized-workspace
containment with symlink-resistant reads, per-run scratch isolation,
process-group termination on cancel/shutdown, and platform unit/process
budgets. Git workspace access validates the exact repository/ref/SHA
the job names and refuses pushes outside the per-run `runner/` branch
shape. The node daemon's authorized workspaces are operator
configuration (`RUNNER_NODE_WORKSPACES`); the historical `$HOME`
fallback is unchanged for owner compatibility and is documented as an
operator setting to narrow — a stranger installing the package runs no
daemon and grants nothing.

## Install safety

- Zero dependencies (the dependency graph is empty, so there is nothing
  private — or public — to fetch), no `preinstall`/`install`/
  `postinstall`/`prepare` scripts, and Node `>=22.5.0` engines only.
- `tests/tack-install.sh` proves the stranger path on Ubuntu 24.04 and
  macOS in CI: offline `--ignore-scripts` install from an empty cache,
  `agent-runner --version`/`protocol` exit 0, fixture submit and local
  worker run-one complete, and exposed/default listeners are refused.

## Residual risk accepted for publication

Running a node or dispatcher is a privileged local service the operator
chooses to start; its security rests on the grant registry, the `0700`
state directory, and loopback binding enforced above. Standing Deck
keys at rest are raw by necessity (the dispatcher must relay them per
claim) and are therefore only as safe as the dispatcher host and file
modes. These are properties of the operator-configured deployment, not
of the installable package, and they are unchanged in kind from the
owner's current private deployment.

## Addendum — merge with `main` (NOT-1639 admin retire)

This branch was merged with `main` after NOT-1639 landed (offline-node
retirement: `admin retire`, stale-node expiry, fleet incident clearing).
The only content conflict was the README admin examples: `main` added
the `retire` example naming the finding-2 device placeholder, so the
resolution keeps the scrubbed generic node name for `drain`, `undrain`,
and `retire` alike — no device hostname ships. The merged-in retire
surface stays inside the reviewed envelope: admin-token-only,
idempotent, secret-free audit events, `--force` required for a busy
node (covered by `test/http.test.mjs`).

Re-verification on the merged tree: `npm run lint` clean; the packed
tarball re-scanned with no device hostname and no credential-shaped
literals; `bash tests/tack-install.sh` PASS (0.12.3); packaging, http,
fleet, and jobs test files 74/74. The full suite shows the same six
failures in `eligibility`, `node`, `mcp-endpoint`, and `outbox` tests
on unmerged `main` in this environment (host-derived labels and a
`/private` tmpdir symlink) — identical before and after the merge, so
the merge introduces no regression. Publication remains tarball-only;
the merged git history is still never published.

## Addendum — private-module boundary (repair round 3)

Repair review found the earlier verdict insufficient on one point: the
concerning owner modules still shipped inside `src/` (packed) and were
reachable through public subpath exports, even though every feature
behind them was configuration-gated. Gating was therefore replaced by
a packaging boundary:

- `private/outbox.js`, `private/tailnet.js`, `private/mcp-endpoint.js`
  and `private/standing-keys.js` moved out of `src/`; the public
  manifest no longer exports `./outbox`, `./tailnet`,
  `./mcp-endpoint` or `./deck-keys`, and `files` ships only `src/`,
  `bin/` and `contract/`, so none of them is in the tarball or the
  dependency graph (which remains empty).
- The public core (`src/jobs.js`, `src/node.js`, `src/service.js`,
  `bin/agent-runner.js`) imports them only via
  `src/private-features.js`, which loads `../private/*` when present
  (owner checkout: behaviour unchanged, private suites pass from the
  tree apart from the pre-existing host-environment failures noted
  above) and otherwise fails closed with
  `private_module_unavailable`. The only fallbacks shipped are pure
  helpers the default local paths need (artifact-kind constants,
  SHA-256 hex, staged-reference format, claim-key extraction,
  retired-variable notice) and a non-persistent in-memory Deck key
  store (a fresh public dispatcher starts empty and the operator
  `deck-key` CLI refuses, so no standing key is ever persisted by the
  public package), so local dispatch is preserved.
- Proof: `test/package.test.mjs` ("private owner modules are excluded
  from the public tarball, exports and dependency graph", red before
  this change) asserts the manifest, exports and `npm pack --dry-run`
  payload; `tests/tack-install.sh` additionally asserts the installed
  public package cannot resolve any private subpath while its core
  loads and `agent-runner --version` exits 0.
- Owner upgrade path: the owner box must install agent-runner from a
  private checkout (where `private/` is present), not from the public
  tarball, to retain the private features; pin updates in the owner
  box release process must keep that install source. This is an
  operator handoff note, recorded in `docs/releasing.md`.
- Release notes: `scripts/release.mjs verify` runs at tag time, before
  the operator npm publish, so its notes now state the package is not
  yet published and that the operator publishes it afterwards, rather
  than claiming publication already happened.

Release decision unchanged: GO for the public tarball as now packed,
subject to the operator steps above. No new sensitive values are
recorded here.

## Addendum — Deck binding modules promoted to public core (NOT-1671)

NOT-1671 requires proving that one public worker reads a skill through
a local Deck from a clean public install only. The documented public
path (`AGENT_RUNNER_DECK_MCP_URL` node wiring, the `deck-key` operator
CLI, claim-carried Deck keys) could not bind from the tarball: the Deck
MCP endpoint client and the standing key store were private modules, so
a public install refused with `private_module_unavailable` as soon as a
Deck endpoint was configured, and `deck-key` never ran.

Those two modules contained no owner data — the endpoint client is a
generic streamable-HTTP MCP client with loopback/tailnet clear-text
guards and sanitized errors, and the key store is the dispatcher's own
SQLite table tightened to mode 0600 — so they are promoted verbatim to
public core (`src/deck-mcp.js`, `src/deck-keys.js`, exported as
`./deck-mcp` / `./deck-keys`). The `private/` paths remain as
compatibility re-exports for owner-checkout imports. The remaining
private modules (fenced outbox, signed tailnet transport) are
unchanged and still excluded from the tarball and export map.

Re-verification: the promoted files were scanned for owner data and
credential-shaped literals (none; only the generic `*.ts.net` suffix
rule and an `adg_...` comment placeholder); `test/package.test.mjs` and
`tests/tack-install.sh` now assert the old private names stay
unexported while the Deck binding modules ship; and
`test/public-deck-binding.test.js` proves the full path from a clean
offline tarball install — `deck-key set` via the installed CLI, a bound
leader grant + worker-deck policy, one completed job returning the
seeded skill sentinel, redacted Deck read evidence with no raw key
anywhere, and no skill content after either grant is removed.
